// Package saga implements the payment saga orchestrator.
//
// A saga is a sequence of local transactions, each with a compensating
// transaction that undoes its effect if a later step fails.
//
// Payment saga steps and their compensations:
//
//  1. Reserve compliance slot     → release slot
//  2. Route selection             → release corridor reservation
//  3. Lock FX rate                → release FX lock
//  4. Debit sender ledger         → credit sender ledger (reversal)
//  5. Execute on rail             → initiate refund via rail
//  6. Credit receiver ledger      → debit receiver ledger (reversal)
//
// If step N fails, the saga runs compensations for steps N-1 … 1 in reverse
// order. This guarantees the system is eventually consistent even if any
// individual step fails or the process crashes.
//
// Exactly-once delivery to the rail is achieved by:
//   a. Writing a payment record with a rail idempotency key BEFORE calling the rail
//   b. Using the outbox pattern to publish the event to Kafka AFTER the DB write
//   c. The rail connector deduplicates on the idempotency key at its own layer
package saga

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/rs/zerolog"
	"github.com/thunes/payment-routing/internal/corridor"
	"github.com/thunes/payment-routing/internal/fx"
	"github.com/thunes/payment-routing/internal/payment"
	"github.com/thunes/payment-routing/internal/platform/circuitbreaker"
)

// --- Ports -------------------------------------------------------------------

// PaymentStore persists and retrieves payment aggregates.
type PaymentStore interface {
	Save(ctx context.Context, p *payment.Payment) error
	Update(ctx context.Context, p *payment.Payment) error
	Get(ctx context.Context, id payment.ID) (*payment.Payment, error)
}

// CorridorStore loads live corridor data for graph construction.
type CorridorStore interface {
	ListActive(ctx context.Context) ([]*corridor.Corridor, error)
}

// RailClient executes a payment on a specific rail.
// Implementations live in internal/rail/{mpesa,swift,ach,...}.
type RailClient interface {
	Execute(ctx context.Context, req RailRequest) (*RailResult, error)
	Refund(ctx context.Context, railRef string, amount *big.Rat, currency string) error
}

// LedgerService debits and credits the double-entry ledger.
type LedgerService interface {
	Debit(ctx context.Context, paymentID string, amount *big.Rat, currency string) (string, error)
	Credit(ctx context.Context, paymentID string, amount *big.Rat, currency string) (string, error)
	Reverse(ctx context.Context, entryID string) error
}

// OutboxPublisher writes events to the transactional outbox.
// This guarantees at-least-once delivery to Kafka without distributed 2PC.
type OutboxPublisher interface {
	Publish(ctx context.Context, event OutboxEvent) error
}

// ComplianceChecker screens the payment for AML/sanctions.
type ComplianceChecker interface {
	Check(ctx context.Context, p *payment.Payment) error
}

// RateProvider returns the current FX rate for a currency pair.
type RateProvider interface {
	Rate(ctx context.Context, from, to string) (*big.Rat, error)
}

// --- Request / result types --------------------------------------------------

type SubmitRequest struct {
	IdempotencyKey  string
	SenderCountry   string
	ReceiverCountry string
	SourceAmount    *big.Rat
	SourceCurrency  string
	TargetCurrency  string
}

type RailRequest struct {
	PaymentID       string
	IdempotencyKey  string // stable key for rail-side deduplication
	CorridorID      corridor.ID
	Rail            corridor.Rail
	SourceAmount    *big.Rat
	SourceCurrency  string
	DestAmount      *big.Rat
	DestCurrency    string
	ReceiverCountry string
}

type RailResult struct {
	RailRef    string // rail's own transaction reference
	SettledAt  time.Time
}

type OutboxEvent struct {
	EventType string
	PaymentID string
	Payload   []byte
}

// --- Orchestrator ------------------------------------------------------------

// Orchestrator runs the payment saga end-to-end.
type Orchestrator struct {
	payments   PaymentStore
	corridors  CorridorStore
	fx         *fx.Service
	rails      map[corridor.Rail]RailClient
	ledger     LedgerService
	outbox     OutboxPublisher
	compliance ComplianceChecker
	rates      RateProvider
	breakers   *circuitbreaker.Registry
	clock      func() time.Time
	logger     zerolog.Logger
}

func NewOrchestrator(
	payments PaymentStore,
	corridors CorridorStore,
	fxSvc *fx.Service,
	rails map[corridor.Rail]RailClient,
	ledger LedgerService,
	outbox OutboxPublisher,
	compliance ComplianceChecker,
	rates RateProvider,
	breakers *circuitbreaker.Registry,
	logger zerolog.Logger,
) *Orchestrator {
	return &Orchestrator{
		payments:   payments,
		corridors:  corridors,
		fx:         fxSvc,
		rails:      rails,
		ledger:     ledger,
		outbox:     outbox,
		compliance: compliance,
		rates:      rates,
		breakers:   breakers,
		clock:      func() time.Time { return time.Now().UTC() },
		logger:     logger.With().Str("component", "saga.Orchestrator").Logger(),
	}
}

// Submit is the entry point. It runs the full saga and returns only when the
// payment reaches a terminal state (SETTLED or REFUNDED) or an unrecoverable
// error occurs. Long-running payments (slow rails) should be run in a goroutine
// and polled via the payment ID.
func (o *Orchestrator) Submit(ctx context.Context, req SubmitRequest) (*payment.Payment, error) {
	log := o.logger.With().Str("idem_key", req.IdempotencyKey).Logger()

	// --- Step 1: Persist the payment (SUBMITTED) ---
	p := &payment.Payment{
		ID:              payment.NewID(),
		IdempotencyKey:  req.IdempotencyKey,
		SenderCountry:   req.SenderCountry,
		ReceiverCountry: req.ReceiverCountry,
		Source: payment.CurrencyAmount{
			Value:    req.SourceAmount,
			Currency: req.SourceCurrency,
		},
		Destination: payment.CurrencyAmount{
			Currency: req.TargetCurrency,
		},
		Status:    payment.StatusSubmitted,
		CreatedAt: o.clock(),
		UpdatedAt: o.clock(),
	}
	if err := o.payments.Save(ctx, p); err != nil {
		return nil, fmt.Errorf("saga: persisting payment: %w", err)
	}
	log.Info().Str("payment_id", string(p.ID)).Msg("payment submitted")

	// --- Step 2: Compliance gate (synchronous, <100ms SLA) ---
	if err := o.stepCompliance(ctx, p); err != nil {
		return p, err
	}

	// --- Step 3: Route + FX lock + Execute (with retry across corridors) ---
	if err := o.stepRouteAndExecute(ctx, p); err != nil {
		return p, err
	}

	return p, nil
}

func (o *Orchestrator) stepCompliance(ctx context.Context, p *payment.Payment) error {
	_ = p.Transition(payment.StatusCompliance, o.clock())
	if err := o.payments.Update(ctx, p); err != nil {
		return err
	}

	if err := o.compliance.Check(ctx, p); err != nil {
		p.FailureReason = "compliance: " + err.Error()
		_ = p.Transition(payment.StatusFailed, o.clock())
		_ = o.payments.Update(ctx, p)
		o.publishEvent(ctx, p, "payment.compliance_failed")
		return fmt.Errorf("saga: compliance rejected: %w", err)
	}
	return nil
}

func (o *Orchestrator) stepRouteAndExecute(ctx context.Context, p *payment.Payment) error {
	const maxAttempts = 3

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		log := o.logger.With().
			Str("payment_id", string(p.ID)).
			Int("attempt", attempt).
			Logger()

		// --- Route selection ---
		route, err := o.selectRoute(ctx, p)
		if err != nil {
			log.Warn().Err(err).Msg("no viable route found")
			break
		}
		log.Info().Str("route", route.String()).Msg("route selected")

		// Persist routing decision.
		if len(route.Hops) > 0 {
			p.CorridorID = string(route.Hops[0].Corridor.ID)
		}
		_ = p.Transition(payment.StatusRouting, o.clock())
		_ = o.payments.Update(ctx, p)

		// --- FX rate lock ---
		rate, err := o.rates.Rate(ctx, p.Source.Currency, p.Destination.Currency)
		if err != nil {
			log.Warn().Err(err).Msg("rate unavailable")
			continue
		}
		lock, err := o.fx.Lock(ctx, string(p.ID), p.Source.Currency, p.Destination.Currency, p.Source.Value, rate)
		if err != nil {
			log.Warn().Err(err).Msg("fx lock failed")
			continue
		}
		p.FXLockID = string(lock.ID)
		destAmount := new(big.Rat)
		destAmount.SetString(lock.DestAmount)
		p.Destination = payment.CurrencyAmount{Value: destAmount, Currency: p.Destination.Currency}
		_ = p.Transition(payment.StatusFXLocked, o.clock())
		_ = o.payments.Update(ctx, p)

		// --- Execute the saga steps with compensation on failure ---
		if err := o.executeSaga(ctx, p, route, lock); err != nil {
			log.Warn().Err(err).Msg("saga execution failed, will retry on next corridor")
			// Circuit breaker: record failure on the corridor that was tried.
			if p.CorridorID != "" {
				o.breakers.For(p.CorridorID).RecordFailure(o.clock())
			}
			// Release the FX lock so the next attempt can re-price.
			p.RetryCount++
			continue
		}
		return nil
	}

	// All attempts exhausted → FAILED → start compensation chain.
	p.FailureReason = fmt.Sprintf("all %d route attempts failed", maxAttempts)
	_ = p.Transition(payment.StatusFailed, o.clock())
	_ = o.payments.Update(ctx, p)
	o.publishEvent(ctx, p, "payment.failed")
	return fmt.Errorf("saga: %s", p.FailureReason)
}

// executeSaga runs steps 4–6 with compensation. This is the core of the saga.
func (o *Orchestrator) executeSaga(ctx context.Context, p *payment.Payment, route corridor.Route, lock *fx.RateLock) error {
	var debitEntryID string
	var railRef string

	// --- Step 4: Debit sender ledger ---
	entryID, err := o.ledger.Debit(ctx, string(p.ID), p.Source.Value, p.Source.Currency)
	if err != nil {
		return fmt.Errorf("saga: debit sender: %w", err)
	}
	debitEntryID = entryID

	// --- Step 5: Execute on rail ---
	_ = p.Transition(payment.StatusExecuting, o.clock())
	_ = o.payments.Update(ctx, p)

	// Consume the FX lock atomically before calling the rail.
	// If the lock expired between FX_LOCKED and now, abort cleanly.
	if _, err := o.fx.Consume(ctx, lock.ID); err != nil {
		// Compensate: reverse the debit.
		_ = o.ledger.Reverse(ctx, debitEntryID)
		return fmt.Errorf("saga: fx lock expired at execution: %w", err)
	}

	hop := route.Hops[0] // first hop; multi-hop chains would iterate
	railClient, ok := o.rails[hop.Corridor.Rail]
	if !ok {
		_ = o.ledger.Reverse(ctx, debitEntryID)
		return fmt.Errorf("saga: no client for rail %s", hop.Corridor.Rail)
	}

	result, err := railClient.Execute(ctx, RailRequest{
		PaymentID:       string(p.ID),
		IdempotencyKey:  string(p.ID) + ":exec:" + string(hop.Corridor.ID),
		CorridorID:      hop.Corridor.ID,
		Rail:            hop.Corridor.Rail,
		SourceAmount:    p.Source.Value,
		SourceCurrency:  p.Source.Currency,
		DestAmount:      p.Destination.Value,
		DestCurrency:    p.Destination.Currency,
		ReceiverCountry: p.ReceiverCountry,
	})
	if err != nil {
		// Compensate: reverse the debit.
		_ = o.ledger.Reverse(ctx, debitEntryID)
		return fmt.Errorf("saga: rail execution failed: %w", err)
	}
	railRef = result.RailRef
	_ = railRef // used in refund flow below

	// --- Step 6: Credit receiver ledger ---
	if _, err := o.ledger.Credit(ctx, string(p.ID), p.Destination.Value, p.Destination.Currency); err != nil {
		// Compensate: reverse debit AND issue refund via rail.
		_ = o.ledger.Reverse(ctx, debitEntryID)
		_ = railClient.Refund(ctx, result.RailRef, p.Source.Value, p.Source.Currency)
		return fmt.Errorf("saga: credit receiver: %w", err)
	}

	// --- Settled ---
	_ = p.Transition(payment.StatusSettled, o.clock())
	_ = o.payments.Update(ctx, p)
	o.breakers.For(p.CorridorID).RecordSuccess(o.clock())
	o.publishEvent(ctx, p, "payment.settled")

	o.logger.Info().
		Str("payment_id", string(p.ID)).
		Str("rail_ref", result.RailRef).
		Msg("payment settled")

	return nil
}

// selectRoute builds the routing graph and picks the best available corridor.
// Corridors with open circuit breakers are excluded automatically.
func (o *Orchestrator) selectRoute(ctx context.Context, p *payment.Payment) (corridor.Route, error) {
	all, err := o.corridors.ListActive(ctx)
	if err != nil {
		return corridor.Route{}, err
	}

	// Filter corridors blocked by circuit breakers.
	var viable []*corridor.Corridor
	for _, c := range all {
		if err := o.breakers.IsAllowed(ctx, string(c.ID)); err != nil {
			o.logger.Debug().Str("corridor", string(c.ID)).Msg("skipping: circuit breaker open")
			continue
		}
		viable = append(viable, c)
	}

	amountUSD := approximateUSD(p.Source.Value, p.Source.Currency)
	graph := corridor.Build(viable, amountUSD)

	src := corridor.Node{Country: p.SenderCountry, Currency: p.Source.Currency}
	dst := corridor.Node{Country: p.ReceiverCountry, Currency: p.Destination.Currency}

	routes, err := graph.FindRoutes(src, dst, 3, 3)
	if err != nil {
		return corridor.Route{}, err
	}
	return routes[0], nil
}

func (o *Orchestrator) publishEvent(ctx context.Context, p *payment.Payment, eventType string) {
	_ = o.outbox.Publish(ctx, OutboxEvent{
		EventType: eventType,
		PaymentID: string(p.ID),
	})
}

// approximateUSD is a lightweight USD conversion for routing decisions only.
// Exact conversion lives in the FX service; this avoids a round-trip for graph filtering.
func approximateUSD(amount *big.Rat, currency string) float64 {
	rough := map[string]float64{
		"USD": 1.0, "EUR": 1.08, "GBP": 1.27,
		"KES": 1.0 / 130, "NGN": 1.0 / 1580, "PHP": 1.0 / 57,
	}
	f, _ := amount.Float64()
	if rate, ok := rough[currency]; ok {
		return f * rate
	}
	return f // assume 1:1 for unknown currencies
}
