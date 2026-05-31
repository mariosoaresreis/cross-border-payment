package saga_test

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/thunes/payment-routing/internal/corridor"
	"github.com/thunes/payment-routing/internal/fx"
	"github.com/thunes/payment-routing/internal/payment"
	"github.com/thunes/payment-routing/internal/platform/circuitbreaker"
	"github.com/thunes/payment-routing/internal/saga"
)

// ---------------------------------------------------------------------------
// Mocks
// ---------------------------------------------------------------------------

type mockPaymentStore struct{ mock.Mock }

func (m *mockPaymentStore) Save(ctx context.Context, p *payment.Payment) error {
	return m.Called(ctx, p).Error(0)
}
func (m *mockPaymentStore) Update(ctx context.Context, p *payment.Payment) error {
	return m.Called(ctx, p).Error(0)
}
func (m *mockPaymentStore) Get(ctx context.Context, id payment.ID) (*payment.Payment, error) {
	args := m.Called(ctx, id)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*payment.Payment), args.Error(1)
}

type mockCorridorStore struct{ mock.Mock }

func (m *mockCorridorStore) ListActive(ctx context.Context) ([]*corridor.Corridor, error) {
	args := m.Called(ctx)
	return args.Get(0).([]*corridor.Corridor), args.Error(1)
}

type mockCompliance struct{ mock.Mock }

func (m *mockCompliance) Check(ctx context.Context, p *payment.Payment) error {
	return m.Called(ctx, p).Error(0)
}

type mockRates struct{ mock.Mock }

func (m *mockRates) Rate(ctx context.Context, from, to string) (*big.Rat, error) {
	args := m.Called(ctx, from, to)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*big.Rat), args.Error(1)
}

type mockLedger struct{ mock.Mock }

func (m *mockLedger) Debit(ctx context.Context, paymentID string, amount *big.Rat, currency string) (string, error) {
	args := m.Called(ctx, paymentID, amount, currency)
	return args.String(0), args.Error(1)
}
func (m *mockLedger) Credit(ctx context.Context, paymentID string, amount *big.Rat, currency string) (string, error) {
	args := m.Called(ctx, paymentID, amount, currency)
	return args.String(0), args.Error(1)
}
func (m *mockLedger) Reverse(ctx context.Context, entryID string) error {
	return m.Called(ctx, entryID).Error(0)
}

type mockOutbox struct{ mock.Mock }

func (m *mockOutbox) Publish(ctx context.Context, event saga.OutboxEvent) error {
	return m.Called(ctx, event).Error(0)
}

type mockRailClient struct{ mock.Mock }

func (m *mockRailClient) Execute(ctx context.Context, req saga.RailRequest) (*saga.RailResult, error) {
	args := m.Called(ctx, req)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*saga.RailResult), args.Error(1)
}
func (m *mockRailClient) Refund(ctx context.Context, railRef string, amount *big.Rat, currency string) error {
	return m.Called(ctx, railRef, amount, currency).Error(0)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func newMiniRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	mr := miniredis.RunT(t)
	return redis.NewClient(&redis.Options{Addr: mr.Addr()})
}

func usdKesCorridors() []*corridor.Corridor {
	return []*corridor.Corridor{{
		ID: "usd-kes-mpesa", FromCountry: "US", ToCountry: "KE",
		FromCurrency: "USD", ToCurrency: "KES",
		Rail:          corridor.RailMPesa,
		FeeFlat:       1.0, FeeBps: 50, MedianTTFSec: 60,
		SuccessRate7d: 0.97, PrefundBalance: 200_000,
	}}
}

func buildOrchestrator(
	t *testing.T, rdb redis.UniversalClient,
	ps *mockPaymentStore, cs *mockCorridorStore,
	mc *mockCompliance, mr *mockRates,
	ml *mockLedger, mo *mockOutbox,
	rails map[corridor.Rail]saga.RailClient,
) *saga.Orchestrator {
	t.Helper()
	return saga.NewOrchestrator(
		ps, cs, fx.NewService(rdb), rails, ml, mo, mc, mr,
		circuitbreaker.NewRegistry(circuitbreaker.DefaultConfig()),
		zerolog.Nop(),
	)
}

// ---------------------------------------------------------------------------
// Payment domain
// ---------------------------------------------------------------------------

func TestPaymentDomain_ValidTransitions(t *testing.T) {
	cases := []struct {
		from    payment.Status
		to      payment.Status
		wantErr bool
	}{
		{payment.StatusSubmitted, payment.StatusCompliance, false},
		{payment.StatusCompliance, payment.StatusRouting, false},
		{payment.StatusCompliance, payment.StatusFailed, false},
		{payment.StatusRouting, payment.StatusFXLocked, false},
		{payment.StatusRouting, payment.StatusFailed, false},
		{payment.StatusFXLocked, payment.StatusExecuting, false},
		{payment.StatusFXLocked, payment.StatusRouting, false},
		{payment.StatusExecuting, payment.StatusSettled, false},
		{payment.StatusExecuting, payment.StatusFailed, false},
		// Invalid
		{payment.StatusSubmitted, payment.StatusSettled, true},
		{payment.StatusSettled, payment.StatusRouting, true},
	}
	for _, tc := range cases {
		t.Run(string(tc.from)+"→"+string(tc.to), func(t *testing.T) {
			p := &payment.Payment{Status: tc.from}
			err := p.Transition(tc.to, time.Now())
			if tc.wantErr {
				require.Error(t, err)
				assert.ErrorIs(t, err, payment.ErrInvalidTransition)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.to, p.Status)
			}
		})
	}
}

func TestPayment_SettledAtPopulatedOnlyWhenSettled(t *testing.T) {
	p := &payment.Payment{Status: payment.StatusExecuting}
	now := time.Now()
	require.NoError(t, p.Transition(payment.StatusSettled, now))
	require.NotNil(t, p.SettledAt)
	assert.Equal(t, now, *p.SettledAt)
}

func TestPayment_IsTerminal(t *testing.T) {
	cases := []struct {
		status   payment.Status
		terminal bool
	}{
		{payment.StatusSubmitted, false},
		{payment.StatusExecuting, false},
		{payment.StatusFailed, false},
		{payment.StatusSettled, true},
		{payment.StatusRefunded, true},
	}
	for _, tc := range cases {
		p := &payment.Payment{Status: tc.status}
		assert.Equal(t, tc.terminal, p.IsTerminal(), "status=%s", tc.status)
	}
}

// ---------------------------------------------------------------------------
// Corridor graph
// ---------------------------------------------------------------------------

func TestCorridorScoring_LowerIsBetter(t *testing.T) {
	cheap := &corridor.Corridor{FeeFlat: 0.5, FeeBps: 10, MedianTTFSec: 300, SuccessRate7d: 0.99, PrefundBalance: 50_000}
	expensive := &corridor.Corridor{FeeFlat: 5.0, FeeBps: 100, MedianTTFSec: 3600, SuccessRate7d: 0.85, PrefundBalance: 50_000}
	assert.Less(t, cheap.Score(100), expensive.Score(100))
}

func TestCorridorViability_InsufficientLiquidity(t *testing.T) {
	c := &corridor.Corridor{ID: "dry", PrefundBalance: 50, SuccessRate7d: 0.99}
	assert.False(t, c.IsViable(100), "corridor with <110%% liquidity should not be viable")
}

func TestCorridorViability_LowSuccessRate(t *testing.T) {
	c := &corridor.Corridor{PrefundBalance: 500_000, SuccessRate7d: 0.79}
	assert.False(t, c.IsViable(100), "success_rate < 0.80 should not be viable")
}

func TestCorridorGraph_FindDirectRoute(t *testing.T) {
	graph := corridor.Build(usdKesCorridors(), 100)
	routes, err := graph.FindRoutes(
		corridor.Node{Country: "US", Currency: "USD"},
		corridor.Node{Country: "KE", Currency: "KES"},
		3, 3,
	)
	require.NoError(t, err)
	require.Len(t, routes, 1)
	assert.Equal(t, 1, len(routes[0].Hops))
	assert.Equal(t, corridor.RailMPesa, routes[0].Hops[0].Corridor.Rail)
}

func TestCorridorGraph_MultiHopRoute(t *testing.T) {
	leg1 := &corridor.Corridor{
		ID: "usd-eur", FromCountry: "US", ToCountry: "DE",
		FromCurrency: "USD", ToCurrency: "EUR",
		Rail: corridor.RailSEPA, FeeFlat: 0.5, FeeBps: 30,
		MedianTTFSec: 600, SuccessRate7d: 0.99, PrefundBalance: 500_000,
	}
	leg2 := &corridor.Corridor{
		ID: "eur-kes", FromCountry: "DE", ToCountry: "KE",
		FromCurrency: "EUR", ToCurrency: "KES",
		Rail: corridor.RailMPesa, FeeFlat: 0.8, FeeBps: 40,
		MedianTTFSec: 120, SuccessRate7d: 0.96, PrefundBalance: 100_000,
	}
	graph := corridor.Build([]*corridor.Corridor{leg1, leg2}, 100)
	routes, err := graph.FindRoutes(
		corridor.Node{Country: "US", Currency: "USD"},
		corridor.Node{Country: "KE", Currency: "KES"},
		3, 3,
	)
	require.NoError(t, err)
	assert.Equal(t, 2, len(routes[0].Hops))
}

func TestCorridorGraph_NoRoute(t *testing.T) {
	graph := corridor.Build(usdKesCorridors(), 100)
	_, err := graph.FindRoutes(
		corridor.Node{Country: "US", Currency: "USD"},
		corridor.Node{Country: "NG", Currency: "NGN"},
		3, 3,
	)
	require.Error(t, err)
}

// ---------------------------------------------------------------------------
// Saga orchestrator
// ---------------------------------------------------------------------------

func TestSagaOrchestrator_HappyPath(t *testing.T) {
	ctx := context.Background()
	rdb := newMiniRedis(t)

	ps, cs, mc, mr, ml, mo := &mockPaymentStore{}, &mockCorridorStore{}, &mockCompliance{}, &mockRates{}, &mockLedger{}, &mockOutbox{}
	mrc := &mockRailClient{}

	ps.On("Save", ctx, mock.Anything).Return(nil)
	ps.On("Update", ctx, mock.Anything).Return(nil)
	mc.On("Check", ctx, mock.Anything).Return(nil)
	cs.On("ListActive", ctx).Return(usdKesCorridors(), nil)
	mr.On("Rate", ctx, "USD", "KES").Return(new(big.Rat).SetInt64(130), nil)
	ml.On("Debit", ctx, mock.Anything, mock.Anything, "USD").Return("entry-debit-1", nil)
	ml.On("Credit", ctx, mock.Anything, mock.Anything, "KES").Return("entry-credit-1", nil)
	mrc.On("Execute", ctx, mock.Anything).Return(&saga.RailResult{RailRef: "rail-001", SettledAt: time.Now()}, nil)
	mo.On("Publish", ctx, mock.Anything).Return(nil)

	orch := buildOrchestrator(t, rdb, ps, cs, mc, mr, ml, mo, map[corridor.Rail]saga.RailClient{corridor.RailMPesa: mrc})

	p, err := orch.Submit(ctx, saga.SubmitRequest{
		IdempotencyKey:  "idem-happy-1",
		SenderCountry:   "US", ReceiverCountry: "KE",
		SourceAmount:   new(big.Rat).SetInt64(100),
		SourceCurrency: "USD", TargetCurrency: "KES",
	})

	require.NoError(t, err)
	require.NotNil(t, p)
	assert.Equal(t, payment.StatusSettled, p.Status)
	assert.Equal(t, "usd-kes-mpesa", p.CorridorID)
	assert.NotNil(t, p.SettledAt)

	ml.AssertCalled(t, "Debit", ctx, mock.Anything, mock.Anything, "USD")
	ml.AssertCalled(t, "Credit", ctx, mock.Anything, mock.Anything, "KES")
	ml.AssertNotCalled(t, "Reverse", mock.Anything, mock.Anything)
	mo.AssertCalled(t, "Publish", ctx, mock.MatchedBy(func(e saga.OutboxEvent) bool {
		return e.EventType == "payment.settled"
	}))
}

func TestSagaOrchestrator_ComplianceRejection(t *testing.T) {
	ctx := context.Background()
	rdb := newMiniRedis(t)

	ps, cs, mc, mr, ml, mo := &mockPaymentStore{}, &mockCorridorStore{}, &mockCompliance{}, &mockRates{}, &mockLedger{}, &mockOutbox{}

	ps.On("Save", ctx, mock.Anything).Return(nil)
	ps.On("Update", ctx, mock.Anything).Return(nil)
	mc.On("Check", ctx, mock.Anything).Return(errors.New("sanctions match"))
	mo.On("Publish", ctx, mock.Anything).Return(nil)

	orch := buildOrchestrator(t, rdb, ps, cs, mc, mr, ml, mo, map[corridor.Rail]saga.RailClient{})

	p, err := orch.Submit(ctx, saga.SubmitRequest{
		IdempotencyKey:  "idem-compliance-1",
		SenderCountry:   "IR", ReceiverCountry: "US",
		SourceAmount: new(big.Rat).SetInt64(500), SourceCurrency: "USD", TargetCurrency: "USD",
	})

	require.Error(t, err)
	require.NotNil(t, p)
	assert.Equal(t, payment.StatusFailed, p.Status)
	assert.Contains(t, p.FailureReason, "compliance")

	cs.AssertNotCalled(t, "ListActive", mock.Anything)
	ml.AssertNotCalled(t, "Debit", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mo.AssertCalled(t, "Publish", ctx, mock.MatchedBy(func(e saga.OutboxEvent) bool {
		return e.EventType == "payment.compliance_failed"
	}))
}

func TestSagaOrchestrator_RailFailureTriggersCompensation(t *testing.T) {
	ctx := context.Background()
	rdb := newMiniRedis(t)

	ps, cs, mc, mr, ml, mo := &mockPaymentStore{}, &mockCorridorStore{}, &mockCompliance{}, &mockRates{}, &mockLedger{}, &mockOutbox{}
	mrc := &mockRailClient{}

	ps.On("Save", ctx, mock.Anything).Return(nil)
	ps.On("Update", ctx, mock.Anything).Return(nil)
	mc.On("Check", ctx, mock.Anything).Return(nil)
	cs.On("ListActive", ctx).Return(usdKesCorridors(), nil)
	mr.On("Rate", ctx, "USD", "KES").Return(new(big.Rat).SetInt64(130), nil)
	ml.On("Debit", ctx, mock.Anything, mock.Anything, "USD").Return("entry-debit-1", nil)
	ml.On("Reverse", ctx, "entry-debit-1").Return(nil)
	mrc.On("Execute", ctx, mock.Anything).Return(nil, errors.New("rail timeout"))
	mo.On("Publish", ctx, mock.Anything).Return(nil)

	orch := buildOrchestrator(t, rdb, ps, cs, mc, mr, ml, mo, map[corridor.Rail]saga.RailClient{corridor.RailMPesa: mrc})

	p, err := orch.Submit(ctx, saga.SubmitRequest{
		IdempotencyKey:  "idem-rail-fail-1",
		SenderCountry:   "US", ReceiverCountry: "KE",
		SourceAmount: new(big.Rat).SetInt64(100), SourceCurrency: "USD", TargetCurrency: "KES",
	})

	require.Error(t, err)
	require.NotNil(t, p)
	assert.Equal(t, payment.StatusFailed, p.Status)

	// 3 attempts → 3 debits, 3 reversals, 0 credits.
	ml.AssertNumberOfCalls(t, "Debit", 3)
	ml.AssertNumberOfCalls(t, "Reverse", 3)
	ml.AssertNotCalled(t, "Credit", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

func TestSagaOrchestrator_NoViableRoute(t *testing.T) {
	ctx := context.Background()
	rdb := newMiniRedis(t)

	ps, cs, mc, mr, ml, mo := &mockPaymentStore{}, &mockCorridorStore{}, &mockCompliance{}, &mockRates{}, &mockLedger{}, &mockOutbox{}

	ps.On("Save", ctx, mock.Anything).Return(nil)
	ps.On("Update", ctx, mock.Anything).Return(nil)
	mc.On("Check", ctx, mock.Anything).Return(nil)
	cs.On("ListActive", ctx).Return([]*corridor.Corridor{}, nil)
	mo.On("Publish", ctx, mock.Anything).Return(nil)

	orch := buildOrchestrator(t, rdb, ps, cs, mc, mr, ml, mo, map[corridor.Rail]saga.RailClient{})

	p, err := orch.Submit(ctx, saga.SubmitRequest{
		IdempotencyKey:  "idem-no-route-1",
		SenderCountry:   "US", ReceiverCountry: "KE",
		SourceAmount: new(big.Rat).SetInt64(100), SourceCurrency: "USD", TargetCurrency: "KES",
	})

	require.Error(t, err)
	require.NotNil(t, p)
	assert.Equal(t, payment.StatusFailed, p.Status)
	ml.AssertNotCalled(t, "Debit", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}
