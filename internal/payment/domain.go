// Package payment contains the core domain model.
//
// A Payment is the aggregate root. Everything else (routing, FX, saga)
// acts on behalf of a Payment — they never own the lifecycle.
package payment

import (
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/google/uuid"
)

// --- Sentinel errors ----------------------------------------------------------

var (
	ErrNotFound        = errors.New("payment: not found")
	ErrInvalidTransition = errors.New("payment: invalid status transition")
	ErrIdempotentReplay = errors.New("payment: idempotent replay — returning existing result")
)

// --- Value objects ------------------------------------------------------------

type ID string

func NewID() ID { return ID(uuid.NewString()) }

type Status string

const (
	StatusSubmitted  Status = "SUBMITTED"
	StatusCompliance Status = "COMPLIANCE"
	StatusRouting    Status = "ROUTING"
	StatusFXLocked   Status = "FX_LOCKED"
	StatusExecuting  Status = "EXECUTING"
	StatusSettled    Status = "SETTLED"
	StatusFailed     Status = "FAILED"
	StatusRefunded   Status = "REFUNDED"
)

// validTransitions defines the allowed state machine edges.
var validTransitions = map[Status][]Status{
	StatusSubmitted:  {StatusCompliance},
	StatusCompliance: {StatusRouting, StatusFailed},
	StatusRouting:    {StatusFXLocked, StatusFailed},
	StatusFXLocked:   {StatusExecuting, StatusRouting}, // back to ROUTING on FX expiry
	StatusExecuting:  {StatusSettled, StatusFailed},
	StatusFailed:     {StatusRouting, StatusRefunded}, // retry or give up
}

// CurrencyAmount pairs a decimal value with its ISO-4217 currency code.
// big.Rat gives exact decimal arithmetic — never float64 for money.
type CurrencyAmount struct {
	Value    *big.Rat
	Currency string // "USD", "KES", "NGN", …
}

func (a CurrencyAmount) String() string {
	return a.Value.FloatString(2) + " " + a.Currency
}

// --- Aggregate root -----------------------------------------------------------

type Payment struct {
	ID             ID
	IdempotencyKey string
	SenderCountry  string
	ReceiverCountry string
	Source         CurrencyAmount
	Destination    CurrencyAmount // filled after FX lock
	Status         Status
	CorridorID     string   // set during ROUTING
	FXLockID       string   // set during FX_LOCKED
	HopChain       []string // multi-hop: ["USD→EUR", "EUR→KES"]
	RetryCount     int
	CreatedAt      time.Time
	UpdatedAt      time.Time
	SettledAt      *time.Time
	FailureReason  string
}

// Transition moves the payment to a new status if the edge is valid.
func (p *Payment) Transition(to Status, now time.Time) error {
	allowed, ok := validTransitions[p.Status]
	if !ok {
		return fmt.Errorf("%w: %s has no outgoing edges", ErrInvalidTransition, p.Status)
	}
	for _, s := range allowed {
		if s == to {
			p.Status = to
			p.UpdatedAt = now
			if to == StatusSettled {
				p.SettledAt = &now
			}
			return nil
		}
	}
	return fmt.Errorf("%w: %s → %s not allowed", ErrInvalidTransition, p.Status, to)
}

// IsTerminal returns true when the payment can no longer be retried.
func (p *Payment) IsTerminal() bool {
	return p.Status == StatusSettled || p.Status == StatusRefunded
}
