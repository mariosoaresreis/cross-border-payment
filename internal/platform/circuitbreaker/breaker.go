// Package circuitbreaker implements a per-corridor circuit breaker.
//
// State machine:
//
//	CLOSED ──N failures in window──► OPEN
//	OPEN   ──backoff expires──►      HALF_OPEN
//	HALF_OPEN ──probe succeeds──►    CLOSED
//	HALF_OPEN ──probe fails──►       OPEN
//
// Why per-corridor and not per-rail?
//   A single rail (e.g. SWIFT) may serve many corridors. USD→KES might be
//   degraded while USD→NGN works fine. Opening the entire SWIFT rail would
//   block healthy corridors unnecessarily.
package circuitbreaker

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type State string

const (
	StateClosed   State = "CLOSED"
	StateOpen     State = "OPEN"
	StateHalfOpen State = "HALF_OPEN"
)

// Config controls breaker sensitivity per corridor.
// In production, exotic EM corridors get higher thresholds because
// occasional timeouts are expected from the rails.
type Config struct {
	FailureThreshold int           // failures in window before opening
	WindowDuration   time.Duration // rolling window for failure counting
	OpenDuration     time.Duration // how long to stay open before half-open probe
	SuccessThreshold int           // consecutive successes in half-open before closing
}

func DefaultConfig() Config {
	return Config{
		FailureThreshold: 5,
		WindowDuration:   60 * time.Second,
		OpenDuration:     30 * time.Second,
		SuccessThreshold: 2,
	}
}

type Breaker struct {
	mu             sync.Mutex
	corridorID     string
	cfg            Config
	state          State
	failures       []time.Time // rolling window of failure timestamps
	openedAt       time.Time
	halfOpenWins   int
}

func New(corridorID string, cfg Config) *Breaker {
	return &Breaker{corridorID: corridorID, cfg: cfg, state: StateClosed}
}

// Allow returns nil if the circuit is closed or half-open.
// Returns an error if the circuit is open (caller must skip this corridor).
func (b *Breaker) Allow(now time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		return nil
	case StateOpen:
		if now.Sub(b.openedAt) >= b.cfg.OpenDuration {
			b.state = StateHalfOpen
			b.halfOpenWins = 0
			return nil // allow the probe
		}
		return fmt.Errorf("circuit breaker OPEN for corridor %s (reopens in %s)",
			b.corridorID,
			b.openedAt.Add(b.cfg.OpenDuration).Sub(now).Round(time.Second))
	case StateHalfOpen:
		return nil // allow a single probe
	default:
		return nil
	}
}

// RecordSuccess records a successful call. In HALF_OPEN, enough successes
// close the breaker again.
func (b *Breaker) RecordSuccess(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == StateHalfOpen {
		b.halfOpenWins++
		if b.halfOpenWins >= b.cfg.SuccessThreshold {
			b.state = StateClosed
			b.failures = nil
		}
	}
}

// RecordFailure records a failed call. In HALF_OPEN, any failure re-opens.
// In CLOSED, once the failure count in the window exceeds the threshold, opens.
func (b *Breaker) RecordFailure(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == StateHalfOpen {
		b.state = StateOpen
		b.openedAt = now
		return
	}

	// Prune failures outside the rolling window.
	cutoff := now.Add(-b.cfg.WindowDuration)
	pruned := b.failures[:0]
	for _, t := range b.failures {
		if t.After(cutoff) {
			pruned = append(pruned, t)
		}
	}
	b.failures = append(pruned, now)

	if len(b.failures) >= b.cfg.FailureThreshold {
		b.state = StateOpen
		b.openedAt = now
		b.failures = nil
	}
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// --- Registry -----------------------------------------------------------------

// Registry holds one breaker per corridor, created on first use.
type Registry struct {
	mu       sync.Mutex
	breakers map[string]*Breaker
	cfg      Config
}

func NewRegistry(cfg Config) *Registry {
	return &Registry{breakers: make(map[string]*Breaker), cfg: cfg}
}

func (r *Registry) For(corridorID string) *Breaker {
	r.mu.Lock()
	defer r.mu.Unlock()
	if b, ok := r.breakers[corridorID]; ok {
		return b
	}
	b := New(corridorID, r.cfg)
	r.breakers[corridorID] = b
	return b
}

// IsAllowed returns nil if the corridor is available, or an error to skip it.
func (r *Registry) IsAllowed(ctx context.Context, corridorID string) error {
	return r.For(corridorID).Allow(time.Now())
}
