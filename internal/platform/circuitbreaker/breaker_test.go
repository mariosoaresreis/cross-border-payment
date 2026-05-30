package circuitbreaker_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thunes/payment-routing/internal/platform/circuitbreaker"
)

func TestBreaker_OpensAfterFailureThreshold(t *testing.T) {
	cfg := circuitbreaker.Config{
		FailureThreshold: 3,
		WindowDuration:   60 * time.Second,
		OpenDuration:     30 * time.Second,
		SuccessThreshold: 2,
	}
	b := circuitbreaker.New("usd-kes", cfg)
	now := time.Now()

	require.NoError(t, b.Allow(now))
	assert.Equal(t, circuitbreaker.StateClosed, b.State())

	// 3 failures → breaker opens
	b.RecordFailure(now)
	b.RecordFailure(now)
	b.RecordFailure(now)
	assert.Equal(t, circuitbreaker.StateOpen, b.State())

	// Calls are now rejected
	err := b.Allow(now)
	require.Error(t, err)
}

func TestBreaker_HalfOpenAfterCooldown(t *testing.T) {
	cfg := circuitbreaker.Config{
		FailureThreshold: 2,
		WindowDuration:   60 * time.Second,
		OpenDuration:     10 * time.Second,
		SuccessThreshold: 2,
	}
	b := circuitbreaker.New("usd-kes", cfg)
	now := time.Now()

	b.RecordFailure(now)
	b.RecordFailure(now)
	assert.Equal(t, circuitbreaker.StateOpen, b.State())

	// Before cooldown — still open
	require.Error(t, b.Allow(now.Add(5*time.Second)))

	// After cooldown — half-open probe allowed
	require.NoError(t, b.Allow(now.Add(11*time.Second)))
	assert.Equal(t, circuitbreaker.StateHalfOpen, b.State())
}

func TestBreaker_ClosesAfterSuccessfulProbes(t *testing.T) {
	cfg := circuitbreaker.Config{
		FailureThreshold: 2,
		WindowDuration:   60 * time.Second,
		OpenDuration:     5 * time.Second,
		SuccessThreshold: 2,
	}
	b := circuitbreaker.New("usd-kes", cfg)
	now := time.Now()

	b.RecordFailure(now)
	b.RecordFailure(now)

	// Transition to half-open
	_ = b.Allow(now.Add(6 * time.Second))

	// Two successes close the breaker
	b.RecordSuccess(now.Add(6 * time.Second))
	b.RecordSuccess(now.Add(6 * time.Second))
	assert.Equal(t, circuitbreaker.StateClosed, b.State())
}

func TestBreaker_HalfOpenFailureReopens(t *testing.T) {
	cfg := circuitbreaker.Config{
		FailureThreshold: 2,
		WindowDuration:   60 * time.Second,
		OpenDuration:     5 * time.Second,
		SuccessThreshold: 3,
	}
	b := circuitbreaker.New("usd-kes", cfg)
	now := time.Now()

	b.RecordFailure(now)
	b.RecordFailure(now)

	// Go half-open
	_ = b.Allow(now.Add(6 * time.Second))
	assert.Equal(t, circuitbreaker.StateHalfOpen, b.State())

	// Probe fails → back to open
	b.RecordFailure(now.Add(6 * time.Second))
	assert.Equal(t, circuitbreaker.StateOpen, b.State())
}
