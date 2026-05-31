//go:build integration

package idempotency_test

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/thunes/payment-routing/internal/platform/idempotency"
)

func startRedis(t *testing.T) redis.UniversalClient {
	t.Helper()
	ctx := context.Background()
	c, err := tcredis.Run(ctx, "redis:7-alpine")
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Terminate(ctx) })

	addr, err := c.Endpoint(ctx, "")
	require.NoError(t, err)

	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestIdempotencyStore_Integration_ReserveAndComplete(t *testing.T) {
	rdb := startRedis(t)
	store := idempotency.NewStore(rdb)
	ctx := context.Background()

	// First Reserve → nil (key is new, we own it).
	cached, err := store.Reserve(ctx, "key-1")
	require.NoError(t, err)
	assert.Nil(t, cached, "first reserve should return nil (no cached result)")

	// Second Reserve before Complete → ErrInFlight.
	_, err = store.Reserve(ctx, "key-1")
	require.ErrorIs(t, err, idempotency.ErrInFlight)

	// Complete with a result.
	type result struct{ ID string }
	require.NoError(t, store.Complete(ctx, "key-1", result{ID: "pay-123"}))

	// Third Reserve after Complete → returns cached bytes.
	cached, err = store.Reserve(ctx, "key-1")
	require.NoError(t, err)
	require.NotNil(t, cached)
	assert.Contains(t, string(cached), "pay-123")
}

func TestIdempotencyStore_Integration_Release(t *testing.T) {
	rdb := startRedis(t)
	store := idempotency.NewStore(rdb)
	ctx := context.Background()

	// Reserve → in-flight.
	_, err := store.Reserve(ctx, "key-release")
	require.NoError(t, err)

	// Simulate failure — release the in-flight marker.
	require.NoError(t, store.Release(ctx, "key-release"))

	// Should be able to reserve again.
	cached, err := store.Reserve(ctx, "key-release")
	require.NoError(t, err)
	assert.Nil(t, cached, "after release the key should be claimable again")
}

func TestIdempotencyStore_Integration_ConcurrentReserve(t *testing.T) {
	rdb := startRedis(t)
	store := idempotency.NewStore(rdb)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	wins := 0
	inflight := 0
	results := make(chan error, 10)

	for i := 0; i < 10; i++ {
		go func() {
			cached, err := store.Reserve(ctx, "key-concurrent")
			if err != nil {
				results <- err
				return
			}
			_ = cached
			results <- nil
		}()
	}

	for i := 0; i < 10; i++ {
		err := <-results
		if err == nil {
			wins++
		} else if err == idempotency.ErrInFlight {
			inflight++
		}
	}
	assert.Equal(t, 1, wins, "exactly one goroutine should win the reserve")
	assert.Equal(t, 9, inflight, "all others should see in-flight")
}
