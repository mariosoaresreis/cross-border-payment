//go:build integration

package fx_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/thunes/payment-routing/internal/fx"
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

func TestFXLock_Integration_LockAndGet(t *testing.T) {
	rdb := startRedis(t)
	svc := fx.NewService(rdb)
	ctx := context.Background()

	srcAmount := new(big.Rat).SetInt64(100) // 100 USD
	rate := new(big.Rat).SetInt64(130)      // 1 USD = 130 KES

	lock, err := svc.Lock(ctx, "pay-001", "USD", "KES", srcAmount, rate)
	require.NoError(t, err)
	require.NotEmpty(t, lock.ID)
	assert.Equal(t, "USD", lock.FromCurrency)
	assert.Equal(t, "KES", lock.ToCurrency)
	assert.False(t, lock.Consumed)

	// Dest amount = 100 * 130 = 13000 KES.
	destRat, ok := new(big.Rat).SetString(lock.DestAmount)
	require.True(t, ok)
	expected := new(big.Rat).SetInt64(13000)
	assert.Equal(t, 0, destRat.Cmp(expected))

	// Get should return the same lock.
	got, err := svc.Get(ctx, lock.ID)
	require.NoError(t, err)
	assert.Equal(t, lock.ID, got.ID)
}

func TestFXLock_Integration_ConsumeSucceeds(t *testing.T) {
	rdb := startRedis(t)
	svc := fx.NewService(rdb)
	ctx := context.Background()

	lock, err := svc.Lock(ctx, "pay-002", "USD", "KES", new(big.Rat).SetInt64(50), new(big.Rat).SetInt64(130))
	require.NoError(t, err)

	consumed, err := svc.Consume(ctx, lock.ID)
	require.NoError(t, err)
	assert.True(t, consumed.Consumed)
}

func TestFXLock_Integration_DoubleConsumeFails(t *testing.T) {
	rdb := startRedis(t)
	svc := fx.NewService(rdb)
	ctx := context.Background()

	lock, err := svc.Lock(ctx, "pay-003", "USD", "KES", new(big.Rat).SetInt64(75), new(big.Rat).SetInt64(130))
	require.NoError(t, err)

	_, err = svc.Consume(ctx, lock.ID)
	require.NoError(t, err)

	// Second consume must fail with ErrLockConflict.
	_, err = svc.Consume(ctx, lock.ID)
	require.Error(t, err)
	assert.ErrorIs(t, err, fx.ErrLockConflict)
}

func TestFXLock_Integration_GetMissingKey(t *testing.T) {
	rdb := startRedis(t)
	svc := fx.NewService(rdb)
	ctx := context.Background()

	_, err := svc.Get(ctx, "non-existent-lock-id")
	require.Error(t, err)
	assert.ErrorIs(t, err, fx.ErrLockNotFound)
}

func TestFXLock_Integration_ConsumeNonExistentKey(t *testing.T) {
	rdb := startRedis(t)
	svc := fx.NewService(rdb)
	ctx := context.Background()

	_, err := svc.Consume(ctx, "ghost-lock-id")
	require.Error(t, err)
	// The Lua script returns "not_found" which maps to ErrLockNotFound.
	assert.ErrorIs(t, err, fx.ErrLockNotFound)
}
