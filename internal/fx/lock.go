// Package fx implements FX rate locking for cross-border payments.
//
// When a rate is quoted to a sender, it must be locked for the duration of
// payment execution. Without a lock, market movement between quote and
// execution causes the platform to absorb slippage.
//
// This package implements the HARD_TTL strategy — full strategy discussion
// is in internal/fx/strategy.go of the fx-rate-lock service.
package fx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var (
	ErrLockExpired  = errors.New("fx: rate lock expired")
	ErrLockNotFound = errors.New("fx: rate lock not found")
	ErrLockConflict = errors.New("fx: lock already consumed")
)

const lockTTL = 30 * time.Second

type LockID string

func newLockID() LockID { return LockID(uuid.NewString()) }

type RateLock struct {
	ID           LockID
	PaymentID    string
	FromCurrency string
	ToCurrency   string
	Rate         string   // rational string e.g. "130450/1000"
	SourceAmount string
	DestAmount   string
	LockedAt     time.Time
	ExpiresAt    time.Time
	Consumed     bool
}

func (l *RateLock) IsExpired(now time.Time) bool {
	return now.After(l.ExpiresAt)
}

// Service locks and consumes FX rates for payments.
type Service struct {
	rdb redis.UniversalClient
}

func NewService(rdb redis.UniversalClient) *Service {
	return &Service{rdb: rdb}
}

// Lock acquires a rate lock for a payment. The rate is applied immediately
// to compute the destination amount.
func (s *Service) Lock(ctx context.Context, paymentID, from, to string, sourceAmount *big.Rat, rate *big.Rat) (*RateLock, error) {
	now := time.Now().UTC()
	destAmount := new(big.Rat).Mul(sourceAmount, rate)

	lock := &RateLock{
		ID:           newLockID(),
		PaymentID:    paymentID,
		FromCurrency: from,
		ToCurrency:   to,
		Rate:         rate.RatString(),
		SourceAmount: sourceAmount.RatString(),
		DestAmount:   destAmount.RatString(),
		LockedAt:     now,
		ExpiresAt:    now.Add(lockTTL),
	}

	blob, _ := json.Marshal(lock)
	key := "fx:lock:" + string(lock.ID)

	if err := s.rdb.Set(ctx, key, blob, lockTTL).Err(); err != nil {
		return nil, fmt.Errorf("fx: persisting lock: %w", err)
	}
	// Index: payment → lock (for idempotent re-fetch).
	s.rdb.Set(ctx, "fx:lock:pay:"+paymentID, string(lock.ID), lockTTL)

	return lock, nil
}

// Consume atomically transitions the lock to consumed via a Lua CAS script.
// Exactly one caller wins; concurrent duplicates get ErrLockConflict.
var consumeScript = redis.NewScript(`
local key = KEYS[1]
local blob = redis.call("GET", key)
if not blob then return redis.error_reply("not_found") end
local lock = cjson.decode(blob)
if lock["Consumed"] then return redis.error_reply("conflict") end
lock["Consumed"] = true
redis.call("SET", key, cjson.encode(lock), "KEEPTTL")
return "ok"
`)

func (s *Service) Consume(ctx context.Context, lockID LockID) (*RateLock, error) {
	key := "fx:lock:" + string(lockID)

	result, err := consumeScript.Run(ctx, s.rdb, []string{key}).Text()
	if err != nil {
		switch err.Error() {
		case "not_found":
			return nil, fmt.Errorf("%w: %s", ErrLockNotFound, lockID)
		case "conflict":
			return nil, fmt.Errorf("%w: %s", ErrLockConflict, lockID)
		default:
			return nil, fmt.Errorf("fx: consume: %w", err)
		}
	}
	if result != "ok" {
		return nil, fmt.Errorf("fx: unexpected consume result: %s", result)
	}

	blob, err := s.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("%w: %s", ErrLockExpired, lockID)
	}
	var lock RateLock
	if err := json.Unmarshal(blob, &lock); err != nil {
		return nil, fmt.Errorf("fx: unmarshal lock: %w", err)
	}
	return &lock, nil
}

// Get retrieves a lock by ID for inspection.
func (s *Service) Get(ctx context.Context, lockID LockID) (*RateLock, error) {
	blob, err := s.rdb.Get(ctx, "fx:lock:"+string(lockID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("%w: %s", ErrLockNotFound, lockID)
	}
	if err != nil {
		return nil, err
	}
	var lock RateLock
	return &lock, json.Unmarshal(blob, &lock)
}
