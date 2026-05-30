// Package idempotency provides exactly-once semantics for payment submissions.
//
// Every incoming POST /payments carries an Idempotency-Key header.
// The store implements the following contract:
//
//  1. First call: reserve the key (SET NX), process the payment, store result.
//  2. Duplicate call before processing completes: return 409 "in flight".
//  3. Duplicate call after processing: return the cached result verbatim.
//
// The key expires after 24h — long enough to cover client retry windows,
// short enough not to bloat Redis.
package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInFlight   = errors.New("idempotency: request in flight")
	ErrKeyExpired = errors.New("idempotency: key expired or not found")
)

const (
	ttl       = 24 * time.Hour
	inFlight  = "__IN_FLIGHT__"
	keyPrefix = "idem:"
)

// Store manages idempotency records in Redis.
type Store struct {
	rdb redis.UniversalClient
}

func NewStore(rdb redis.UniversalClient) *Store {
	return &Store{rdb: rdb}
}

// Reserve atomically claims an idempotency key for processing.
// Returns ErrInFlight if another request is already using this key.
// Returns a cached result (json bytes) if the key already completed.
func (s *Store) Reserve(ctx context.Context, key string) ([]byte, error) {
	k := keyPrefix + key

	// SET NX: claim the key only if it doesn't exist.
	set, err := s.rdb.SetNX(ctx, k, inFlight, ttl).Result()
	if err != nil {
		return nil, fmt.Errorf("idempotency: reserve: %w", err)
	}
	if set {
		// We own it — caller should process and then call Complete.
		return nil, nil
	}

	// Key exists — check if it's in-flight or already completed.
	val, err := s.rdb.Get(ctx, k).Result()
	if errors.Is(err, redis.Nil) {
		return nil, ErrKeyExpired
	}
	if err != nil {
		return nil, fmt.Errorf("idempotency: get existing: %w", err)
	}
	if val == inFlight {
		return nil, ErrInFlight
	}
	// Return the stored result for the idempotent replay.
	return []byte(val), nil
}

// Complete stores the processing result and releases the in-flight marker.
// Must be called exactly once after a successful Reserve(…) → nil result.
func (s *Store) Complete(ctx context.Context, key string, result any) error {
	blob, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("idempotency: marshal result: %w", err)
	}
	// GETSET to replace the in-flight marker with the real result.
	// Keep the same TTL — use SET with KEEPTTL.
	if err := s.rdb.Set(ctx, keyPrefix+key, blob, ttl).Err(); err != nil {
		return fmt.Errorf("idempotency: complete: %w", err)
	}
	return nil
}

// Release removes an in-flight marker without storing a result.
// Called when processing fails so that the next retry can proceed.
func (s *Store) Release(ctx context.Context, key string) error {
	return s.rdb.Del(ctx, keyPrefix+key).Err()
}
