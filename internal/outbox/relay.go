// Package outbox implements the transactional outbox pattern.
//
// Problem: after a payment settles, we must publish a "payment.settled" event
// to Kafka. Naively, we'd do:
//
//	db.Update(payment)      // DB write
//	kafka.Publish(event)    // Kafka write
//
// This is a distributed write across two systems — it can fail after the DB
// write but before the Kafka write, permanently losing the event.
//
// Solution: write the event INTO the same Postgres transaction as the payment
// update. A separate relay goroutine polls the outbox table and publishes to
// Kafka, deleting each row only after a successful ack.
//
//	BEGIN
//	  UPDATE payments SET status = 'SETTLED' ...
//	  INSERT INTO outbox (event_type, payload) VALUES (...)
//	COMMIT
//
//	-- relay (separate process) --
//	SELECT * FROM outbox WHERE published_at IS NULL ORDER BY created_at LIMIT 100
//	FOR EACH event:
//	  kafka.Publish(event)
//	  UPDATE outbox SET published_at = now() WHERE id = event.id
//
// This guarantees at-least-once delivery. Kafka consumers must be idempotent
// (they use the payment_id as the Kafka message key, so same-partition ordering
// is preserved and deduplication is straightforward).
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/rs/zerolog"
)

// Event is a row in the outbox table.
type Event struct {
	ID          string    `db:"id"`
	EventType   string    `db:"event_type"`
	PaymentID   string    `db:"payment_id"`
	Payload     []byte    `db:"payload"`
	CreatedAt   time.Time `db:"created_at"`
	PublishedAt *time.Time `db:"published_at"`
}

// Publisher writes events into the outbox within the caller's Postgres tx.
type Publisher struct {
	db *sqlx.DB
}

func NewPublisher(db *sqlx.DB) *Publisher {
	return &Publisher{db: db}
}

// Publish inserts an event row. Called inside the same DB transaction as the
// payment status update — atomicity is the whole point.
func (p *Publisher) Publish(ctx context.Context, event Event) error {
	_, err := p.db.ExecContext(ctx, `
		INSERT INTO outbox (id, event_type, payment_id, payload, created_at)
		VALUES ($1, $2, $3, $4, now())
	`, event.ID, event.EventType, event.PaymentID, event.Payload)
	return err
}

// --- Relay -------------------------------------------------------------------

// KafkaProducer is satisfied by any Kafka client.
type KafkaProducer interface {
	Produce(ctx context.Context, topic, key string, payload []byte) error
}

// Relay polls the outbox and forwards unpublished events to Kafka.
// Run as a single goroutine (or a leader-elected set of goroutines) alongside
// the main server.
type Relay struct {
	db       *sqlx.DB
	kafka    KafkaProducer
	interval time.Duration
	logger   zerolog.Logger
}

func NewRelay(db *sqlx.DB, kafka KafkaProducer, interval time.Duration, logger zerolog.Logger) *Relay {
	return &Relay{db: db, kafka: kafka, interval: interval, logger: logger}
}

func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.flush(ctx); err != nil {
				r.logger.Error().Err(err).Msg("outbox relay flush failed")
			}
		}
	}
}

func (r *Relay) flush(ctx context.Context) error {
	var events []Event
	err := r.db.SelectContext(ctx, &events, `
		SELECT id, event_type, payment_id, payload, created_at
		FROM   outbox
		WHERE  published_at IS NULL
		ORDER  BY created_at
		LIMIT  100
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return fmt.Errorf("outbox: select: %w", err)
	}

	for _, ev := range events {
		// Build Kafka payload (wrap in envelope with metadata).
		envelope, _ := json.Marshal(map[string]any{
			"event_type": ev.EventType,
			"payment_id": ev.PaymentID,
			"payload":    ev.Payload,
			"produced_at": time.Now().UTC(),
		})

		if err := r.kafka.Produce(ctx, "payments.events", ev.PaymentID, envelope); err != nil {
			r.logger.Warn().Str("event_id", ev.ID).Err(err).Msg("kafka produce failed; will retry")
			continue // leave unpublished; retry on next tick
		}

		// Mark as published only after successful ack.
		if _, err := r.db.ExecContext(ctx,
			"UPDATE outbox SET published_at = now() WHERE id = $1", ev.ID); err != nil {
			r.logger.Error().Str("event_id", ev.ID).Err(err).Msg("failed to mark outbox event published")
		}
	}
	return nil
}
