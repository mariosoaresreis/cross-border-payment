//go:build integration

package outbox_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/thunes/payment-routing/internal/outbox"
)

// ---------------------------------------------------------------------------
// Container setup
// ---------------------------------------------------------------------------

func startPostgres(t *testing.T) *sqlx.DB {
	t.Helper()
	ctx := context.Background()

	c, err := tcpostgres.Run(ctx,
		"postgres:16-alpine",
		tcpostgres.WithDatabase("testdb"),
		tcpostgres.WithUsername("test"),
		tcpostgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Terminate(ctx) })

	dsn, err := c.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	db, err := sqlx.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	require.NoError(t, db.Ping())
	applySchema(t, db)
	return db
}

func applySchema(t *testing.T, db *sqlx.DB) {
	t.Helper()
	schema, err := os.ReadFile("../../migrations/001_schema.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(schema))
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// Fake Kafka producer
// ---------------------------------------------------------------------------

type captureProducer struct {
	messages []capturedMsg
}

type capturedMsg struct {
	topic   string
	key     string
	payload []byte
}

func (p *captureProducer) Produce(_ context.Context, topic, key string, payload []byte) error {
	p.messages = append(p.messages, capturedMsg{topic: topic, key: key, payload: payload})
	return nil
}

type failProducer struct{}

func (failProducer) Produce(_ context.Context, _, _ string, _ []byte) error {
	return fmt.Errorf("kafka unavailable")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestOutboxPublisher_Integration_InsertAndQuery(t *testing.T) {
	db := startPostgres(t)
	pub := outbox.NewPublisher(db)
	ctx := context.Background()

	ev := outbox.Event{
		ID:        uuid.NewString(),
		EventType: "payment.settled",
		PaymentID: "pay-001",
		Payload:   []byte(`{"amount":"100"}`),
	}
	require.NoError(t, pub.Publish(ctx, ev))

	// Verify the row is visible and unpublished.
	var count int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox WHERE id = $1 AND published_at IS NULL", ev.ID,
	).Scan(&count))
	assert.Equal(t, 1, count)
}

func TestOutboxRelay_Integration_FlushPublishesAndMarks(t *testing.T) {
	db := startPostgres(t)
	ctx := context.Background()

	// Insert two unpublished events directly.
	for i := 0; i < 2; i++ {
		_, err := db.ExecContext(ctx,
			`INSERT INTO outbox (id, event_type, payment_id, payload, created_at)
			 VALUES ($1, $2, $3, $4, now())`,
			uuid.NewString(), "payment.settled", fmt.Sprintf("pay-%d", i),
			json.RawMessage(`{"test":true}`),
		)
		require.NoError(t, err)
	}

	producer := &captureProducer{}
	relay := outbox.NewRelay(db, producer, 10*time.Millisecond, zerolog.Nop())

	// Run relay for one tick.
	ctx2, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	relay.Run(ctx2)

	// Both events should have been produced.
	assert.Equal(t, 2, len(producer.messages))
	assert.Equal(t, "payments.events", producer.messages[0].topic)

	// Both rows should now be marked published.
	var unpublished int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox WHERE published_at IS NULL").Scan(&unpublished))
	assert.Equal(t, 0, unpublished)
}

func TestOutboxRelay_Integration_KafkaFailureDoesNotMark(t *testing.T) {
	db := startPostgres(t)
	ctx := context.Background()

	evID := uuid.NewString()
	_, err := db.ExecContext(ctx,
		`INSERT INTO outbox (id, event_type, payment_id, payload, created_at)
		 VALUES ($1, 'payment.settled', 'pay-fail', '{}', now())`, evID)
	require.NoError(t, err)

	relay := outbox.NewRelay(db, failProducer{}, 10*time.Millisecond, zerolog.Nop())

	ctx2, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	relay.Run(ctx2)

	// Row must still be unpublished after Kafka failure.
	var count int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox WHERE id = $1 AND published_at IS NULL", evID,
	).Scan(&count))
	assert.Equal(t, 1, count)
}

func TestOutboxRelay_Integration_IdempotentFlush(t *testing.T) {
	db := startPostgres(t)
	ctx := context.Background()

	evID := uuid.NewString()
	_, err := db.ExecContext(ctx,
		`INSERT INTO outbox (id, event_type, payment_id, payload, created_at)
		 VALUES ($1, 'payment.settled', 'pay-idem', '{}', now())`, evID)
	require.NoError(t, err)

	producer := &captureProducer{}
	relay := outbox.NewRelay(db, producer, 10*time.Millisecond, zerolog.Nop())

	// Two relay runs — event should only be produced once.
	ctx2, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	relay.Run(ctx2)

	assert.Equal(t, 1, len(producer.messages), "relay must produce each event exactly once")
}
