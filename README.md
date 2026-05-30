# Cross-Border Payment Routing Engine

A production-grade Go implementation of the core routing engine behind a
network like Thunes. Designed to show — not just describe — the engineering
decisions that matter in a system design interview.

---

## What this implements

| Concept | Where |
|---|---|
| Payment state machine | `internal/payment/domain.go` |
| Corridor scoring + Dijkstra multi-hop | `internal/corridor/graph.go` |
| Saga orchestrator with compensation | `internal/saga/orchestrator.go` |
| FX rate lock (TTL + CAS) | `internal/fx/lock.go` |
| Circuit breaker per corridor | `internal/platform/circuitbreaker/` |
| Idempotency (exactly-once submission) | `internal/platform/idempotency/` |
| Transactional outbox (exactly-once Kafka) | `internal/outbox/relay.go` |
| Double-entry ledger schema | `migrations/001_schema.sql` |

---

## Architecture

```
POST /v1/payments
      │
      ▼
 Idempotency check (Redis SET NX)
      │ first call
      ▼
 Payment{SUBMITTED} → Postgres
      │
      ▼
 Compliance gate ──── reject → FAILED
      │ pass
      ▼
 Routing loop (up to 3 attempts):
   ├─ Build corridor graph (Dijkstra, max 3 hops)
   ├─ Filter open circuit breakers
   ├─ Select best route by score(cost, speed, reliability)
   ├─ Lock FX rate (Redis SET NX + TTL)
   └─ Saga:
        DEBIT sender ledger
        CONSUME FX lock (Lua CAS)
        CALL rail connector ──── fail → REVERSE debit → retry next corridor
        CREDIT receiver ledger
        SETTLED ✓
              │
              └─ Outbox event → Kafka (transactional, relay polls every 500ms)
```

---

## Key design decisions

### 1. Saga pattern (not 2PC)

Cross-border payments span multiple systems: the ledger, the rail connector,
and the receiver's bank. A two-phase commit across all of them would require
every participant to implement the XA protocol — almost no modern SaaS does.

The saga runs local transactions with compensating actions:
- Debit sender → compensate: credit sender (reversal)
- Execute on rail → compensate: refund via rail
- Credit receiver → compensate: debit receiver + rail refund

If the process crashes mid-saga, the orchestrator replays from the last
persisted state on restart (the payment's status is durable in Postgres).

### 2. Circuit breaker per corridor (not per rail)

SWIFT might serve 40 corridors. If USD→NGN degrades, opening the entire SWIFT
circuit blocks USD→KES unnecessarily. The `circuitbreaker.Registry` keeps one
`Breaker` per corridor ID, with configurable thresholds.

State machine: `CLOSED → OPEN → HALF_OPEN → CLOSED`

### 3. Idempotency at two layers

**Layer 1 — API submission**: the `Idempotency-Key` header maps to a Redis key
(SET NX). The first call claims it; duplicates get the cached response.

**Layer 2 — Rail execution**: each rail call includes a stable idempotency key
`{payment_id}:exec:{corridor_id}`. If the process crashes after the rail
accepted the payment but before we wrote the result, the retry gets the same
outcome without double-charging.

### 4. FX lock with CAS

Rate is locked in Redis with a 30s TTL. Consuming the lock uses a Lua script
so the read-modify-write is atomic. Two concurrent execution attempts cannot
both consume the same lock — the second gets `ErrLockConflict`.

### 5. Transactional outbox (exactly-once Kafka delivery)

Writing to Postgres and Kafka in the same "transaction" requires 2PC — which
Kafka doesn't support. Instead:
1. The event is inserted into an `outbox` table **in the same Postgres transaction** as the payment status update.
2. A relay goroutine polls `outbox WHERE published_at IS NULL` and publishes to Kafka.
3. Only after a Kafka ack does the relay mark the row published.

This gives at-least-once delivery. Kafka consumers deduplicate on `payment_id`.

### 6. Multi-hop routing via Dijkstra

The corridor graph is a directed weighted graph: nodes are `(country, currency)`
pairs, edges are active corridors. `FindRoutes` runs Dijkstra with a 3-hop cap.

Example: USD→KES has no direct corridor. The graph finds:
```
USD (US) → EUR (DE) [SEPA]  → KES (KE) [M-Pesa]
           score=0.15           score=0.12   total=0.27
```

Score = `0.40×normalised_cost + 0.35×normalised_speed + 0.25×(1-success_rate)`

---

## Running locally

```bash
make docker-up

# Submit a payment
curl -X POST http://localhost:8080/v1/payments \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{
    "sender_country": "US",
    "receiver_country": "KE",
    "source_amount": "100",
    "source_currency": "USD",
    "target_currency": "KES"
  }'

# Poll status
curl http://localhost:8080/v1/payments/{id}
```

```bash
make test
```

---

## ADR-001: big.Rat for all monetary values

`float64` cannot represent 130.45 exactly. At 10,000 payments/day a rounding
error of 0.000001 USD per transaction becomes a reconciliation nightmare.
`math/big.Rat` stores exact rational numbers. Stored in Postgres as the
rational string (`"26090/200"`) to avoid casting loss.

## ADR-002: Redis for locks, Postgres for durability

Redis: sub-millisecond reads, native TTL, Lua CAS for atomic transitions.
Postgres: durable audit trail, reconciliation queries, replay on Redis loss.
The FX lock service writes to Redis only; the payment state lives in Postgres.

## ADR-003: Outbox over Kafka transactions

Kafka transactions (EOS) require the producer to be the same process as the
consumer coordinator — impractical in a multi-service architecture where the
payment service and the event consumer are separate. The outbox is simpler,
fully Postgres-native, and requires no Kafka config changes.
