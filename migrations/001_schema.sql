-- 001_create_payments.sql

CREATE TABLE IF NOT EXISTS payments (
    id               TEXT        PRIMARY KEY,
    idempotency_key  TEXT        UNIQUE NOT NULL,
    sender_country   CHAR(2)     NOT NULL,
    receiver_country CHAR(2)     NOT NULL,

    source_amount    TEXT        NOT NULL,  -- big.Rat rational string
    source_currency  CHAR(3)     NOT NULL,
    dest_amount      TEXT,
    dest_currency    CHAR(3),

    status           TEXT        NOT NULL DEFAULT 'SUBMITTED'
                         CHECK (status IN (
                             'SUBMITTED','COMPLIANCE','ROUTING','FX_LOCKED',
                             'EXECUTING','SETTLED','FAILED','REFUNDED'
                         )),
    corridor_id      TEXT,
    fx_lock_id       TEXT,
    hop_chain        TEXT[],
    retry_count      INT         NOT NULL DEFAULT 0,
    failure_reason   TEXT,

    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    settled_at       TIMESTAMPTZ
);

CREATE INDEX ix_payments_status        ON payments (status);
CREATE INDEX ix_payments_idempotency   ON payments (idempotency_key);
CREATE INDEX ix_payments_updated_at    ON payments (updated_at);

-- ----------------------------------------------------------------

CREATE TABLE IF NOT EXISTS corridors (
    id               TEXT        PRIMARY KEY,
    from_country     CHAR(2)     NOT NULL,
    to_country       CHAR(2)     NOT NULL,
    from_currency    CHAR(3)     NOT NULL,
    to_currency      CHAR(3)     NOT NULL,
    rail             TEXT        NOT NULL,
    fee_flat         NUMERIC(12,4) NOT NULL DEFAULT 0,
    fee_bps          INT         NOT NULL DEFAULT 0,
    median_ttf_sec   INT         NOT NULL DEFAULT 3600,
    success_rate_7d  NUMERIC(5,4) NOT NULL DEFAULT 1.0,
    prefund_balance  NUMERIC(20,4) NOT NULL DEFAULT 0,
    active           BOOLEAN     NOT NULL DEFAULT true,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX ix_corridors_from_to ON corridors (from_country, to_country);
CREATE INDEX ix_corridors_active  ON corridors (active) WHERE active = true;

-- ----------------------------------------------------------------
-- Transactional outbox — events written in same tx as payment update

CREATE TABLE IF NOT EXISTS outbox (
    id           TEXT        PRIMARY KEY,
    event_type   TEXT        NOT NULL,
    payment_id   TEXT        NOT NULL,
    payload      JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ            -- null = unpublished
);

CREATE INDEX ix_outbox_unpublished ON outbox (created_at)
    WHERE published_at IS NULL;

-- ----------------------------------------------------------------
-- Ledger — double-entry bookkeeping

CREATE TABLE IF NOT EXISTS ledger_entries (
    id           TEXT        PRIMARY KEY,
    payment_id   TEXT        NOT NULL,
    entry_type   TEXT        NOT NULL CHECK (entry_type IN ('DEBIT','CREDIT','REVERSAL')),
    amount       TEXT        NOT NULL,  -- rational string
    currency     CHAR(3)     NOT NULL,
    reversed_by  TEXT,                  -- FK to the reversal entry
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX ix_ledger_payment ON ledger_entries (payment_id);
