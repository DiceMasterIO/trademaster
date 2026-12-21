-- Trademaster v0.1 Initial Schema
-- Namespaced under configurable schema `{{S}}` (default: `ledger`).
-- PgBouncer transaction-pooling compatible: no session state, weekly partitions,
-- DB-enforced append-only immutability triggers, GDPR subject pseudonymization,
-- bucket-preserving escrow legs, realm-scoped entity bounds, and UUIDv7 primary keys.

CREATE SCHEMA IF NOT EXISTS {{S}};

CREATE TABLE IF NOT EXISTS {{S}}.schema_migrations (
    version     INT PRIMARY KEY,
    name        TEXT NOT NULL,
    applied_at  TIMESTAMPTZ NOT NULL
);

-- GDPR-compatible pseudonymous identity mapping so immutable ledger & event tables
-- reference only opaque `subject_id` UUIDs and never store plaintext external PII.
CREATE TABLE IF NOT EXISTS {{S}}.subject_identities (
    subject_id          UUID PRIMARY KEY,
    realm_id            TEXT NOT NULL,
    external_account_id TEXT NULL,
    anonymized_at       TIMESTAMPTZ NULL,
    created_at          TIMESTAMPTZ NOT NULL,
    UNIQUE (realm_id, external_account_id)
);

-- Live-patch template rules (grandfathering safety for max stack, binding, retirement, freeze).
CREATE TABLE IF NOT EXISTS {{S}}.template_rules (
    realm_id       TEXT NOT NULL,
    template_id    TEXT NOT NULL,
    max_stack_size BIGINT NOT NULL CHECK (max_stack_size > 0),
    binding_policy TEXT NOT NULL,
    retired        BOOLEAN NOT NULL DEFAULT FALSE,
    frozen         BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (realm_id, template_id)
);

-- Emergency runtime circuit breakers per realm.
CREATE TABLE IF NOT EXISTS {{S}}.circuit_breakers (
    realm_id               TEXT PRIMARY KEY,
    trading_paused_reason  TEXT NULL,
    auctions_paused_reason TEXT NULL,
    updated_at             TIMESTAMPTZ NOT NULL
);

-- Quarantined accounts blocked from outbound transfers and trades.
CREATE TABLE IF NOT EXISTS {{S}}.quarantined_accounts (
    realm_id       TEXT NOT NULL,
    account_id     TEXT NOT NULL,
    reason         TEXT NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (realm_id, account_id)
);

-- Minimal rigid core item instance table.
CREATE TABLE IF NOT EXISTS {{S}}.item_instances (
    instance_id     UUID PRIMARY KEY,
    realm_id        TEXT NOT NULL,
    template_id     TEXT NOT NULL,
    account_id      TEXT NOT NULL,
    character_id    TEXT NULL,
    container_id    TEXT NOT NULL,
    quantity        BIGINT NOT NULL CHECK (quantity > 0),
    binding_policy  TEXT NOT NULL,
    lock_kind       TEXT NULL,
    lock_ref        TEXT NULL,
    lock_expires_at TIMESTAMPTZ NULL,
    version         BIGINT NOT NULL DEFAULT 1,
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_item_instances_owner
    ON {{S}}.item_instances (realm_id, account_id, character_id, container_id);
CREATE INDEX IF NOT EXISTS idx_item_instances_metadata_gin
    ON {{S}}.item_instances USING GIN (metadata);
CREATE INDEX IF NOT EXISTS idx_item_instances_expiring_locks
    ON {{S}}.item_instances (lock_expires_at)
    WHERE lock_kind IS NOT NULL AND lock_expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_item_instances_trade_locks
    ON {{S}}.item_instances (lock_ref)
    WHERE lock_kind = 'trade';

-- Double-entry currency accounts (player buckets keyed by opaque subject_id, trade escrows, striped system sinks/mints).
CREATE TABLE IF NOT EXISTS {{S}}.currency_accounts (
    account_key    TEXT PRIMARY KEY,
    realm_id       TEXT NOT NULL,
    account_id     TEXT NOT NULL, -- opaque subject_id UUID for players, 'system' or 'escrow' for system accounts
    character_id   TEXT NULL,
    currency_id    TEXT NOT NULL,
    bucket         TEXT NOT NULL,
    expires_at     TIMESTAMPTZ NULL,
    balance        BIGINT NOT NULL DEFAULT 0,
    allow_negative BOOLEAN NOT NULL DEFAULT FALSE,
    version        BIGINT NOT NULL DEFAULT 1,
    CONSTRAINT chk_currency_balance_non_negative CHECK (allow_negative OR balance >= 0)
);

CREATE INDEX IF NOT EXISTS idx_currency_accounts_lookup
    ON {{S}}.currency_accounts (realm_id, account_id, character_id, currency_id);

-- DB-enforced append-only immutability trigger function.
CREATE OR REPLACE FUNCTION {{S}}.reject_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'table %.% is append-only; UPDATE and DELETE are forbidden',
        TG_TABLE_SCHEMA, TG_TABLE_NAME
        USING ERRCODE = '55000';
END;
$$ LANGUAGE plpgsql;

-- Weekly range-partitioned immutable double-entry ledger entries.
CREATE TABLE IF NOT EXISTS {{S}}.ledger_entries (
    entry_id    UUID NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    tx_id       UUID NOT NULL,
    realm_id    TEXT NOT NULL,
    currency_id TEXT NOT NULL,
    account_key TEXT NOT NULL,
    delta       BIGINT NOT NULL CHECK (delta <> 0),
    PRIMARY KEY (entry_id, occurred_at)
) PARTITION BY RANGE (occurred_at);

DROP TRIGGER IF EXISTS trg_ledger_entries_immutable ON {{S}}.ledger_entries;
CREATE TRIGGER trg_ledger_entries_immutable
    BEFORE UPDATE OR DELETE ON {{S}}.ledger_entries
    FOR EACH ROW EXECUTE FUNCTION {{S}}.reject_ledger_mutation();

-- Revision-locked P2P trade sessions and offers.
CREATE TABLE IF NOT EXISTS {{S}}.trade_sessions (
    trade_id                       UUID PRIMARY KEY,
    realm_id                       TEXT NOT NULL,
    revision                       BIGINT NOT NULL DEFAULT 1,
    status                         TEXT NOT NULL,
    expires_at                     TIMESTAMPTZ NOT NULL,
    created_at                     TIMESTAMPTZ NOT NULL,
    initiator_account_id           TEXT NOT NULL,
    initiator_character_id         TEXT NULL,
    initiator_receive_container    TEXT NOT NULL DEFAULT 'backpack',
    initiator_confirmed            BOOLEAN NOT NULL DEFAULT FALSE,
    counterparty_account_id        TEXT NOT NULL,
    counterparty_character_id      TEXT NULL,
    counterparty_receive_container TEXT NOT NULL DEFAULT 'backpack',
    counterparty_confirmed         BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_trade_sessions_open_expiry
    ON {{S}}.trade_sessions (expires_at)
    WHERE status = 'open';

CREATE INDEX IF NOT EXISTS idx_trade_sessions_open_participants
    ON {{S}}.trade_sessions (realm_id, initiator_account_id, counterparty_account_id)
    WHERE status = 'open';

CREATE TABLE IF NOT EXISTS {{S}}.trade_item_offers (
    trade_id    UUID NOT NULL REFERENCES {{S}}.trade_sessions(trade_id),
    side        TEXT NOT NULL CHECK (side IN ('initiator', 'counterparty')),
    instance_id UUID NOT NULL,
    PRIMARY KEY (trade_id, instance_id)
);

CREATE TABLE IF NOT EXISTS {{S}}.trade_currency_offers (
    trade_id    UUID NOT NULL REFERENCES {{S}}.trade_sessions(trade_id),
    side        TEXT NOT NULL CHECK (side IN ('initiator', 'counterparty')),
    currency_id TEXT NOT NULL,
    amount      BIGINT NOT NULL CHECK (amount > 0),
    PRIMARY KEY (trade_id, side, currency_id)
);

-- Exact source-bucket provenance for escrowed currency so refunds and settlements
-- preserve original Paid / Free / PromoExpiring buckets and expiry timestamps.
CREATE TABLE IF NOT EXISTS {{S}}.trade_currency_escrow_legs (
    trade_id           UUID NOT NULL REFERENCES {{S}}.trade_sessions(trade_id),
    side               TEXT NOT NULL CHECK (side IN ('initiator', 'counterparty')),
    currency_id        TEXT NOT NULL,
    source_account_key TEXT NOT NULL,
    bucket             TEXT NOT NULL,
    expires_at         TIMESTAMPTZ NULL,
    amount             BIGINT NOT NULL CHECK (amount > 0),
    PRIMARY KEY (trade_id, side, currency_id, source_account_key)
);

-- Zero-race end-to-end idempotency key store with request payload fingerprinting.
CREATE TABLE IF NOT EXISTS {{S}}.idempotency_keys (
    realm_id        TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('in_progress', 'completed')),
    response_json   JSONB NULL,
    created_at      TIMESTAMPTZ NOT NULL,
    expires_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (realm_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires_at
    ON {{S}}.idempotency_keys (expires_at);

-- Transactional outbox for at-least-once event streaming & async risk consumption.
CREATE TABLE IF NOT EXISTS {{S}}.outbox_events (
    outbox_id      UUID PRIMARY KEY,
    schema_version INT NOT NULL,
    occurred_at    TIMESTAMPTZ NOT NULL,
    realm_id       TEXT NOT NULL,
    event_type     TEXT NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id   TEXT NOT NULL,
    payload        JSONB NOT NULL,
    published_at   TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON {{S}}.outbox_events (occurred_at, outbox_id)
    WHERE published_at IS NULL;

-- Weekly range-partitioned immutable forensic lifecycle event log.
CREATE TABLE IF NOT EXISTS {{S}}.economy_event_log (
    event_id           UUID NOT NULL,
    occurred_at        TIMESTAMPTZ NOT NULL,
    realm_id           TEXT NOT NULL,
    tx_id              UUID NOT NULL,
    correlation_id     UUID NOT NULL,
    causation_id       UUID NULL,
    idempotency_key    TEXT NULL,
    actor_account_id   TEXT NULL, -- opaque subject_id UUID for players, operator_id for admins
    actor_character_id TEXT NULL,
    source             TEXT NOT NULL,
    server_node_id     TEXT NULL,
    event_type         TEXT NOT NULL,
    reason_code        TEXT NULL,
    state_before       JSONB NULL,
    state_after        JSONB NULL,
    PRIMARY KEY (event_id, occurred_at)
) PARTITION BY RANGE (occurred_at);

DROP TRIGGER IF EXISTS trg_economy_event_log_immutable ON {{S}}.economy_event_log;
CREATE TRIGGER trg_economy_event_log_immutable
    BEFORE UPDATE OR DELETE ON {{S}}.economy_event_log
    FOR EACH ROW EXECUTE FUNCTION {{S}}.reject_ledger_mutation();

-- Realm-scoped weekly range-partitioned entity reference index for sub-10ms debug lookups.
CREATE TABLE IF NOT EXISTS {{S}}.event_entity_refs (
    realm_id    TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    entity_id   TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    event_id    UUID NOT NULL,
    PRIMARY KEY (realm_id, entity_type, entity_id, occurred_at, event_id)
) PARTITION BY RANGE (occurred_at);

-- Lightweight unpartitioned realm-scoped activity window enabling partition pruning.
CREATE TABLE IF NOT EXISTS {{S}}.entity_activity_bounds (
    realm_id      TEXT NOT NULL,
    entity_type   TEXT NOT NULL,
    entity_id     TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL,
    last_seen_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (realm_id, entity_type, entity_id)
);

-- Short-retention rejected attempts logged outside rolled-back transactions.
CREATE TABLE IF NOT EXISTS {{S}}.rejected_attempts (
    attempt_id       UUID PRIMARY KEY,
    occurred_at      TIMESTAMPTZ NOT NULL,
    realm_id         TEXT NOT NULL,
    correlation_id   UUID NOT NULL,
    idempotency_key  TEXT NULL,
    actor_account_id TEXT NULL, -- opaque subject_id UUID when available
    entity_type      TEXT NULL,
    entity_id        TEXT NULL,
    action           TEXT NOT NULL,
    error_code       TEXT NOT NULL,
    details          JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rejected_attempts_entity
    ON {{S}}.rejected_attempts (realm_id, entity_type, entity_id, occurred_at, attempt_id);
CREATE INDEX IF NOT EXISTS idx_rejected_attempts_actor
    ON {{S}}.rejected_attempts (realm_id, actor_account_id, occurred_at, attempt_id);

-- Periodic balance checkpoints for bounded invariant verification.
CREATE TABLE IF NOT EXISTS {{S}}.balance_checkpoints (
    checkpoint_id    UUID PRIMARY KEY,
    realm_id         TEXT NOT NULL,
    currency_id      TEXT NOT NULL,
    cutoff_at        TIMESTAMPTZ NOT NULL,
    net_account_sum  BIGINT NOT NULL,
    net_ledger_sum   BIGINT NOT NULL,
    accounts_checked INT NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL
);

-- Weekly partition management helper (Monday-to-Monday UTC ranges).
CREATE OR REPLACE FUNCTION {{S}}.ensure_weekly_partitions(
    p_start TIMESTAMPTZ,
    p_end   TIMESTAMPTZ
) RETURNS INT AS $$
DECLARE
    week_start TIMESTAMPTZ;
    week_end   TIMESTAMPTZ;
    suffix     TEXT;
    created    INT := 0;
    tbl        TEXT;
    part_name  TEXT;
BEGIN
    week_start := date_trunc('week', p_start AT TIME ZONE 'UTC') AT TIME ZONE 'UTC';
    WHILE week_start <= p_end LOOP
        week_end := week_start + INTERVAL '7 days';
        suffix := to_char(week_start AT TIME ZONE 'UTC', 'IYYY"w"IW');
        FOREACH tbl IN ARRAY ARRAY['ledger_entries', 'economy_event_log', 'event_entity_refs'] LOOP
            part_name := tbl || '_' || suffix;
            IF to_regclass(format('%I.%I', '{{S}}', part_name)) IS NULL THEN
                EXECUTE format(
                    'CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %I.%I FOR VALUES FROM (%L) TO (%L)',
                    '{{S}}', part_name, '{{S}}', tbl, week_start, week_end
                );
                created := created + 1;
            END IF;
        END LOOP;
        week_start := week_end;
    END LOOP;
    RETURN created;
END;
$$ LANGUAGE plpgsql;
