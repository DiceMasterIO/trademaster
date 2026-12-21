-- Trademaster v0.5 Phase 2 Migration
-- Adds Escrow-Backed Auction House (with CQRS search projection, soft-close,
-- refundable deposits, marketplace tax sinks, delayed payout holds, sales history),
-- IAP Chargeback Grants, Async Anti-RMT Risk Engine tables (baselines & risk_flags),
-- and zero-vacuum weekly partition archival (`detach_expired_partitions`).

-- Escrow-backed auction listings.
CREATE TABLE IF NOT EXISTS {{S}}.auction_listings (
    listing_id                       UUID PRIMARY KEY,
    realm_id                         TEXT NOT NULL,
    seller_account_id                TEXT NOT NULL,
    seller_character_id              TEXT NULL,
    instance_id                      UUID NOT NULL,
    template_id                      TEXT NOT NULL,
    valuation_bucket                 TEXT NOT NULL DEFAULT 'default',
    quantity                         BIGINT NOT NULL CHECK (quantity > 0),
    metadata                         JSONB NOT NULL DEFAULT '{}'::jsonb,
    currency_id                      TEXT NOT NULL,
    starting_bid                     BIGINT NOT NULL CHECK (starting_bid > 0),
    min_increment                    BIGINT NOT NULL CHECK (min_increment > 0),
    buyout_price                     BIGINT NULL CHECK (buyout_price IS NULL OR buyout_price >= starting_bid),
    listing_deposit                  BIGINT NOT NULL DEFAULT 0 CHECK (listing_deposit >= 0),
    tax_bps                          INT NOT NULL DEFAULT 0 CHECK (tax_bps >= 0 AND tax_bps <= 10000),
    extend_on_late_bid_secs          BIGINT NOT NULL DEFAULT 0 CHECK (extend_on_late_bid_secs >= 0),
    highest_bidder_account_id        TEXT NULL,
    highest_bidder_character_id      TEXT NULL,
    highest_bidder_receive_container TEXT NULL,
    highest_bid                      BIGINT NULL CHECK (highest_bid IS NULL OR highest_bid > 0),
    status                           TEXT NOT NULL CHECK (status IN ('active', 'sold', 'cancelled', 'expired')),
    payout_status                    TEXT NOT NULL DEFAULT 'none' CHECK (payout_status IN ('none', 'held', 'settled')),
    payout_hold_until                TIMESTAMPTZ NULL,
    payout_amount                    BIGINT NOT NULL DEFAULT 0 CHECK (payout_amount >= 0),
    version                          BIGINT NOT NULL DEFAULT 1,
    created_at                       TIMESTAMPTZ NOT NULL,
    expires_at                       TIMESTAMPTZ NOT NULL,
    closed_at                        TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_auction_listings_active_expiry
    ON {{S}}.auction_listings (expires_at)
    WHERE status = 'active';

CREATE INDEX IF NOT EXISTS idx_auction_listings_active_seller
    ON {{S}}.auction_listings (realm_id, seller_account_id)
    WHERE status = 'active';

CREATE INDEX IF NOT EXISTS idx_auction_listings_payout_due
    ON {{S}}.auction_listings (payout_hold_until)
    WHERE status = 'sold' AND payout_status = 'held';

CREATE INDEX IF NOT EXISTS idx_item_instances_auction_locks
    ON {{S}}.item_instances (lock_ref)
    WHERE lock_kind = 'auction';

-- Exact source-bucket provenance for auction bids, posting deposits, and delayed payout holds.
CREATE TABLE IF NOT EXISTS {{S}}.auction_escrow_legs (
    listing_id         UUID NOT NULL REFERENCES {{S}}.auction_listings(listing_id),
    escrow_kind        TEXT NOT NULL CHECK (escrow_kind IN ('bid', 'deposit', 'payout')),
    source_account_key TEXT NOT NULL,
    bucket             TEXT NOT NULL,
    expires_at         TIMESTAMPTZ NULL,
    amount             BIGINT NOT NULL CHECK (amount > 0),
    PRIMARY KEY (listing_id, escrow_kind, source_account_key)
);

-- CQRS read-optimized search projection decoupled from hot locked auction writes.
CREATE TABLE IF NOT EXISTS {{S}}.auction_search_projection (
    listing_id       UUID PRIMARY KEY,
    realm_id         TEXT NOT NULL,
    template_id      TEXT NOT NULL,
    valuation_bucket TEXT NOT NULL DEFAULT 'default',
    quantity         BIGINT NOT NULL,
    currency_id      TEXT NOT NULL,
    current_price    BIGINT NOT NULL,
    buyout_price     BIGINT NULL,
    expires_at       TIMESTAMPTZ NOT NULL,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_auction_search_lookup
    ON {{S}}.auction_search_projection (realm_id, template_id, valuation_bucket, currency_id, current_price ASC, expires_at ASC);

CREATE INDEX IF NOT EXISTS idx_auction_search_metadata_gin
    ON {{S}}.auction_search_projection USING GIN (metadata);

-- GDPR-safe auction sales history (opaque subject IDs only) feeding trimmed-median baselines & RMT rules.
CREATE TABLE IF NOT EXISTS {{S}}.auction_sales_history (
    sale_id                 UUID PRIMARY KEY,
    listing_id              UUID NOT NULL,
    realm_id                TEXT NOT NULL,
    seller_subject_id       UUID NOT NULL,
    buyer_subject_id        UUID NOT NULL,
    template_id             TEXT NOT NULL,
    valuation_bucket        TEXT NOT NULL DEFAULT 'default',
    currency_id             TEXT NOT NULL,
    quantity                BIGINT NOT NULL CHECK (quantity > 0),
    total_price             BIGINT NOT NULL CHECK (total_price > 0),
    unit_price              BIGINT NOT NULL CHECK (unit_price > 0),
    listing_created_at      TIMESTAMPTZ NOT NULL,
    sold_at                 TIMESTAMPTZ NOT NULL,
    min_active_market_price BIGINT NULL,
    cheaper_active_count    INT NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_auction_sales_baseline
    ON {{S}}.auction_sales_history (realm_id, template_id, valuation_bucket, currency_id, sold_at DESC);

CREATE INDEX IF NOT EXISTS idx_auction_sales_pair
    ON {{S}}.auction_sales_history (realm_id, buyer_subject_id, seller_subject_id, sold_at DESC);

-- External IAP provider currency grant tracking for idempotent chargeback clawbacks.
CREATE TABLE IF NOT EXISTS {{S}}.iap_currency_grants (
    realm_id       TEXT NOT NULL,
    provider_tx_id TEXT NOT NULL,
    tx_id          UUID NOT NULL,
    subject_id     UUID NOT NULL,
    account_id     TEXT NULL,
    character_id   TEXT NULL,
    currency_id    TEXT NOT NULL,
    bucket         TEXT NOT NULL,
    expires_at     TIMESTAMPTZ NULL,
    amount         BIGINT NOT NULL CHECK (amount > 0),
    granted_at     TIMESTAMPTZ NOT NULL,
    clawed_back_at TIMESTAMPTZ NULL,
    PRIMARY KEY (realm_id, provider_tx_id)
);

CREATE INDEX IF NOT EXISTS idx_iap_grants_subject
    ON {{S}}.iap_currency_grants (realm_id, subject_id);

-- Async Risk & Anti-RMT rolling trimmed-median price baselines.
CREATE TABLE IF NOT EXISTS {{S}}.market_price_baselines (
    realm_id            TEXT NOT NULL,
    template_id         TEXT NOT NULL,
    valuation_bucket    TEXT NOT NULL DEFAULT 'default',
    currency_id         TEXT NOT NULL,
    short_median_price  BIGINT NULL,
    short_sample_size   INT NOT NULL DEFAULT 0,
    short_unique_buyers INT NOT NULL DEFAULT 0,
    med_median_price    BIGINT NULL,
    med_sample_size     INT NOT NULL DEFAULT 0,
    med_unique_buyers   INT NOT NULL DEFAULT 0,
    confidence_level    TEXT NOT NULL DEFAULT 'unpriced' CHECK (confidence_level IN ('high', 'medium', 'low', 'unpriced')),
    discovery_until     TIMESTAMPTZ NULL,
    updated_at          TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (realm_id, template_id, valuation_bucket, currency_id)
);

-- Async Risk & Anti-RMT alerts & GM triage table.
CREATE TABLE IF NOT EXISTS {{S}}.risk_flags (
    flag_id           UUID PRIMARY KEY,
    realm_id          TEXT NOT NULL,
    subject_type      TEXT NOT NULL,
    subject_id        TEXT NOT NULL,
    involved_accounts TEXT[] NOT NULL,
    score             INT NOT NULL,
    severity          TEXT NOT NULL CHECK (severity IN ('low', 'medium', 'high', 'critical')),
    rule_ids          TEXT[] NOT NULL,
    evidence_json     JSONB NOT NULL,
    status            TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'investigating', 'dismissed', 'confirmed')),
    action_taken      TEXT NULL,
    created_at        TIMESTAMPTZ NOT NULL,
    resolved_at       TIMESTAMPTZ NULL,
    resolved_by       TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_risk_flags_status_sev
    ON {{S}}.risk_flags (realm_id, status, severity, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_risk_flags_accounts
    ON {{S}}.risk_flags USING GIN (involved_accounts);

-- Idempotent outbox cursor tracking for the async risk consumer.
CREATE TABLE IF NOT EXISTS {{S}}.risk_consumer_state (
    consumer_id       TEXT PRIMARY KEY,
    last_occurred_at  TIMESTAMPTZ NULL,
    last_outbox_id    UUID NULL,
    updated_at        TIMESTAMPTZ NOT NULL
);

-- Zero-vacuum weekly partition archival helper: detaches weekly partitions whose upper bound <= p_cutoff.
CREATE OR REPLACE FUNCTION {{S}}.detach_expired_partitions(
    p_cutoff TIMESTAMPTZ
) RETURNS TEXT[] AS $$
DECLARE
    rec       RECORD;
    detached  TEXT[] := ARRAY[]::TEXT[];
    bound_end TIMESTAMPTZ;
    expr      TEXT;
    m         TEXT[];
BEGIN
    FOR rec IN
        SELECT c.relname AS child_name,
               p.relname AS parent_name,
               pg_get_expr(c.relpartbound, c.oid) AS bound_expr
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = p.relnamespace
        WHERE n.nspname = '{{S}}'
          AND p.relname IN ('ledger_entries', 'economy_event_log', 'event_entity_refs')
        ORDER BY c.relname ASC
    LOOP
        expr := rec.bound_expr;
        m := regexp_match(expr, 'TO \(''([^'']+)''\)');
        IF m IS NOT NULL THEN
            bound_end := m[1]::TIMESTAMPTZ;
            IF bound_end <= p_cutoff THEN
                EXECUTE format(
                    'ALTER TABLE %I.%I DETACH PARTITION %I.%I',
                    '{{S}}', rec.parent_name, '{{S}}', rec.child_name
                );
                detached := array_append(detached, rec.child_name);
            END IF;
        END IF;
    END LOOP;
    RETURN detached;
END;
$$ LANGUAGE plpgsql;
