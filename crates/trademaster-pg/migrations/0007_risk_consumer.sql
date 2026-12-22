-- Trademaster 0007: exactly-once risk consumption, indexed transfer edges, dead letters, and
-- market resets that cover every currency and bucket.
--
-- Stop risk workers older than this schema first: they would restart from the beginning of
-- the outbox. Reading the recent outbox takes most of the time; it blocks no writer. Only
-- the last statements lock existing tables.

-- Keeps an old worker from moving its cursor while it is being converted.
LOCK TABLE {{S}}.risk_consumer_state IN ACCESS EXCLUSIVE MODE;

-- ---------------------------------------------------------------------------------------
-- Consumer positions move to outbox_consumers
-- ---------------------------------------------------------------------------------------

-- Events a migrated consumer had already processed although they come after its new position.
CREATE TABLE {{S}}.risk_consumer_skips (
    consumer_id TEXT NOT NULL,
    outbox_id   UUID NOT NULL,
    PRIMARY KEY (consumer_id, outbox_id)
);

-- The old cursor ordered events by time, the new one by transaction. The new position is the
-- last event before which the consumer had seen everything; what it had seen beyond that is
-- skipped by id. Events of transactions still open are invisible here, so the position also
-- stays behind the oldest of them. One statement, because all parts must see one snapshot.
WITH old AS (
    SELECT consumer_id, 'risk:' || consumer_id AS new_id, last_occurred_at, last_outbox_id
    FROM {{S}}.risk_consumer_state
    WHERE last_occurred_at IS NOT NULL AND last_outbox_id IS NOT NULL
),
placed AS (
    SELECT old.*, pos.tx_xid, pos.outbox_id
    FROM old
    LEFT JOIN LATERAL (
        SELECT o.tx_xid, o.outbox_id FROM {{S}}.outbox_events o
        WHERE (o.occurred_at, o.outbox_id) > (old.last_occurred_at, old.last_outbox_id)
        ORDER BY o.tx_xid, o.outbox_id
        LIMIT 1
    ) unseen ON TRUE
    LEFT JOIN LATERAL (
        SELECT o.tx_xid, o.outbox_id FROM {{S}}.outbox_events o
        WHERE o.tx_xid < pg_snapshot_xmin(pg_current_snapshot())
          AND (unseen.tx_xid IS NULL
               OR (o.tx_xid, o.outbox_id) < (unseen.tx_xid, unseen.outbox_id))
        ORDER BY o.tx_xid DESC, o.outbox_id DESC
        LIMIT 1
    ) pos ON TRUE
),
registered AS (
    INSERT INTO {{S}}.outbox_consumers
        (consumer_id, last_tx_xid, last_outbox_id, registered_at, updated_at)
    SELECT 'risk:' || s.consumer_id, p.tx_xid, p.outbox_id, clock_timestamp(), clock_timestamp()
    FROM {{S}}.risk_consumer_state s
    LEFT JOIN placed p USING (consumer_id)
    ON CONFLICT (consumer_id) DO NOTHING
    RETURNING 1
)
INSERT INTO {{S}}.risk_consumer_skips (consumer_id, outbox_id)
SELECT p.new_id, o.outbox_id
FROM placed p
JOIN {{S}}.outbox_events o
  ON (o.occurred_at, o.outbox_id) <= (p.last_occurred_at, p.last_outbox_id)
 AND (p.tx_xid IS NULL OR (o.tx_xid, o.outbox_id) > (p.tx_xid, p.outbox_id));

-- How far each consumer had judged events. Its position and the skips above say so exactly, but
-- are lost when the outbox is adopted by another server and delivered from the beginning. That
-- shows in the time the origin was recorded.
CREATE TABLE {{S}}.risk_consumer_watermarks (
    consumer_id        TEXT PRIMARY KEY,
    judged_until       TIMESTAMPTZ NOT NULL,
    judged_until_id    UUID NOT NULL,
    origin_recorded_at TIMESTAMPTZ NOT NULL
);
INSERT INTO {{S}}.risk_consumer_watermarks
SELECT 'risk:' || s.consumer_id, s.last_occurred_at, s.last_outbox_id, o.recorded_at
FROM {{S}}.risk_consumer_state s CROSS JOIN {{S}}.outbox_origin o
WHERE s.last_occurred_at IS NOT NULL AND s.last_outbox_id IS NOT NULL;

-- These rows held back outbox pruning; the table stays for the pruning rule that reads it.
DELETE FROM {{S}}.risk_consumer_state;

-- Holds the whole event, because the outbox row may be pruned before a retry.
CREATE TABLE {{S}}.risk_dead_letters (
    dead_letter_id  UUID PRIMARY KEY,
    consumer_id     TEXT NOT NULL,
    outbox_id       UUID NOT NULL,
    schema_version  INT NOT NULL,
    occurred_at     TIMESTAMPTZ NOT NULL,
    realm_id        TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    aggregate_type  TEXT NOT NULL,
    aggregate_id    TEXT NOT NULL,
    payload         JSONB NOT NULL,
    error           TEXT NOT NULL,
    recorded_at     TIMESTAMPTZ NOT NULL,
    retries         INT NOT NULL DEFAULT 0,
    last_retried_at TIMESTAMPTZ NULL,
    resolved_at     TIMESTAMPTZ NULL,
    UNIQUE (consumer_id, outbox_id)
);
CREATE INDEX idx_risk_dead_letters_recorded ON {{S}}.risk_dead_letters (recorded_at);
CREATE INDEX idx_risk_dead_letters_resolved
    ON {{S}}.risk_dead_letters (resolved_at) WHERE resolved_at IS NOT NULL;

-- Events whose evaluation hit statement_timeout, until they are dealt with.
CREATE TABLE {{S}}.risk_event_timeouts (
    consumer_id TEXT NOT NULL,
    outbox_id   UUID NOT NULL,
    timeouts    INT NOT NULL,
    last_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (consumer_id, outbox_id)
);

-- ---------------------------------------------------------------------------------------
-- Transfer edges
-- ---------------------------------------------------------------------------------------

-- Net movement of one currency between two players in one event. edge_seq is the order of
-- delivery, so an event is judged by what was known before it even when it is replayed.
-- Movements that were rolled back are deleted and, being listed in rolled_back_txs, never
-- added again.
CREATE TABLE {{S}}.risk_transfer_edges (
    source_outbox_id UUID NOT NULL,
    currency_id      TEXT NOT NULL,
    edge_seq         BIGINT GENERATED ALWAYS AS IDENTITY,
    realm_id         TEXT NOT NULL,
    from_subject     UUID NOT NULL,
    to_subject       UUID NOT NULL,
    amount           BIGINT NOT NULL CHECK (amount > 0),
    occurred_at      TIMESTAMPTZ NOT NULL,
    tx_id            UUID NOT NULL,
    -- The payer got nothing of matching weight in return.
    one_sided        BOOLEAN NOT NULL,
    -- Paid for an auction purchase.
    auction          BOOLEAN NOT NULL,
    PRIMARY KEY (source_outbox_id, currency_id)
);

-- Backfills from the outbox because edges are identified by outbox row, for as long as the
-- rules look back. How much a return payment weighs depends on the engine's configuration, so
-- here only trades without any return count as one-sided. Rows that do not look like a
-- transfer are left out; the consumer reports them if it has not read them yet.
WITH recent AS MATERIALIZED (
    SELECT o.outbox_id, o.realm_id, o.event_type, o.occurred_at,
           o.payload -> 'state_after' AS s,
           o.payload ->> 'tx_id' AS tx_id
    FROM {{S}}.outbox_events o
    WHERE o.occurred_at > (SELECT LEAST(now(), max(occurred_at)) FROM {{S}}.outbox_events)
                          - INTERVAL '2 days'
      AND o.event_type IN ('AuctionBuyout', 'AuctionExpired', 'CurrencyTransferred', 'TradeCommitted')
),
moved AS (
    SELECT outbox_id, realm_id, occurred_at, tx_id,
           s ->> 'currency_id' AS currency_id,
           s ->> 'buyer_subject_id' AS from_subject, s ->> 'seller_subject_id' AS to_subject,
           s ->> 'sale_price' AS amount, FALSE AS one_sided, TRUE AS auction
    FROM recent
    WHERE event_type IN ('AuctionBuyout', 'AuctionExpired') AND s ? 'sale_price'
    UNION ALL
    SELECT r.outbox_id, r.realm_id, r.occurred_at, r.tx_id, r.s ->> 'currency_id',
           min(k.subject) FILTER (WHERE k.delta < 0), min(k.subject) FILTER (WHERE k.delta > 0),
           r.s ->> 'amount', TRUE, FALSE
    FROM recent r
    CROSS JOIN LATERAL (
        SELECT (p ->> 'delta')::NUMERIC AS delta,
               substring(p ->> 'account_key' FROM
                   '^player:.*?:([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}):') AS subject
        FROM jsonb_array_elements(
            CASE WHEN jsonb_typeof(r.s -> 'postings') = 'array' THEN r.s -> 'postings' ELSE '[]' END) p
        WHERE jsonb_typeof(p -> 'delta') = 'number'
    ) k
    WHERE r.event_type = 'CurrencyTransferred'
    GROUP BY r.outbox_id, r.realm_id, r.occurred_at, r.tx_id, r.s
    UNION ALL
    SELECT r.outbox_id, r.realm_id, r.occurred_at, r.tx_id, c.currency_id,
           CASE WHEN c.net > 0 THEN r.s ->> 'initiator_subject_id' ELSE r.s ->> 'counterparty_subject_id' END,
           CASE WHEN c.net > 0 THEN r.s ->> 'counterparty_subject_id' ELSE r.s ->> 'initiator_subject_id' END,
           abs(c.net)::TEXT,
           NOT EXISTS (SELECT 1 FROM jsonb_each(CASE
                   WHEN jsonb_typeof(r.s -> (c.side || '_currency')) = 'object'
                   THEN r.s -> (c.side || '_currency') ELSE '{}' END) back
                WHERE back.value <> '0')
           AND COALESCE(r.s -> (c.side || '_items'), '[]') = '[]',
           FALSE
    FROM recent r
    CROSS JOIN LATERAL (
        SELECT g.currency_id, sum(g.amount) AS net,
               CASE WHEN sum(g.amount) > 0 THEN 'counterparty' ELSE 'initiator' END AS side
        FROM (
            SELECT key AS currency_id, value::TEXT::NUMERIC AS amount
            FROM jsonb_each(CASE WHEN jsonb_typeof(r.s -> 'initiator_currency') = 'object'
                                 THEN r.s -> 'initiator_currency' ELSE '{}' END)
            WHERE jsonb_typeof(value) = 'number'
            UNION ALL
            SELECT key, -value::TEXT::NUMERIC
            FROM jsonb_each(CASE WHEN jsonb_typeof(r.s -> 'counterparty_currency') = 'object'
                                 THEN r.s -> 'counterparty_currency' ELSE '{}' END)
            WHERE jsonb_typeof(value) = 'number'
        ) g GROUP BY g.currency_id
    ) c
    WHERE r.event_type = 'TradeCommitted'
)
INSERT INTO {{S}}.risk_transfer_edges
    (source_outbox_id, currency_id, realm_id, from_subject, to_subject, amount, occurred_at, tx_id, one_sided,
     auction)
SELECT outbox_id, currency_id, realm_id, from_subject::UUID, to_subject::UUID, amount::BIGINT,
       occurred_at, tx_id::UUID, one_sided, auction
FROM moved m
-- CASE fixes the order: the casts run only on values that passed the pattern.
WHERE CASE WHEN from_subject ~ '^[0-9a-f-]{36}$' AND to_subject ~ '^[0-9a-f-]{36}$'
            AND tx_id ~ '^[0-9a-f-]{36}$'
            AND amount ~ '^[1-9][0-9]{0,17}$' AND currency_id <> ''
           THEN from_subject <> to_subject
                AND NOT EXISTS (SELECT 1 FROM {{S}}.rolled_back_txs r
                                 WHERE r.realm_id = m.realm_id AND r.target_tx_id = m.tx_id::UUID)
           ELSE FALSE END
ORDER BY occurred_at, outbox_id;

CREATE INDEX idx_risk_edges_out
    ON {{S}}.risk_transfer_edges (realm_id, currency_id, from_subject, to_subject, occurred_at)
    INCLUDE (amount, edge_seq, one_sided, auction);
CREATE INDEX idx_risk_edges_given
    ON {{S}}.risk_transfer_edges (realm_id, currency_id, from_subject, occurred_at)
    INCLUDE (to_subject, amount, edge_seq) WHERE one_sided;
CREATE INDEX idx_risk_edges_received
    ON {{S}}.risk_transfer_edges (realm_id, currency_id, to_subject, occurred_at)
    INCLUDE (amount, edge_seq) WHERE one_sided;
CREATE INDEX idx_risk_edges_loop
    ON {{S}}.risk_transfer_edges (realm_id, currency_id, to_subject, amount)
    INCLUDE (from_subject, occurred_at, edge_seq, one_sided, auction);
CREATE INDEX idx_risk_edges_tx ON {{S}}.risk_transfer_edges (realm_id, tx_id);
-- Only for pruning. It cannot return rows in order, so it is never picked for the queries above.
CREATE INDEX idx_risk_edges_age ON {{S}}.risk_transfer_edges USING brin (occurred_at);

-- ---------------------------------------------------------------------------------------
-- Market resets
-- ---------------------------------------------------------------------------------------

CREATE TABLE {{S}}.market_resets (
    realm_id        TEXT NOT NULL,
    template_id     TEXT NOT NULL,
    reset_at        TIMESTAMPTZ NOT NULL,
    discovery_until TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (realm_id, template_id)
);

-- Earlier resets kept their window only on baseline rows and forgot when they happened. The
-- event tells; where it is gone, its sales have left the price window or the reset is
-- counted from now.
INSERT INTO {{S}}.market_resets (realm_id, template_id, reset_at, discovery_until)
SELECT DISTINCT ON (r.realm_id, r.template_id)
       r.realm_id, r.template_id, r.reset_at, r.discovery_until
FROM (
    SELECT o.realm_id, t.template_id, o.occurred_at AS reset_at,
           (o.payload -> 'state_after' ->> 'discovery_until')::TIMESTAMPTZ AS discovery_until
    FROM {{S}}.outbox_events o
    CROSS JOIN LATERAL jsonb_array_elements_text(
        CASE WHEN jsonb_typeof(o.payload -> 'state_after' -> 'template_ids') = 'array'
             THEN o.payload -> 'state_after' -> 'template_ids' ELSE '[]' END) t(template_id)
    WHERE o.event_type = 'MarketBaselineReset'
      AND o.payload -> 'state_after' ->> 'discovery_until' IS NOT NULL
    UNION ALL
    SELECT b.realm_id, b.template_id, now(), max(b.discovery_until)
    FROM {{S}}.market_price_baselines b
    WHERE b.discovery_until > now()
      AND NOT EXISTS (
          SELECT 1 FROM {{S}}.outbox_events o
          WHERE o.event_type = 'MarketBaselineReset' AND o.realm_id = b.realm_id
            AND o.payload -> 'state_after' -> 'template_ids' ? b.template_id)
    GROUP BY b.realm_id, b.template_id
) r
ORDER BY r.realm_id, r.template_id, r.reset_at DESC;

-- ---------------------------------------------------------------------------------------
-- Existing tables
-- ---------------------------------------------------------------------------------------

-- The reset a baseline takes into account. A baseline computed while a reset was being
-- committed is recognised by it and not used.
ALTER TABLE {{S}}.market_price_baselines ADD COLUMN reset_at TIMESTAMPTZ NULL;

-- Related events are collected on one flag, found by merge_key, for 24 hours from the first.
-- Flags raised before this version have neither key nor consumer and are left alone.
ALTER TABLE {{S}}.risk_flags
    ADD COLUMN consumer_id TEXT NULL,
    ADD COLUMN merge_key TEXT NULL,
    ADD COLUMN event_count INT NOT NULL DEFAULT 1,
    ADD COLUMN first_event_at TIMESTAMPTZ NULL,
    ADD COLUMN last_event_at TIMESTAMPTZ NULL;
CREATE INDEX idx_risk_flags_merge
    ON {{S}}.risk_flags (consumer_id, merge_key, first_event_at) WHERE merge_key IS NOT NULL;
CREATE INDEX idx_risk_flags_resolved
    ON {{S}}.risk_flags (resolved_at) WHERE status IN ('dismissed', 'confirmed');

-- What each event contributed. The key makes an event count once per consumer; consumers
-- judge events independently of each other.
CREATE TABLE {{S}}.risk_flag_events (
    source_outbox_id UUID NOT NULL,
    subject_type     TEXT NOT NULL,
    consumer_id      TEXT NOT NULL,
    flag_id          UUID NOT NULL REFERENCES {{S}}.risk_flags (flag_id) ON DELETE CASCADE,
    score            INT NOT NULL,
    rule_ids         TEXT[] NOT NULL,
    evidence_json    JSONB NOT NULL,
    occurred_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_outbox_id, subject_type, consumer_id)
);
CREATE INDEX idx_risk_flag_events_flag ON {{S}}.risk_flag_events (flag_id);

-- Sales are written in time order, for which a block range index is tiny and quick to build.
CREATE INDEX idx_auction_sales_sold_at ON {{S}}.auction_sales_history USING brin (sold_at);

-- Without statistics the first plans would scan these tables.
ANALYZE {{S}}.outbox_consumers;
ANALYZE {{S}}.risk_consumer_skips;
ANALYZE {{S}}.risk_transfer_edges;
ANALYZE {{S}}.market_resets;
ANALYZE {{S}}.market_price_baselines;
ANALYZE {{S}}.risk_flags;
ANALYZE {{S}}.auction_sales_history;
