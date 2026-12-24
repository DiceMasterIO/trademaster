-- Trademaster 0004: rollbacks that happen once, sales excluded from baselines once rolled
-- back, and tx_id lookups that use an index.
--
-- Runs in one transaction. The backfill scans the whole event log first, blocking nobody;
-- the locks that block other sessions are taken at the end and held only for catalog
-- changes. Outbox delivery pauses until it commits. Stop binaries older than this schema
-- first: they would roll back without recording it here.
--
-- The indexes below exist on the partitioned parents only. `PgEconomy::migrate` and
-- `maintain_singleton` then build them partition by partition, each in its own transaction.

-- One row per transaction that was rolled back. The primary key is what makes a rollback
-- happen once: it is claimed before anything is reversed.
CREATE TABLE {{S}}.rolled_back_txs (
    realm_id       TEXT NOT NULL,
    target_tx_id   UUID NOT NULL,
    rollback_tx_id UUID NOT NULL,
    mode           TEXT NOT NULL,
    rolled_back_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (realm_id, target_tx_id)
);
COMMENT ON TABLE {{S}}.rolled_back_txs IS
    'Transactions reversed by RollbackExecuted. Analytics must ignore events whose (realm_id, tx_id) is listed here.';

DO $$
DECLARE
    source     TEXT;
    repeated   BIGINT;
    debited    BIGINT;
BEGIN
    CREATE TEMP TABLE old_rollbacks (
        realm_id       TEXT,
        target_tx_id   UUID,
        rollback_tx_id UUID,
        mode           TEXT,
        occurred_at    TIMESTAMPTZ,
        moved_currency BOOLEAN
    ) ON COMMIT DROP;

    -- Partitions that were detached but not dropped yet still hold rollbacks.
    FOR source IN
        SELECT 'economy_event_log'
        UNION ALL
        SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = '{{S}}' AND c.relkind = 'r' AND NOT c.relispartition
           AND c.relname ~ '^economy_event_log_[0-9]{4}w[0-9]{2}$'
    LOOP
        EXECUTE format(
            'INSERT INTO old_rollbacks '
            'SELECT realm_id, (state_after->>''target_tx_id'')::UUID, tx_id, '
            '       COALESCE(state_after->>''mode'', ''unknown''), occurred_at, '
            '       COALESCE(jsonb_array_length(state_after->''currency_reversals'') > 0, FALSE) '
            'FROM %I.%I WHERE event_type = ''RollbackExecuted'' '
            '  AND state_after->>''target_tx_id'' IS NOT NULL',
            '{{S}}', source);
    END LOOP;

    INSERT INTO {{S}}.rolled_back_txs
    SELECT DISTINCT ON (realm_id, target_tx_id)
           realm_id, target_tx_id, rollback_tx_id, mode, occurred_at
    FROM old_rollbacks
    ORDER BY realm_id, target_tx_id, occurred_at, rollback_tx_id;

    SELECT count(*) INTO repeated FROM (
        SELECT 1 FROM old_rollbacks GROUP BY realm_id, target_tx_id HAVING count(*) > 1) d;
    IF repeated > 0 THEN
        RAISE WARNING 'trademaster: % transactions were rolled back more than once by an older release; compare RollbackExecuted events that share a target_tx_id', repeated;
    END IF;

    SELECT count(*) INTO debited
      FROM {{S}}.iap_currency_grants g
      JOIN {{S}}.rolled_back_txs r ON r.realm_id = g.realm_id AND r.target_tx_id = g.tx_id
     WHERE g.clawed_back_at IS NOT NULL;
    IF debited > 0 THEN
        RAISE WARNING 'trademaster: % provider grants were both rolled back and charged back by an older release, debiting the player twice; join iap_currency_grants with rolled_back_txs on tx_id', debited;
    END IF;

    -- The money of a rolled back grant is gone, so a later chargeback must not take it again.
    UPDATE {{S}}.iap_currency_grants g SET clawed_back_at = o.occurred_at
      FROM (SELECT realm_id, target_tx_id, min(occurred_at) AS occurred_at
              FROM old_rollbacks WHERE moved_currency GROUP BY 1, 2) o
     WHERE o.realm_id = g.realm_id AND o.target_tx_id = g.tx_id AND g.clawed_back_at IS NULL;

    -- Collected before the sales table is locked, because this scans the event log again.
    CREATE TEMP TABLE old_reversed_sales ON COMMIT DROP AS
    SELECT r.realm_id, r.rolled_back_at,
           (e.state_after->'listing'->>'listing_id')::UUID AS listing_id
      FROM {{S}}.rolled_back_txs r
      JOIN {{S}}.economy_event_log e ON e.realm_id = r.realm_id AND e.tx_id = r.target_tx_id
     WHERE e.event_type IN ('AuctionBuyout', 'AuctionExpired');
END;
$$;

-- Marker for price baselines and risk rules; see the column comment.
ALTER TABLE {{S}}.auction_sales_history ADD COLUMN rolled_back_at TIMESTAMPTZ NULL;
COMMENT ON COLUMN {{S}}.auction_sales_history.rolled_back_at IS
    'Set when the sale was rolled back. Only rows WHERE rolled_back_at IS NULL describe the market.';

UPDATE {{S}}.auction_sales_history h SET rolled_back_at = s.rolled_back_at
  FROM old_reversed_sales s
 WHERE h.realm_id = s.realm_id AND h.listing_id = s.listing_id;

-- Blocks writers only until this transaction commits: ON ONLY builds nothing.
CREATE INDEX idx_ledger_entries_tx_id ON ONLY {{S}}.ledger_entries (tx_id);
CREATE INDEX idx_economy_event_log_tx_id ON ONLY {{S}}.economy_event_log (tx_id);
