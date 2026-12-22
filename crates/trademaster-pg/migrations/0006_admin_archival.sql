-- Trademaster 0006: per-account ledger totals of archived partitions, archive bookkeeping,
-- ledger re-basing, and erased-identity aliases.
--
-- Runs in one transaction. It blocks every operation from the moment it adds a column to
-- idempotency_keys until it commits: that table is locked exclusively and every operation
-- writes to it. Writes to trades, auctions, and rejected attempts also wait while their new
-- indexes are built, and partition creation and detachment wait throughout. Every ledger
-- partition that is already detached but still present is read once under those locks,
-- because its totals are recorded here; do not drop such partitions before upgrading.

LOCK TABLE ONLY {{S}}.ledger_entries, ONLY {{S}}.economy_event_log, ONLY {{S}}.event_entity_refs
    IN SHARE UPDATE EXCLUSIVE MODE;

-- ---------------------------------------------------------------------------------------
-- Erased identities
-- ---------------------------------------------------------------------------------------

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM {{S}}.subject_identities WHERE external_account_id LIKE 'erased:%') THEN
        RAISE EXCEPTION 'trademaster: account ids starting with "erased:" are reserved for erased players; rename those accounts before upgrading'
            USING ERRCODE = '55000';
    END IF;
END;
$$;

-- Subjects erased by earlier releases have no external id at all.
UPDATE {{S}}.subject_identities
   SET external_account_id = 'erased:' || subject_id
 WHERE external_account_id IS NULL AND anonymized_at IS NOT NULL;
UPDATE {{S}}.iap_currency_grants g
   SET account_id = 'erased:' || g.subject_id
  FROM {{S}}.subject_identities s
 WHERE s.subject_id = g.subject_id AND s.anonymized_at IS NOT NULL AND g.account_id IS NULL;

-- Earlier releases left the id of an erased player in these tables, and nothing links such a
-- row to its subject any more. Rows imported by the host look the same, so only report them.
DO $$
DECLARE
    leftover BIGINT;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM {{S}}.subject_identities WHERE anonymized_at IS NOT NULL) THEN
        RETURN;
    END IF;
    SELECT count(*) INTO leftover
      FROM (SELECT realm_id, account_id FROM {{S}}.item_instances
            UNION SELECT realm_id, initiator_account_id FROM {{S}}.trade_sessions
            UNION SELECT realm_id, counterparty_account_id FROM {{S}}.trade_sessions
            UNION SELECT realm_id, seller_account_id FROM {{S}}.auction_listings
            UNION SELECT realm_id, highest_bidder_account_id FROM {{S}}.auction_listings
            UNION SELECT realm_id, account_id FROM {{S}}.quarantined_accounts) live
     WHERE live.account_id IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM {{S}}.subject_identities s
                        WHERE s.realm_id = live.realm_id
                          AND s.external_account_id = live.account_id);
    IF leftover > 0 THEN
        RAISE WARNING 'trademaster: % account ids in live tables have no identity, probably players erased by an earlier release; run anonymize_subject again for every id erased before this upgrade', leftover;
    END IF;
END;
$$;

-- Replaces an account id in the account-valued fields of a cached response or error.
-- Compares whole values, never substrings, and leaves host-owned metadata alone.
CREATE FUNCTION {{S}}.replace_account_fields(p_doc JSONB, p_old TEXT, p_new TEXT) RETURNS JSONB
LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
    result JSONB;
BEGIN
    IF jsonb_typeof(p_doc) = 'object' THEN
        SELECT jsonb_object_agg(f.key, CASE
                   WHEN f.value = to_jsonb(p_old)
                        AND (f.key IN ('account_id', 'seller_account_id', 'highest_bidder_account_id',
                                       'buyer_account_id', 'actor_account_id', 'external_account_id',
                                       'expected_from_account', 'to_account',
                                       'expected_account', 'actual_account')
                             OR (f.key = 'entity_id'
                                 AND p_doc ->> 'entity_type' IN ('account', 'subject')))
                       THEN to_jsonb(p_new)
                   WHEN f.key = 'metadata' THEN f.value
                   WHEN jsonb_typeof(f.value) IN ('object', 'array')
                       THEN {{S}}.replace_account_fields(f.value, p_old, p_new)
                   ELSE f.value
               END)
          INTO result
          FROM jsonb_each(p_doc) f;
    ELSIF jsonb_typeof(p_doc) = 'array' THEN
        SELECT jsonb_agg({{S}}.replace_account_fields(e.value, p_old, p_new) ORDER BY e.ordinality)
          INTO result
          FROM jsonb_array_elements(p_doc) WITH ORDINALITY e;
    END IF;
    RETURN COALESCE(result, p_doc);
END;
$$;

-- An erasure looks up every trade and listing of a player while it holds locks.
CREATE INDEX idx_trade_sessions_initiator
    ON {{S}}.trade_sessions (realm_id, initiator_account_id);
CREATE INDEX idx_trade_sessions_counterparty
    ON {{S}}.trade_sessions (realm_id, counterparty_account_id);
CREATE INDEX idx_auction_listings_seller
    ON {{S}}.auction_listings (realm_id, seller_account_id);
CREATE INDEX idx_auction_listings_bidder
    ON {{S}}.auction_listings (realm_id, highest_bidder_account_id)
    WHERE highest_bidder_account_id IS NOT NULL;

-- Subjects whose account id occurs in a cached response or rejection, so that an erasure finds
-- those rows by index. NULL marks rows older than this migration, which it has to read.
ALTER TABLE {{S}}.idempotency_keys ADD COLUMN mentioned_subjects UUID[] NULL;
ALTER TABLE {{S}}.idempotency_keys ALTER COLUMN mentioned_subjects SET DEFAULT '{}';
ALTER TABLE {{S}}.rejected_attempts ADD COLUMN mentioned_subjects UUID[] NULL;
ALTER TABLE {{S}}.rejected_attempts ALTER COLUMN mentioned_subjects SET DEFAULT '{}';
CREATE INDEX idx_idempotency_keys_mentions ON {{S}}.idempotency_keys
    USING GIN (mentioned_subjects) WITH (fastupdate = off);
CREATE INDEX idx_rejected_attempts_mentions ON {{S}}.rejected_attempts
    USING GIN (mentioned_subjects) WITH (fastupdate = off);
CREATE INDEX idx_idempotency_keys_unindexed ON {{S}}.idempotency_keys (realm_id, idempotency_key)
    WHERE mentioned_subjects IS NULL;
CREATE INDEX idx_rejected_attempts_unindexed ON {{S}}.rejected_attempts (realm_id, attempt_id)
    WHERE mentioned_subjects IS NULL;

-- Every subject named by a string field whose name contains "account" or is "entity_id". That
-- is more than replace_account_fields() replaces, which costs an erasure a second look at a
-- few rows but never lets it miss one.
CREATE FUNCTION {{S}}.mentioned_subjects(p_realm TEXT, p_doc JSONB) RETURNS UUID[]
LANGUAGE sql STABLE AS $$
    SELECT COALESCE(array_agg(s.subject_id), '{}')
      FROM {{S}}.subject_identities s
     WHERE s.realm_id = p_realm
       AND s.external_account_id = ANY (ARRAY(
           SELECT v #>> '{}' FROM jsonb_path_query(p_doc,
               '$.** ? (@.type() == "object").keyvalue()
                    ? (@.key like_regex "account" || @.key == "entity_id").value
                    ? (@.type() == "string")') v))
$$;

CREATE FUNCTION {{S}}.index_response_mentions() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    NEW.mentioned_subjects := {{S}}.mentioned_subjects(NEW.realm_id, NEW.response_json);
    RETURN NEW;
END;
$$;
CREATE TRIGGER trg_index_mentions_insert BEFORE INSERT ON {{S}}.idempotency_keys
    FOR EACH ROW WHEN (NEW.response_json IS NOT NULL)
    EXECUTE FUNCTION {{S}}.index_response_mentions();
-- Only when a key completes: later updates are erasures, which remove what they have done.
CREATE TRIGGER trg_index_mentions_complete BEFORE UPDATE ON {{S}}.idempotency_keys
    FOR EACH ROW WHEN (OLD.response_json IS NULL AND NEW.response_json IS NOT NULL)
    EXECUTE FUNCTION {{S}}.index_response_mentions();

CREATE FUNCTION {{S}}.index_rejection_mentions() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    NEW.mentioned_subjects := {{S}}.mentioned_subjects(NEW.realm_id, NEW.details);
    -- Told to somebody who has no part in a trade: "<initiator> or <counterparty>".
    IF NEW.error_code = 'UnauthorizedOwner' AND NEW.details ->> 'expected_account' LIKE '% or %' THEN
        NEW.mentioned_subjects := NEW.mentioned_subjects || ARRAY(
            SELECT s.subject_id
              FROM {{S}}.trade_sessions t
              JOIN {{S}}.subject_identities s ON s.realm_id = t.realm_id
               AND s.external_account_id IN (t.initiator_account_id, t.counterparty_account_id)
             WHERE t.trade_id = CASE WHEN NEW.details ->> 'entity_id' ~ '^[0-9a-f-]{36}$'
                                   THEN (NEW.details ->> 'entity_id')::UUID END
               AND t.realm_id = NEW.realm_id);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER trg_index_mentions BEFORE INSERT ON {{S}}.rejected_attempts
    FOR EACH ROW EXECUTE FUNCTION {{S}}.index_rejection_mentions();

-- Erasures whose cached responses and rejections are not rewritten yet. This is the only place
-- that still holds the external id, and only until maintenance or the caller has finished.
CREATE TABLE {{S}}.pending_erasures (
    subject_id          UUID PRIMARY KEY,
    realm_id            TEXT NOT NULL,
    external_account_id TEXT NOT NULL,
    started_at          TIMESTAMPTZ NOT NULL
);

-- ---------------------------------------------------------------------------------------
-- Archived ledger totals and archive bookkeeping
-- ---------------------------------------------------------------------------------------

-- What the ledger rows in detached partitions add up to per account. An account's balance
-- always equals this plus its rows in the attached partitions. Totals of zero are not kept.
CREATE TABLE {{S}}.ledger_archived_totals (
    account_key TEXT NOT NULL,
    currency_id TEXT NOT NULL,
    realm_id    TEXT NOT NULL,
    total       NUMERIC NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (account_key, currency_id, realm_id)
);

-- One row per partition ever detached. Such a partition is never created again.
CREATE TABLE {{S}}.archived_partitions (
    partition_name    TEXT PRIMARY KEY,
    parent_table      TEXT NOT NULL,
    row_count         BIGINT NOT NULL,
    detached_at       TIMESTAMPTZ NOT NULL,
    file_path         TEXT NULL,
    manifest_path     TEXT NULL,
    file_sha256       TEXT NULL,
    exported_at       TIMESTAMPTZ NULL,
    dropped_at        TIMESTAMPTZ NULL,
    manifest_final_at TIMESTAMPTZ NULL
);

-- Every correction an operator made to ledger_archived_totals.
CREATE TABLE {{S}}.ledger_rebases (
    rebase_id   UUID NOT NULL,
    account_key TEXT NOT NULL,
    currency_id TEXT NOT NULL,
    realm_id    TEXT NOT NULL,
    adjustment  NUMERIC NOT NULL,
    operator_id TEXT NOT NULL,
    reason      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (rebase_id, account_key, currency_id)
);
CREATE TRIGGER trg_ledger_rebases_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON {{S}}.ledger_rebases
    FOR EACH STATEMENT EXECUTE FUNCTION {{S}}.reject_ledger_mutation();

CREATE FUNCTION {{S}}.reject_archived_mutation() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'table %.% has been detached for archival and can no longer change',
        TG_TABLE_SCHEMA, TG_TABLE_NAME
        USING ERRCODE = '55000';
END;
$$;

-- Adds the rows of one ledger partition to ledger_archived_totals and returns their number.
-- The join resolves keys exactly like resolve_account_key(), but once instead of per row.
CREATE FUNCTION {{S}}.fold_ledger_partition(p_partition TEXT, p_now TIMESTAMPTZ) RETURNS BIGINT
LANGUAGE plpgsql AS $$
DECLARE
    folded BIGINT;
BEGIN
    EXECUTE format($q$
        WITH sums AS MATERIALIZED (
            SELECT COALESCE(a.new_key, l.account_key) AS account_key, l.currency_id, l.realm_id,
                   SUM(l.delta) AS total, COUNT(*) AS entries
              FROM %1$I.%2$I l
              LEFT JOIN %1$I.currency_account_key_aliases a
                ON a.old_key = l.account_key AND l.occurred_at <= a.rekeyed_at
             GROUP BY 1, 2, 3
        ), added AS (
            INSERT INTO %1$I.ledger_archived_totals AS t
                   (account_key, currency_id, realm_id, total, updated_at)
            SELECT account_key, currency_id, realm_id, total, $1 FROM sums
             WHERE total <> 0 ORDER BY 1, 2, 3
            ON CONFLICT (account_key, currency_id, realm_id) DO UPDATE
               SET total = t.total + EXCLUDED.total, updated_at = EXCLUDED.updated_at
        )
        SELECT COALESCE(SUM(entries), 0)::BIGINT FROM sums
    $q$, '{{S}}', p_partition) INTO folded USING p_now;
    DELETE FROM {{S}}.ledger_archived_totals WHERE total = 0;
    RETURN folded;
END;
$$;

-- Detaches one weekly partition, or adopts one that was detached by other means, and folds
-- its ledger totals in the same transaction. Returns its row count, or NULL when it was
-- already recorded.
--
-- The partition is locked against writes before it is read, so a concurrent late write is
-- either counted or fails. The parent is locked only for the detach itself, after the slow
-- part, and the request gives up after a second because everybody queues behind it.
CREATE FUNCTION {{S}}.archive_partition(p_partition TEXT, p_now TIMESTAMPTZ) RETURNS BIGINT
LANGUAGE plpgsql AS $$
DECLARE
    parent   TEXT := (regexp_match(p_partition,
                  '^(ledger_entries|economy_event_log|event_entity_refs)_\d{4}w\d{2}$'))[1];
    attached BOOLEAN;
    recorded BOOLEAN;
    n_rows   BIGINT;
    patience TEXT := current_setting('lock_timeout');
BEGIN
    IF parent IS NULL THEN
        RAISE EXCEPTION '"%" is not a weekly partition', p_partition USING ERRCODE = '22023';
    END IF;
    EXECUTE format('LOCK TABLE %I.%I IN SHARE MODE', '{{S}}', p_partition);
    SELECT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid) INTO STRICT attached
      FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = '{{S}}' AND c.relname = p_partition;
    recorded := EXISTS (SELECT 1 FROM {{S}}.archived_partitions a WHERE a.partition_name = p_partition);
    IF recorded AND attached THEN
        RAISE EXCEPTION 'partition % was archived before and has been attached again; its ledger rows count twice until it is detached by hand',
            p_partition USING ERRCODE = '55000';
    ELSIF recorded THEN
        RETURN NULL;
    END IF;

    IF parent = 'ledger_entries' THEN
        n_rows := {{S}}.fold_ledger_partition(p_partition, p_now);
    ELSE
        EXECUTE format('SELECT COUNT(*) FROM %I.%I', '{{S}}', p_partition) INTO n_rows;
    END IF;
    INSERT INTO {{S}}.archived_partitions (partition_name, parent_table, row_count, detached_at)
    VALUES (p_partition, parent, n_rows, p_now);
    IF attached THEN
        IF patience::INTERVAL = INTERVAL '0' OR patience::INTERVAL > INTERVAL '1 second' THEN
            PERFORM set_config('lock_timeout', '1s', TRUE);
        END IF;
        EXECUTE format('ALTER TABLE %I.%I DETACH PARTITION %I.%I',
                       '{{S}}', parent, '{{S}}', p_partition);
        PERFORM set_config('lock_timeout', patience, TRUE);
    END IF;
    -- Detaching drops the row triggers cloned from the parent.
    EXECUTE format(
        'CREATE TRIGGER trg_reject_archived_mutation BEFORE INSERT OR UPDATE OR DELETE ON %I.%I '
        'FOR EACH STATEMENT EXECUTE FUNCTION %I.reject_archived_mutation()',
        '{{S}}', p_partition, '{{S}}');
    RETURN n_rows;
END;
$$;

-- Kept for scheduled jobs that call it directly.
CREATE OR REPLACE FUNCTION {{S}}.detach_expired_partitions(p_cutoff TIMESTAMPTZ) RETURNS TEXT[]
LANGUAGE plpgsql AS $$
DECLARE
    child    TEXT;
    detached TEXT[] := ARRAY[]::TEXT[];
BEGIN
    FOR child IN SELECT e.partition_name FROM {{S}}.expired_partitions(p_cutoff) e LOOP
        PERFORM {{S}}.archive_partition(child, clock_timestamp());
        detached := array_append(detached, child);
    END LOOP;
    RETURN detached;
END;
$$;

-- Attached weekly partitions that end at or before p_cutoff. Reads only the catalog.
CREATE FUNCTION {{S}}.expired_partitions(p_cutoff TIMESTAMPTZ) RETURNS TABLE (partition_name TEXT)
LANGUAGE sql STABLE AS $$
    SELECT c.relname::TEXT
      FROM pg_inherits i
      JOIN pg_class c ON c.oid = i.inhrelid
      JOIN pg_class p ON p.oid = i.inhparent
      JOIN pg_namespace n ON n.oid = p.relnamespace
     WHERE n.nspname = '{{S}}'
       AND p.relname IN ('ledger_entries', 'economy_event_log', 'event_entity_refs')
       AND (regexp_match(pg_get_expr(c.relpartbound, c.oid), 'TO \(''([^'']+)''\)'))[1]::TIMESTAMPTZ
           <= p_cutoff
     ORDER BY c.relname
$$;

-- As in 0003, but refuses a week that has been archived: a table created in its place would
-- accept writes nobody expects and later be exported as if it were the whole week.
CREATE OR REPLACE FUNCTION {{S}}.create_weekly_partition(p_parent TEXT, p_week TIMESTAMPTZ)
RETURNS BOOLEAN AS $$
DECLARE
    week_utc  TIMESTAMP := date_trunc('week', p_week AT TIME ZONE 'UTC');
    part_name TEXT := p_parent || '_' || to_char(week_utc, 'IYYY"w"IW');
BEGIN
    IF p_parent NOT IN ('ledger_entries', 'economy_event_log', 'event_entity_refs') THEN
        RAISE EXCEPTION 'unknown partitioned table %', p_parent USING ERRCODE = '22023';
    END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended('{{S}}:weekly_partitions', 0));
    -- Not to_regclass(): it may answer from a cache that waiting for the advisory lock did
    -- not refresh, missing the partition another session just committed.
    IF EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = '{{S}}' AND c.relname = part_name)
       OR EXISTS (SELECT 1 FROM {{S}}.archived_partitions a WHERE a.partition_name = part_name) THEN
        RETURN FALSE;
    END IF;
    EXECUTE format('CREATE TABLE %I.%I (LIKE %I.%I INCLUDING ALL)',
                   '{{S}}', part_name, '{{S}}', p_parent);
    IF p_parent <> 'event_entity_refs' THEN
        EXECUTE format(
            'CREATE TRIGGER trg_reject_truncate BEFORE TRUNCATE ON %I.%I '
            'FOR EACH STATEMENT EXECUTE FUNCTION %I.reject_ledger_mutation()',
            '{{S}}', part_name, '{{S}}');
    END IF;
    EXECUTE format('ALTER TABLE %I.%I ATTACH PARTITION %I.%I FOR VALUES FROM (%L) TO (%L)',
                   '{{S}}', p_parent, '{{S}}', part_name,
                   week_utc AT TIME ZONE 'UTC', (week_utc + INTERVAL '7 days') AT TIME ZONE 'UTC');
    RETURN TRUE;
END;
$$ LANGUAGE plpgsql;

-- Partitions detached by an earlier release and not dropped yet.
DO $$
DECLARE
    child TEXT;
BEGIN
    FOR child IN
        SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = '{{S}}' AND c.relkind = 'r'
           AND c.relname ~ '^(ledger_entries|economy_event_log|event_entity_refs)_\d{4}w\d{2}$'
           AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid)
         ORDER BY c.relname
    LOOP
        PERFORM {{S}}.archive_partition(child, clock_timestamp());
    END LOOP;
END;
$$;
