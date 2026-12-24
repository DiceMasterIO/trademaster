-- Trademaster 0003: account key escaping, append-only TRUNCATE protection, weaker-lock
-- partition creation, commit-ordered outbox consumption, retention indexes, engine secrets.
--
-- Runs in one transaction. Writers to the locked tables wait until it commits; readers of
-- everything except outbox_events do not. If a lock is not granted within lock_timeout the
-- whole migration rolls back and can simply be run again. Stop binaries older than this
-- schema first: they would keep writing unescaped account keys.

-- Locks are taken up front, in the order ordinary transactions touch these tables, so a
-- busy table fails fast instead of after the data work.
LOCK TABLE {{S}}.currency_accounts,
           {{S}}.trade_currency_escrow_legs,
           {{S}}.auction_escrow_legs,
           {{S}}.ledger_entries,
           {{S}}.economy_event_log
    IN SHARE ROW EXCLUSIVE MODE;
LOCK TABLE {{S}}.outbox_events IN ACCESS EXCLUSIVE MODE;
LOCK TABLE {{S}}.rejected_attempts IN SHARE MODE;

-- Ids that begin or end with whitespace are refused from now on, so nobody could reach what is
-- held under one. An account can be renamed: stop before anything has changed. The others
-- cannot, and often were out of reach before: only report them.
DO $$
DECLARE
    padded CONSTANT TEXT := '^[\u0009-\u000D\u0020\u0085\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000]'
        '|[\u0009-\u000D\u0020\u0085\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000]$';
    found TEXT;
BEGIN
    SELECT string_agg(entry, '; ') INTO found FROM (
        SELECT format('%s of currency %L of account %L in realm %L',
                      c.balance, c.currency_id, s.external_account_id, c.realm_id) AS entry
          FROM {{S}}.currency_accounts c
          JOIN {{S}}.subject_identities s ON s.subject_id::TEXT = c.account_id
         WHERE c.balance <> 0 AND s.external_account_id ~ padded
        UNION ALL
        SELECT format('item %s of account %L in realm %L', i.instance_id, i.account_id, i.realm_id)
          FROM {{S}}.item_instances i
         WHERE i.account_id ~ padded
        UNION ALL
        SELECT format('open trade %s of accounts %L and %L', t.trade_id, t.initiator_account_id, t.counterparty_account_id)
          FROM {{S}}.trade_sessions t
         WHERE t.status = 'open' AND (t.initiator_account_id ~ padded OR t.counterparty_account_id ~ padded)
        UNION ALL
        SELECT format('open auction %s of account %L, highest bidder %L', a.listing_id, a.seller_account_id, a.highest_bidder_account_id)
          FROM {{S}}.auction_listings a
         WHERE (a.status = 'active' OR a.payout_status = 'held')
           AND (a.seller_account_id ~ padded OR a.highest_bidder_account_id ~ padded)
        LIMIT 20) entries;
    IF found IS NOT NULL THEN
        RAISE EXCEPTION 'trademaster: money or items are held under account ids that begin or end with whitespace, which this release refuses; see "Upgrading from 1.0.0" in the README. Up to 20 of them: %', found
            USING ERRCODE = '55000';
    END IF;

    SELECT string_agg(entry, '; ') INTO found FROM (
        SELECT format('%s of currency %L, character %L, realm %L, key %L',
                      c.balance, c.currency_id, c.character_id, c.realm_id, c.account_key) AS entry
          FROM {{S}}.currency_accounts c
         WHERE c.balance <> 0 AND c.account_id <> 'system'
           AND (c.realm_id ~ padded OR c.currency_id ~ padded OR c.character_id ~ padded)
        UNION ALL
        SELECT format('item %s in realm %L', i.instance_id, i.realm_id)
          FROM {{S}}.item_instances i
         WHERE i.realm_id ~ padded
        UNION ALL
        SELECT format('purchase %L in realm %L', g.provider_tx_id, g.realm_id)
          FROM {{S}}.iap_currency_grants g
         WHERE g.provider_tx_id ~ padded
        LIMIT 20) entries;
    IF found IS NOT NULL THEN
        RAISE WARNING 'trademaster: held under a realm, character, currency, or purchase id that begins or ends with whitespace, and out of reach of this release. Up to 20 of them: %', found;
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------------------
-- Account key escaping
-- ---------------------------------------------------------------------------------------

CREATE FUNCTION {{S}}.account_key_component(p_value TEXT) RETURNS TEXT
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT replace(replace(p_value, '%', '%25'), ':', '%3A')
$$;

-- Old key -> new key. ledger_entries and economy_event_log are immutable and keep the old
-- key. An old key may be byte-identical to a key that is legitimate today, so an alias only
-- applies to rows written up to rekeyed_at. Rows with possibly_shared = TRUE had a key that
-- two different wallets could both have produced; their balance stays with the wallet the
-- row names, and new_key = old_key when that wallet's own key did not change.
CREATE TABLE {{S}}.currency_account_key_aliases (
    old_key         TEXT PRIMARY KEY,
    new_key         TEXT NOT NULL,
    realm_id        TEXT NOT NULL,
    possibly_shared BOOLEAN NOT NULL,
    note            TEXT NULL,
    rekeyed_at      TIMESTAMPTZ NOT NULL
);
CREATE INDEX idx_currency_account_key_aliases_new
    ON {{S}}.currency_account_key_aliases (new_key);

CREATE FUNCTION {{S}}.resolve_account_key(p_key TEXT, p_occurred_at TIMESTAMPTZ) RETURNS TEXT
LANGUAGE sql STABLE PARALLEL SAFE AS $$
    SELECT COALESCE(
        (SELECT a.new_key FROM {{S}}.currency_account_key_aliases a
          WHERE a.old_key = p_key AND p_occurred_at <= a.rekeyed_at),
        p_key)
$$;

INSERT INTO {{S}}.currency_account_key_aliases
    (old_key, new_key, realm_id, possibly_shared, note, rekeyed_at)
WITH candidate AS (
    SELECT c.*,
           split_part(c.account_key, ':', 1) AS kind,
           substring(c.account_key FROM '[^:]*$') AS tail
    FROM {{S}}.currency_accounts c
    WHERE c.realm_id ~ '[%:]' OR c.currency_id ~ '[%:]'
       OR c.character_id ~ '[%:]' OR c.character_id = '_'
),
framed AS (
    SELECT c.*,
           CASE c.kind
               WHEN 'player' THEN 'player:' || c.realm_id || ':' || c.account_id || ':'
                   || COALESCE(c.character_id, '_') || ':' || c.currency_id || ':' || c.bucket || ':'
               ELSE c.kind || ':' || c.realm_id || ':'
           END AS old_head,
           CASE c.kind
               WHEN 'player' THEN c.tail
               WHEN 'escrow' THEN ':' || c.currency_id
               ELSE ':' || c.currency_id || ':' || c.tail
           END AS old_foot
    FROM candidate c
),
recognised AS (
    SELECT f.*,
           substr(f.account_key, length(f.old_head) + 1,
                  length(f.account_key) - length(f.old_head) - length(f.old_foot)) AS middle
    FROM framed f
    WHERE f.kind IN ('player', 'escrow', 'system')
      AND length(f.account_key) >= length(f.old_head) + length(f.old_foot)
      AND left(f.account_key, length(f.old_head)) = f.old_head
      AND right(f.account_key, length(f.old_foot)) = f.old_foot
)
SELECT r.account_key,
       CASE r.kind
           WHEN 'player' THEN 'player:' || {{S}}.account_key_component(r.realm_id)
               || ':' || {{S}}.account_key_component(r.account_id)
               || ':' || CASE WHEN r.character_id IS NULL THEN '_'
                              WHEN r.character_id = '_' THEN '%5F'
                              ELSE {{S}}.account_key_component(r.character_id) END
               || ':' || {{S}}.account_key_component(r.currency_id)
               || ':' || r.bucket || ':' || r.tail
           WHEN 'escrow' THEN 'escrow:' || {{S}}.account_key_component(r.realm_id)
               || ':' || r.middle || ':' || {{S}}.account_key_component(r.currency_id)
           ELSE 'system:' || {{S}}.account_key_component(r.realm_id)
               || ':' || r.middle || ':' || {{S}}.account_key_component(r.currency_id)
               || ':' || r.tail
       END,
       r.realm_id,
       shared.flag,
       CASE WHEN shared.flag
            THEN 'old key was ambiguous; balance kept on this wallet, review ledger history'
       END,
       clock_timestamp()
FROM recognised r
CROSS JOIN LATERAL (
    -- The owner is a UUID, so only the character/currency boundary was ever ambiguous.
    SELECT r.kind = 'player'
           AND (COALESCE(r.character_id, '') = '_' OR position(':' IN COALESCE(r.character_id, '')) > 0
                OR position(':' IN r.currency_id) > 0) AS flag
) shared;

-- A character literally named "_" shared its wallet with the account-wide one. Where the
-- account-wide row came first its key is unchanged, so record it only if such a character
-- is known to exist.
INSERT INTO {{S}}.currency_account_key_aliases
    (old_key, new_key, realm_id, possibly_shared, note, rekeyed_at)
SELECT c.account_key, c.account_key, c.realm_id, TRUE,
       'account-wide wallet may hold funds of the character named "_"; balance kept here',
       clock_timestamp()
FROM {{S}}.currency_accounts c
JOIN {{S}}.subject_identities s
  ON s.realm_id = c.realm_id AND s.subject_id::TEXT = c.account_id
JOIN (
    SELECT realm_id, account_id FROM {{S}}.item_instances WHERE character_id = '_'
    UNION
    SELECT realm_id, initiator_account_id FROM {{S}}.trade_sessions WHERE initiator_character_id = '_'
    UNION
    SELECT realm_id, counterparty_account_id FROM {{S}}.trade_sessions WHERE counterparty_character_id = '_'
    UNION
    SELECT realm_id, seller_account_id FROM {{S}}.auction_listings WHERE seller_character_id = '_'
    UNION
    SELECT realm_id, highest_bidder_account_id FROM {{S}}.auction_listings WHERE highest_bidder_character_id = '_'
    UNION
    SELECT realm_id, account_id FROM {{S}}.iap_currency_grants WHERE character_id = '_'
) u ON u.realm_id = s.realm_id AND u.account_id = s.external_account_id
WHERE c.character_id IS NULL
  AND c.account_key LIKE 'player:%'
ON CONFLICT (old_key) DO NOTHING;

-- Two passes through an impossible key: one row's new key can equal another row's old key.
UPDATE {{S}}.currency_accounts c SET account_key = 'rekeying:' || a.old_key
FROM {{S}}.currency_account_key_aliases a
WHERE c.account_key = a.old_key AND a.new_key <> a.old_key;
UPDATE {{S}}.currency_accounts c SET account_key = a.new_key
FROM {{S}}.currency_account_key_aliases a
WHERE c.account_key = 'rekeying:' || a.old_key;

UPDATE {{S}}.trade_currency_escrow_legs l SET source_account_key = 'rekeying:' || a.old_key
FROM {{S}}.currency_account_key_aliases a
WHERE l.source_account_key = a.old_key AND a.new_key <> a.old_key;
UPDATE {{S}}.trade_currency_escrow_legs l SET source_account_key = a.new_key
FROM {{S}}.currency_account_key_aliases a
WHERE l.source_account_key = 'rekeying:' || a.old_key;

UPDATE {{S}}.auction_escrow_legs l SET source_account_key = 'rekeying:' || a.old_key
FROM {{S}}.currency_account_key_aliases a
WHERE l.source_account_key = a.old_key AND a.new_key <> a.old_key;
UPDATE {{S}}.auction_escrow_legs l SET source_account_key = a.new_key
FROM {{S}}.currency_account_key_aliases a
WHERE l.source_account_key = 'rekeying:' || a.old_key;

DO $$
DECLARE
    rekeyed      BIGINT;
    shared       BIGINT;
    unrecognised BIGINT;
BEGIN
    SELECT count(*) FILTER (WHERE new_key <> old_key), count(*) FILTER (WHERE possibly_shared)
      INTO rekeyed, shared
      FROM {{S}}.currency_account_key_aliases;
    SELECT count(*) INTO unrecognised
      FROM {{S}}.currency_accounts c
     WHERE (c.realm_id ~ '[%:]' OR c.currency_id ~ '[%:]'
            OR c.character_id ~ '[%:]' OR c.character_id = '_')
       AND NOT EXISTS (SELECT 1 FROM {{S}}.currency_account_key_aliases a
                        WHERE a.new_key = c.account_key);
    IF rekeyed > 0 THEN
        RAISE NOTICE 'trademaster: % currency account keys were re-escaped', rekeyed;
    END IF;
    IF shared > 0 THEN
        RAISE WARNING 'trademaster: % wallets had ambiguous keys and may mix two owners'' funds; see {{S}}.currency_account_key_aliases WHERE possibly_shared', shared;
    END IF;
    IF unrecognised > 0 THEN
        RAISE EXCEPTION 'trademaster: % currency accounts have keys that do not match their columns; refusing to guess', unrecognised;
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------------------
-- Append-only TRUNCATE protection and partition creation
-- ---------------------------------------------------------------------------------------

CREATE OR REPLACE FUNCTION {{S}}.reject_ledger_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'table %.% is append-only; UPDATE, DELETE and TRUNCATE are forbidden',
        TG_TABLE_SCHEMA, TG_TABLE_NAME
        USING ERRCODE = '55000';
END;
$$ LANGUAGE plpgsql;

-- Statement-level triggers are not inherited, so every partition carries its own.
DO $$
DECLARE
    target REGCLASS;
BEGIN
    FOR target IN
        SELECT p.oid::REGCLASS FROM pg_class p
         WHERE p.oid IN ('{{S}}.ledger_entries'::REGCLASS, '{{S}}.economy_event_log'::REGCLASS)
        UNION ALL
        SELECT i.inhrelid::REGCLASS FROM pg_inherits i
         WHERE i.inhparent IN ('{{S}}.ledger_entries'::REGCLASS, '{{S}}.economy_event_log'::REGCLASS)
    LOOP
        EXECUTE format(
            'CREATE TRIGGER trg_reject_truncate BEFORE TRUNCATE ON %s '
            'FOR EACH STATEMENT EXECUTE FUNCTION %I.reject_ledger_mutation()',
            target, '{{S}}');
    END LOOP;
END;
$$;

-- Lists weekly partitions (Monday to Monday, UTC) that do not exist yet. Reads only the
-- catalog, so it takes no lock on any table.
CREATE FUNCTION {{S}}.missing_weekly_partitions(p_start TIMESTAMPTZ, p_end TIMESTAMPTZ)
RETURNS TABLE (parent_table TEXT, week_start TIMESTAMPTZ, partition_name TEXT)
LANGUAGE sql STABLE AS $$
    SELECT t.name, w.week AT TIME ZONE 'UTC', t.name || '_' || to_char(w.week, 'IYYY"w"IW')
    FROM generate_series(
             date_trunc('week', p_start AT TIME ZONE 'UTC'),
             p_end AT TIME ZONE 'UTC',
             INTERVAL '7 days') AS w(week)
    CROSS JOIN unnest(ARRAY['ledger_entries', 'economy_event_log', 'event_entity_refs']) AS t(name)
    WHERE NOT EXISTS (
        SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE n.nspname = '{{S}}'
           AND c.relname = t.name || '_' || to_char(w.week, 'IYYY"w"IW'))
    ORDER BY w.week, t.name
$$;

-- Creates one weekly partition; returns FALSE when it already exists.
--
-- CREATE TABLE ... PARTITION OF locks the parent ACCESS EXCLUSIVE, which queues behind any
-- long read and then blocks every writer. ATTACH only needs SHARE UPDATE EXCLUSIVE. It also
-- clones row triggers, and scans nothing because the new table is empty.
CREATE FUNCTION {{S}}.create_weekly_partition(p_parent TEXT, p_week TIMESTAMPTZ)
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
                WHERE n.nspname = '{{S}}' AND c.relname = part_name) THEN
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

CREATE OR REPLACE FUNCTION {{S}}.ensure_weekly_partitions(p_start TIMESTAMPTZ, p_end TIMESTAMPTZ)
RETURNS INT AS $$
DECLARE
    rec     RECORD;
    created INT := 0;
BEGIN
    FOR rec IN SELECT * FROM {{S}}.missing_weekly_partitions(p_start, p_end) LOOP
        IF {{S}}.create_weekly_partition(rec.parent_table, rec.week_start) THEN
            created := created + 1;
        END IF;
    END LOOP;
    RETURN created;
END;
$$ LANGUAGE plpgsql;

-- ---------------------------------------------------------------------------------------
-- Commit-ordered outbox consumption
-- ---------------------------------------------------------------------------------------

-- The default is STABLE, so existing rows all get this migration's transaction id without a
-- table rewrite and are ordered by outbox_id (UUIDv7).
ALTER TABLE {{S}}.outbox_events
    ADD COLUMN tx_xid XID8 NOT NULL DEFAULT pg_current_xact_id();
CREATE INDEX idx_outbox_commit_order ON {{S}}.outbox_events (tx_xid, outbox_id);
CREATE INDEX idx_outbox_occurred_at ON {{S}}.outbox_events (occurred_at);

CREATE TABLE {{S}}.outbox_consumers (
    consumer_id    TEXT PRIMARY KEY,
    last_tx_xid    XID8 NULL,
    last_outbox_id UUID NULL,
    registered_at  TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL,
    CHECK ((last_tx_xid IS NULL) = (last_outbox_id IS NULL))
);

-- Transaction ids only mean something on the server that issued them. This row says which
-- server that was, so that a dump restored elsewhere is noticed even when the new server's
-- counter has already passed the old ids.
--
-- pg_control_system() is open to every role by default but some installations revoke it.
-- The other two facts are always readable and change in a logical restore: the table's OID,
-- and the id of the transaction that wrote its row type (reused only by a server with the
-- same history). A false alarm, for example after ALTER TABLE ... OWNER TO, only redelivers.
CREATE FUNCTION {{S}}.outbox_server(
    OUT system_identifier TEXT, OUT table_oid BIGINT, OUT table_created_by TEXT
) LANGUAGE plpgsql STABLE AS $$
BEGIN
    SELECT c.oid::BIGINT, t.xmin::TEXT INTO table_oid, table_created_by
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
      JOIN pg_type t ON t.oid = c.reltype
     WHERE n.nspname = '{{S}}' AND c.relname = 'outbox_consumers';
    BEGIN
        SELECT s.system_identifier::TEXT INTO system_identifier FROM pg_control_system() s;
    EXCEPTION WHEN insufficient_privilege OR undefined_function THEN
        system_identifier := NULL;
    END;
END;
$$;

CREATE TABLE {{S}}.outbox_origin (
    singleton         BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    system_identifier TEXT NULL,
    table_oid         BIGINT NOT NULL,
    table_created_by  TEXT NOT NULL,
    recorded_at       TIMESTAMPTZ NOT NULL
);
INSERT INTO {{S}}.outbox_origin (system_identifier, table_oid, table_created_by, recorded_at)
SELECT system_identifier, table_oid, table_created_by, clock_timestamp() FROM {{S}}.outbox_server();

CREATE FUNCTION {{S}}.outbox_moved() RETURNS BOOLEAN LANGUAGE sql STABLE AS $$
    SELECT NOT EXISTS (
        SELECT 1 FROM {{S}}.outbox_origin o CROSS JOIN {{S}}.outbox_server() s
         WHERE o.table_oid = s.table_oid
           AND CASE WHEN o.system_identifier IS NULL OR s.system_identifier IS NULL
                    THEN o.table_created_by = s.table_created_by
                    ELSE o.system_identifier = s.system_identifier END)
$$;

-- ---------------------------------------------------------------------------------------
-- Retention
-- ---------------------------------------------------------------------------------------

CREATE INDEX idx_rejected_attempts_occurred_at ON {{S}}.rejected_attempts (occurred_at);
-- Lets retention pass over the escrow accounts of recent trades and auctions, which are nearly
-- all of them. balance is deliberately not in the predicate: that would disable HOT updates for
-- wallets. Accounts from before this version count as created now.
ALTER TABLE {{S}}.currency_accounts
    ADD COLUMN created_at TIMESTAMPTZ NOT NULL DEFAULT now();
CREATE INDEX idx_currency_accounts_escrow
    ON {{S}}.currency_accounts (created_at) WHERE account_id = 'escrow';

-- ---------------------------------------------------------------------------------------
-- Engine secrets
-- ---------------------------------------------------------------------------------------

CREATE TABLE {{S}}.engine_secrets (
    name       TEXT PRIMARY KEY,
    secret     BYTEA NOT NULL CHECK (octet_length(secret) >= 32),
    created_at TIMESTAMPTZ NOT NULL
);
-- gen_random_uuid() draws from the server's strong random source and needs no extension;
-- three of them carry 366 random bits.
INSERT INTO {{S}}.engine_secrets (name, secret, created_at)
VALUES ('prepared_token_hmac',
        sha256(uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid())),
        clock_timestamp());

-- ---------------------------------------------------------------------------------------
-- Refusing older releases
-- ---------------------------------------------------------------------------------------

-- Release 1.0.0 does not check the schema version. Left running, it would write account keys
-- nobody looks up any more, and on every start it installs its own versions of functions
-- redefined since. Later releases announce themselves in every transaction. Release 1.0.0
-- claims an idempotency key or logs an event with everything it writes, and records its
-- migrations in the same transaction in which it replaces the functions.
CREATE FUNCTION {{S}}.require_current_release() RETURNS TRIGGER
LANGUAGE plpgsql AS $$
BEGIN
    IF COALESCE(NULLIF(current_setting('trademaster.generation', TRUE), ''), '0')::INT < 2 THEN
        RAISE EXCEPTION 'trademaster: schema "%" was upgraded and this process runs an older release; stop it and deploy the current release', TG_TABLE_SCHEMA
            USING ERRCODE = '55000';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER trg_require_current_release BEFORE INSERT ON {{S}}.schema_migrations
    FOR EACH STATEMENT EXECUTE FUNCTION {{S}}.require_current_release();
CREATE TRIGGER trg_require_current_release BEFORE INSERT ON {{S}}.idempotency_keys
    FOR EACH STATEMENT EXECUTE FUNCTION {{S}}.require_current_release();
CREATE TRIGGER trg_require_current_release BEFORE INSERT ON {{S}}.economy_event_log
    FOR EACH STATEMENT EXECUTE FUNCTION {{S}}.require_current_release();
