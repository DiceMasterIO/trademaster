-- Trademaster 0005: trade engagement, auction pause start, search paging, ordered auction
-- escrow legs, single-use prepared tokens, and backoff for rows the sweepers cannot complete.
--
-- Runs in one transaction. Stop binaries older than this schema first: they do not record who
-- engaged in a trade or when a pause began.

-- Slow part first, before any strong lock is held. An empty custom tag could be stored but not
-- read back, which made the item unusable; with a tag its owner can unlock it again.
UPDATE {{S}}.item_instances SET lock_kind = 'custom:unnamed'
 WHERE lock_kind ~ '^custom:\s*$';

-- ---------------------------------------------------------------------------------------
-- Trades
-- ---------------------------------------------------------------------------------------

-- Existing trades count toward the counterparty's cap as they always did; from now on an
-- invitation counts only once the counterparty takes part. The two defaults make this a
-- catalog-only change.
ALTER TABLE {{S}}.trade_sessions
    ADD COLUMN counterparty_engaged BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE {{S}}.trade_sessions
    ALTER COLUMN counterparty_engaged SET DEFAULT FALSE;

CREATE INDEX idx_trade_sessions_open_counterparty
    ON {{S}}.trade_sessions (realm_id, counterparty_account_id)
    WHERE status = 'open';

-- ---------------------------------------------------------------------------------------
-- Auctions
-- ---------------------------------------------------------------------------------------

-- When a realm is paused during the upgrade its last breaker change is the best known start.
-- It can only be later than the real one, so resuming never extends listings by too much.
ALTER TABLE {{S}}.circuit_breakers ADD COLUMN auctions_paused_at TIMESTAMPTZ NULL;
UPDATE {{S}}.circuit_breakers SET auctions_paused_at = updated_at
 WHERE auctions_paused_reason IS NOT NULL;
ALTER TABLE {{S}}.circuit_breakers ADD CONSTRAINT chk_auctions_paused_at
    CHECK ((auctions_paused_reason IS NULL) = (auctions_paused_at IS NULL));

-- Order in which the bucket priority spent the legs. Tax is taken from the last ones.
ALTER TABLE {{S}}.auction_escrow_legs ADD COLUMN position INT NOT NULL DEFAULT 0;

-- Set when auctions were paused between the deadline of a listing and its settlement: the deadline
-- moved by those pauses, from which the remaining life of expiring money is counted.
ALTER TABLE {{S}}.auction_listings ADD COLUMN escrow_due_at TIMESTAMPTZ NULL;

-- Where money of a promotional bucket went when it was not spent: into a bucket with a later
-- expiry because its clock stood still, or into the one it was taken instead of. Taking a grant
-- back looks there too.
CREATE TABLE {{S}}.currency_bucket_origins (
    account_key TEXT NOT NULL,
    origin_key  TEXT NOT NULL,
    PRIMARY KEY (account_key, origin_key)
);

-- Keyset paging in (current_price, expires_at, listing_id) order, with and without a template.
CREATE INDEX idx_auction_search_page
    ON {{S}}.auction_search_projection (realm_id, current_price, expires_at, listing_id);
CREATE INDEX idx_auction_search_template_page
    ON {{S}}.auction_search_projection (realm_id, template_id, current_price, expires_at, listing_id);

-- Finds the offers a buyer could have taken instead of the one sold. None of these columns
-- changes with a bid, so bids can still update listings in place.
CREATE INDEX idx_auction_listings_active_buyout
    ON {{S}}.auction_listings (realm_id, template_id, valuation_bucket, currency_id)
    WHERE status = 'active' AND buyout_price IS NOT NULL;

-- ---------------------------------------------------------------------------------------
-- Prepared tokens
-- ---------------------------------------------------------------------------------------

-- Tokens that were committed. Rows are needed only until the token expires.
CREATE TABLE {{S}}.used_prepared_tokens (
    token_id   UUID PRIMARY KEY,
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX idx_used_prepared_tokens_expires_at ON {{S}}.used_prepared_tokens (expires_at);

-- ---------------------------------------------------------------------------------------
-- Sweeps
-- ---------------------------------------------------------------------------------------

-- Rows a sweeper failed to complete, retried no earlier than next_attempt_at. The cause is in
-- rejected_attempts and the logs.
CREATE TABLE {{S}}.sweep_failures (
    step            TEXT NOT NULL CHECK (step IN ('trades', 'auctions', 'payouts', 'locks')),
    entity_id       UUID NOT NULL,
    realm_id        TEXT NOT NULL,
    attempts        INT NOT NULL,
    error_code      TEXT NOT NULL,
    first_failed_at TIMESTAMPTZ NOT NULL,
    next_attempt_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (step, entity_id)
);
CREATE INDEX idx_sweep_failures_next_attempt ON {{S}}.sweep_failures (next_attempt_at);
