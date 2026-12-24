//! Rows as releases before schema version 5 wrote them, for upgrade tests. The current engine
//! cannot write to those schemas.

use super::*;

/// Moves `amount` free gold of `who` into the escrow account of `purpose`
/// (for example `trade:<id>`), with ledger rows. Returns the wallet key it came from.
async fn escrow(econ: &PgEconomy, who: &str, purpose: &str, amount: i64) -> String {
    let wallet = texts(
        econ,
        &format!(
            "SELECT c.account_key FROM {{{{S}}}}.currency_accounts c \
             JOIN {{{{S}}}}.subject_identities s ON s.subject_id::TEXT = c.account_id \
             WHERE s.external_account_id = '{who}' AND c.bucket = 'free' AND c.currency_id = 'gold'"
        ),
    )
    .await
    .remove(0);
    let key = format!("escrow:eu:{purpose}:gold");
    exec(
        econ,
        &format!(
            "UPDATE {{{{S}}}}.currency_accounts SET balance = balance - {amount} WHERE account_key = '{wallet}'; \
             INSERT INTO {{{{S}}}}.currency_accounts \
                (account_key, realm_id, account_id, currency_id, bucket, balance) \
                VALUES ('{key}', 'eu', 'escrow', 'gold', 'free', {amount}); \
             INSERT INTO {{{{S}}}}.ledger_entries \
                SELECT gen_random_uuid(), now(), t.tx, 'eu', 'gold', leg.k, leg.d \
                FROM (SELECT gen_random_uuid() AS tx) t, \
                     (VALUES ('{wallet}', -{amount}::BIGINT), ('{key}', {amount}::BIGINT)) AS leg(k, d)"
        ),
    )
    .await
    .unwrap();
    wallet
}

/// An open trade in which only the initiator offered something.
pub async fn open_trade(econ: &PgEconomy, from: &str, to: &str, offer: i64) -> TradeId {
    let id = TradeId::new_v7(Utc::now());
    let wallet = escrow(econ, from, &format!("trade:{id}"), offer).await;
    exec(
        econ,
        &format!(
            "INSERT INTO {{{{S}}}}.trade_sessions \
                (trade_id, realm_id, revision, status, expires_at, created_at, initiator_account_id, counterparty_account_id) \
                VALUES ('{id}', 'eu', 2, 'open', now() + interval '1 hour', now(), '{from}', '{to}'); \
             INSERT INTO {{{{S}}}}.trade_currency_offers VALUES ('{id}', 'initiator', 'gold', {offer}); \
             INSERT INTO {{{{S}}}}.trade_currency_escrow_legs VALUES \
                ('{id}', 'initiator', 'gold', '{wallet}', 'free', NULL, {offer})"
        ),
    )
    .await
    .unwrap();
    id
}

/// An active listing of `item` with a standing bid.
pub async fn listing_with_bid(
    econ: &PgEconomy,
    item: &ItemInstance,
    bidder: &str,
    bid: i64,
) -> ListingId {
    let id = ListingId::new_v7(Utc::now());
    let wallet = escrow(econ, bidder, &format!("auction_bid:{id}"), bid).await;
    exec(
        econ,
        &format!(
            "INSERT INTO {{{{S}}}}.auction_listings \
                (listing_id, realm_id, seller_account_id, instance_id, template_id, quantity, currency_id, \
                 starting_bid, min_increment, highest_bidder_account_id, highest_bidder_receive_container, \
                 highest_bid, status, created_at, expires_at) \
                VALUES ('{id}', 'eu', '{seller}', '{instance}', 'sword', 1, 'gold', 1, 1, '{bidder}', 'bag', \
                        {bid}, 'active', now(), now() + interval '1 hour'); \
             INSERT INTO {{{{S}}}}.auction_escrow_legs VALUES ('{id}', 'bid', '{wallet}', 'free', NULL, {bid}); \
             INSERT INTO {{{{S}}}}.auction_search_projection \
                (listing_id, realm_id, template_id, quantity, currency_id, current_price, expires_at) \
                SELECT listing_id, realm_id, template_id, quantity, currency_id, highest_bid, expires_at \
                FROM {{{{S}}}}.auction_listings WHERE listing_id = '{id}'; \
             UPDATE {{{{S}}}}.item_instances SET lock_kind = 'auction', lock_ref = '{id}' \
                WHERE instance_id = '{instance}'",
            seller = item.account_id,
            instance = item.instance_id,
        ),
    )
    .await
    .unwrap();
    id
}

/// Lets the current engine write trades and auctions to a schema before version 5, for fixtures
/// too large to spell out in SQL. Undo it with [`take_back_market_columns`] before upgrading.
pub async fn lend_market_columns(econ: &PgEconomy) {
    exec(
        econ,
        "ALTER TABLE {{S}}.trade_sessions ADD COLUMN counterparty_engaged BOOLEAN NOT NULL DEFAULT FALSE; \
         ALTER TABLE {{S}}.auction_escrow_legs ADD COLUMN position INT NOT NULL DEFAULT 0; \
         ALTER TABLE {{S}}.auction_listings ADD COLUMN escrow_due_at TIMESTAMPTZ NULL",
    )
    .await
    .unwrap();
}

/// Restores the schema [`lend_market_columns`] was applied to.
pub async fn take_back_market_columns(econ: &PgEconomy) {
    exec(
        econ,
        "ALTER TABLE {{S}}.trade_sessions DROP COLUMN counterparty_engaged; \
         ALTER TABLE {{S}}.auction_escrow_legs DROP COLUMN position; \
         ALTER TABLE {{S}}.auction_listings DROP COLUMN escrow_due_at",
    )
    .await
    .unwrap();
}
