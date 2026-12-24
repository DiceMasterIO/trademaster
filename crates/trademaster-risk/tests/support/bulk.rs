//! Loads a generated day of payments into the outbox and the sales history.
#![allow(dead_code)]

use crate::common::*;
use crate::sim::Payment;
use serde_json::Value;

pub fn subject(player: usize) -> Uuid {
    Uuid::from_u128(0x0190_a000_0000_7000_8000_0000_0000_0000 + player as u128)
}

fn tx_id(index: usize) -> Uuid {
    Uuid::from_u128(0x0190_b000_0000_7000_8000_0000_0000_0000 + index as u128)
}

fn listing(index: usize) -> Uuid {
    Uuid::from_u128(0x0190_c000_0000_7000_8000_0000_0000_0000 + index as u128)
}

/// Payload as the engine writes it, reduced to the fields it shares between event kinds.
fn payload(index: usize, p: &Payment) -> Value {
    let (from, to) = (subject(p.from), subject(p.to));
    let after = if p.sale {
        json!({
            "sale_price": p.amount,
            "unit_price": p.amount,
            "seller_subject_id": to,
            "buyer_subject_id": from,
            "template_id": format!("item{}", index % 200),
            "valuation_bucket": "default",
            "currency_id": p.currency,
            "listing_created_at": p.at - Duration::hours(1),
            "min_active_market_price": null,
            "cheaper_active_count": 0,
        })
    } else {
        let key = |who: Uuid| format!("player:eu:{who}:_:{}:free:none", p.currency);
        json!({
            "currency_id": p.currency,
            "amount": p.amount,
            "postings": [
                { "account_key": key(from), "delta": -p.amount },
                { "account_key": key(to), "delta": p.amount },
            ],
        })
    };
    json!({ "event_id": Uuid::now_v7(), "tx_id": tx_id(index), "state_after": after })
}

/// Inserts `day` in the given delivery order, numbered from `first`.
pub async fn load(econ: &PgEconomy, day: &[Payment], first: usize) {
    for (chunk, payments) in day.chunks(5_000).enumerate() {
        let numbered = || {
            payments
                .iter()
                .enumerate()
                .map(|(i, p)| (first + chunk * 5_000 + i, p))
        };
        let ids: Vec<Uuid> = numbered()
            .map(|(i, _)| Uuid::from_u128(0x0190_d000_0000_7000_8000_0000_0000_0000 + i as u128))
            .collect();
        let at: Vec<DateTime<Utc>> = payments.iter().map(|p| p.at).collect();
        let sale: Vec<bool> = payments.iter().map(|p| p.sale).collect();
        let listings: Vec<Uuid> = numbered().map(|(i, _)| listing(i)).collect();
        let payloads: Vec<Value> = numbered().map(|(i, p)| payload(i, p)).collect();
        let mut tx = econ.pool().begin().await.unwrap();
        stmt::query(&econ.sql(
            "INSERT INTO {{S}}.outbox_events \
             (outbox_id, schema_version, occurred_at, realm_id, event_type, aggregate_type, aggregate_id, payload) \
             SELECT id, 1, at, 'eu', CASE WHEN sale THEN 'AuctionBuyout' ELSE 'CurrencyTransferred' END, \
                    CASE WHEN sale THEN 'listing' ELSE 'account' END, listing::TEXT, payload \
             FROM UNNEST($1::UUID[], $2::TIMESTAMPTZ[], $3::BOOL[], $4::UUID[], $5::JSONB[]) \
                  AS e(id, at, sale, listing, payload)",
        ))
        .bind(&ids)
        .bind(&at)
        .bind(&sale)
        .bind(&listings)
        .bind(&payloads)
        .execute(&mut *tx)
        .await
        .unwrap();
        stmt::query(&econ.sql(
            "INSERT INTO {{S}}.auction_sales_history \
             (sale_id, listing_id, realm_id, seller_subject_id, buyer_subject_id, template_id, \
              currency_id, quantity, total_price, unit_price, listing_created_at, sold_at) \
             SELECT o.outbox_id, o.aggregate_id::UUID, o.realm_id, (s ->> 'seller_subject_id')::UUID, \
                    (s ->> 'buyer_subject_id')::UUID, s ->> 'template_id', s ->> 'currency_id', 1, \
                    (s ->> 'sale_price')::BIGINT, (s ->> 'unit_price')::BIGINT, o.occurred_at, o.occurred_at \
             FROM {{S}}.outbox_events o, LATERAL (SELECT o.payload -> 'state_after') AS a(s) \
             WHERE o.outbox_id = ANY($1) AND o.event_type = 'AuctionBuyout'",
        ))
        .bind(&ids)
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
}

/// Position of an outbox row written by [`load`].
pub fn index_of(outbox_id: Uuid) -> usize {
    (outbox_id.as_u128() & 0xffff_ffff) as usize
}
