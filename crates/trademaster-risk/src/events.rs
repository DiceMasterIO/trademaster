//! Strict decoding of the outbox payloads the risk rules look at.
//!
//! A payload that does not have the expected shape is an error rather than a zero: silently
//! scoring it as harmless would hide exactly the events worth looking at.

use crate::rules::P2pSide;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::BTreeMap;
use trademaster_domain::events::OutboxEvent;
use trademaster_domain::{
    CurrencyId, EconomyError, EventType, RealmId, Result, TemplateId, is_player_account_key,
    parse_player_currency_account_key,
};
use uuid::Uuid;

/// An outbox event that is relevant to the risk rules.
#[derive(Debug, Clone)]
pub(crate) enum RiskEvent {
    Sale(Sale),
    Trade(Trade),
    Transfer(Transfer),
    Rollback { target_tx_id: Uuid },
}

/// An auction sold by buyout or at expiry.
#[derive(Debug, Clone)]
pub(crate) struct Sale {
    pub tx_id: Uuid,
    pub listing_id: Uuid,
    pub seller: Uuid,
    pub buyer: Uuid,
    pub template_id: TemplateId,
    pub valuation_bucket: String,
    pub currency_id: CurrencyId,
    pub total_price: i64,
    pub unit_price: i64,
    pub min_active_market_price: Option<i64>,
    pub cheaper_active_count: i32,
    pub age_secs: i64,
    pub appraised_value: Option<i64>,
}

/// A committed P2P trade.
#[derive(Debug, Clone)]
pub(crate) struct Trade {
    pub tx_id: Uuid,
    pub initiator: Uuid,
    pub counterparty: Uuid,
    pub initiator_gives: P2pSide,
    pub counterparty_gives: P2pSide,
    /// `None` for events that only list item ids, whose value cannot be judged.
    pub items: Option<Vec<TradedItem>>,
}

/// One item stack of a trade.
#[derive(Debug, Clone)]
pub(crate) struct TradedItem {
    pub from_initiator: bool,
    pub template_id: TemplateId,
    pub valuation_bucket: String,
    pub quantity: i64,
    pub appraised_value: Option<i64>,
}

/// A direct currency transfer.
#[derive(Debug, Clone)]
pub(crate) struct Transfer {
    pub tx_id: Uuid,
    pub sender: Uuid,
    pub receiver: Uuid,
    pub currency_id: CurrencyId,
    pub amount: i64,
}

impl RiskEvent {
    /// Decodes `event`, or returns `None` when no rule looks at events of its kind.
    pub fn parse(event: &OutboxEvent) -> Result<Option<Self>> {
        let after = event.payload.get("state_after").unwrap_or(&Value::Null);
        Ok(match event.event_type {
            EventType::AuctionBuyout => Some(Self::Sale(parse_sale(event, after)?)),
            EventType::AuctionExpired if after.get("sale_price").is_some_and(|v| !v.is_null()) => {
                Some(Self::Sale(parse_sale(event, after)?))
            }
            EventType::TradeCommitted => Some(Self::Trade(parse_trade(event, after)?)),
            EventType::CurrencyTransferred => {
                let transfer = parse_transfer(event, after)?;
                // Moving money between one's own characters involves nobody else.
                (transfer.sender != transfer.receiver).then_some(Self::Transfer(transfer))
            }
            EventType::RollbackExecuted => Some(Self::Rollback {
                target_tx_id: uuid(after, "target_tx_id")?,
            }),
            _ => None,
        })
    }

    /// Opaque ids of the players involved, in the order handed to the context resolver.
    pub fn involved(&self) -> Vec<String> {
        let pair = match self {
            Self::Sale(s) => [s.seller, s.buyer],
            Self::Trade(t) => [t.initiator, t.counterparty],
            Self::Transfer(t) => [t.sender, t.receiver],
            Self::Rollback { .. } => return Vec::new(),
        };
        pair.map(|id| id.to_string()).to_vec()
    }
}

fn malformed(field: &str) -> EconomyError {
    EconomyError::InvalidInput {
        field: field.to_string(),
        reason: "missing or malformed in event payload".to_string(),
    }
}

fn uuid(value: &Value, field: &str) -> Result<Uuid> {
    text(value, field)?.parse().map_err(|_| malformed(field))
}

fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| malformed(field))
}

fn positive(value: &Value, field: &str) -> Result<i64> {
    optional_integer(value, field)?
        .filter(|v| *v > 0)
        .ok_or_else(|| malformed(field))
}

/// `None` when the field is absent or null; an error when it is not an integer.
fn optional_integer(value: &Value, field: &str) -> Result<Option<i64>> {
    match value.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_i64().map(Some).ok_or_else(|| malformed(field)),
    }
}

fn bucket(value: &Value) -> String {
    value
        .get("valuation_bucket")
        .and_then(Value::as_str)
        .unwrap_or("default")
        .to_string()
}

/// Studios write this hint into free-form item metadata, so anything unusable is no hint.
fn appraisal(value: &Value) -> Option<i64> {
    value
        .get("appraised_value")
        .and_then(Value::as_i64)
        .filter(|v| *v > 0)
}

fn parse_sale(event: &OutboxEvent, after: &Value) -> Result<Sale> {
    let listed_at = match after.get("listing_created_at") {
        None | Some(Value::Null) => event.occurred_at,
        Some(v) => v
            .as_str()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc))
            .ok_or_else(|| malformed("listing_created_at"))?,
    };
    let cheaper = optional_integer(after, "cheaper_active_count")?.unwrap_or(0);
    Ok(Sale {
        tx_id: uuid(&event.payload, "tx_id")?,
        listing_id: event
            .aggregate_id
            .parse()
            .map_err(|_| malformed("aggregate_id"))?,
        seller: uuid(after, "seller_subject_id")?,
        buyer: uuid(after, "buyer_subject_id")?,
        template_id: TemplateId::from_stored(text(after, "template_id")?)?,
        valuation_bucket: bucket(after),
        currency_id: CurrencyId::from_stored(text(after, "currency_id")?)?,
        total_price: positive(after, "sale_price")?,
        unit_price: positive(after, "unit_price")?,
        min_active_market_price: optional_integer(after, "min_active_market_price")?,
        cheaper_active_count: i32::try_from(cheaper).unwrap_or(i32::MAX),
        age_secs: (event.occurred_at - listed_at).num_seconds().max(0),
        appraised_value: appraisal(after).or_else(|| {
            after
                .get("delivered_item")
                .and_then(|item| item.get("metadata"))
                .and_then(appraisal)
        }),
    })
}

fn parse_trade(event: &OutboxEvent, after: &Value) -> Result<Trade> {
    let initiator = uuid(after, "initiator_subject_id")?;
    let mut trade = Trade {
        tx_id: uuid(&event.payload, "tx_id")?,
        initiator,
        counterparty: uuid(after, "counterparty_subject_id")?,
        initiator_gives: P2pSide {
            currency: amounts(after, "initiator_currency")?,
            item_count: 0,
        },
        counterparty_gives: P2pSide {
            currency: amounts(after, "counterparty_currency")?,
            item_count: 0,
        },
        items: None,
    };
    let Some(moves) = after.get("item_moves").and_then(Value::as_array) else {
        let listed = |field: &str| {
            after
                .get(field)
                .and_then(Value::as_array)
                .map_or(0, Vec::len)
        };
        trade.initiator_gives.item_count = listed("initiator_items");
        trade.counterparty_gives.item_count = listed("counterparty_items");
        return Ok(trade);
    };
    let mut items = Vec::with_capacity(moves.len());
    for item in moves {
        let from_initiator = uuid(item, "before_owner_subject_id")? == initiator;
        if from_initiator {
            trade.initiator_gives.item_count += 1;
        } else {
            trade.counterparty_gives.item_count += 1;
        }
        items.push(TradedItem {
            from_initiator,
            template_id: TemplateId::from_stored(text(item, "template_id")?)?,
            valuation_bucket: bucket(item),
            quantity: optional_integer(item, "quantity")?.unwrap_or(1).max(1),
            appraised_value: appraisal(item),
        });
    }
    trade.items = Some(items);
    Ok(trade)
}

fn amounts(after: &Value, field: &str) -> Result<BTreeMap<CurrencyId, i64>> {
    let given = match after.get(field) {
        None | Some(Value::Null) => return Ok(BTreeMap::new()),
        Some(v) => v.as_object().ok_or_else(|| malformed(field))?,
    };
    given
        .iter()
        .map(|(currency, amount)| {
            let amount = amount
                .as_i64()
                .filter(|a| *a >= 0)
                .ok_or_else(|| malformed(field))?;
            Ok((CurrencyId::from_stored(currency.as_str())?, amount))
        })
        .collect()
}

fn parse_transfer(event: &OutboxEvent, after: &Value) -> Result<Transfer> {
    let postings = after
        .get("postings")
        .and_then(Value::as_array)
        .ok_or_else(|| malformed("postings"))?;
    let (mut sender, mut receiver) = (None, None);
    for leg in postings {
        let key = text(leg, "account_key")?;
        if !is_player_account_key(key) {
            continue;
        }
        let owner = key_owner(key, &event.realm_id).ok_or_else(|| malformed("account_key"))?;
        let delta = optional_integer(leg, "delta")?.ok_or_else(|| malformed("delta"))?;
        if delta < 0 {
            sender.get_or_insert(owner);
        } else {
            receiver.get_or_insert(owner);
        }
    }
    Ok(Transfer {
        tx_id: uuid(&event.payload, "tx_id")?,
        sender: sender.ok_or_else(|| malformed("postings"))?,
        receiver: receiver.ok_or_else(|| malformed("postings"))?,
        currency_id: CurrencyId::from_stored(text(after, "currency_id")?)?,
        amount: positive(after, "amount")?,
    })
}

/// Owner of a player account key, also when it was written before keys were escaped.
fn key_owner(key: &str, realm: &RealmId) -> Option<Uuid> {
    if let Ok(parsed) = parse_player_currency_account_key(key)
        && let Ok(owner) = parsed.owner_key.parse()
    {
        return Some(owner);
    }
    key.strip_prefix("player:")?
        .strip_prefix(realm.as_str())?
        .strip_prefix(':')?
        .split(':')
        .next()?
        .parse()
        .ok()
}
