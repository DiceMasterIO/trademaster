//! Range checks for the configuration every engine shares.

use crate::auction::PayoutScreening;
use crate::error::{EconomyError, Result};
use chrono::Duration;

/// Longest configurable duration; keeps every `now ± duration` far inside the timestamp range.
pub const MAX_CONFIG_DURATION_DAYS: i64 = 36_500;

/// The settings shared by the in-memory and PostgreSQL configurations.
#[derive(Debug, Clone, Copy)]
pub struct EngineLimits<'a> {
    /// Cap on open trades per character.
    pub max_open_trades_per_character: i64,
    /// Cap on active listings per account.
    pub max_active_listings_per_account: i64,
    /// Lifetime of cached idempotency responses.
    pub idempotency_ttl: Duration,
    /// Lifetime of prepared tokens.
    pub prepared_token_ttl: Duration,
    /// Longest trade lifetime.
    pub max_trade_ttl: Duration,
    /// Longest auction duration.
    pub max_auction_duration: Duration,
    /// Hold applied to every auction payout; zero disables it.
    pub auction_payout_review_window: Duration,
    /// Suspicious-sale rule.
    pub payout_screening: &'a PayoutScreening,
}

fn invalid(field: &str, reason: impl Into<String>) -> EconomyError {
    EconomyError::InvalidInput {
        field: field.to_string(),
        reason: reason.into(),
    }
}

impl EngineLimits<'_> {
    /// Checks every limit.
    ///
    /// # Errors
    /// `InvalidInput` naming the first setting an engine could not honour.
    pub fn validate(&self) -> Result<()> {
        for (field, cap) in [
            (
                "max_open_trades_per_character",
                self.max_open_trades_per_character,
            ),
            (
                "max_active_listings_per_account",
                self.max_active_listings_per_account,
            ),
        ] {
            if cap <= 0 {
                return Err(invalid(field, "must be >= 1"));
            }
        }
        let longest = Duration::days(MAX_CONFIG_DURATION_DAYS);
        for (field, value) in [
            ("idempotency_ttl", self.idempotency_ttl),
            ("prepared_token_ttl", self.prepared_token_ttl),
            ("max_trade_ttl", self.max_trade_ttl),
            ("max_auction_duration", self.max_auction_duration),
        ] {
            if value <= Duration::zero() || value > longest {
                return Err(invalid(
                    field,
                    format!("must be positive and at most {MAX_CONFIG_DURATION_DAYS} days"),
                ));
            }
        }
        let window = self.auction_payout_review_window;
        if window < Duration::zero() || window > longest {
            return Err(invalid(
                "auction_payout_review_window",
                format!("must be between 0 and {MAX_CONFIG_DURATION_DAYS} days"),
            ));
        }
        let screening = self.payout_screening;
        if screening.min_cheaper_listings < 1 {
            return Err(invalid(
                "payout_screening.min_cheaper_listings",
                "must be >= 1",
            ));
        }
        if screening.min_price_ratio_bps < 10_000 {
            return Err(invalid(
                "payout_screening.min_price_ratio_bps",
                "must be >= 10000 (1x)",
            ));
        }
        if !(1..=MAX_CONFIG_DURATION_DAYS * 86_400).contains(&screening.hold_secs) {
            return Err(invalid(
                "payout_screening.hold_secs",
                format!("must be between 1 second and {MAX_CONFIG_DURATION_DAYS} days"),
            ));
        }
        Ok(())
    }
}
