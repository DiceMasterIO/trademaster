//! Moving promotional currency between the buckets of one wallet when it is taken back or
//! returned.
//!
//! The engine gives promotional currency it kept back a later expiry, which puts it into another
//! bucket than the one it was granted to. A debit of the original bucket has to find it there,
//! or the player would owe money they still have, and pay that debt with permanent currency.

use crate::types::{CurrencyBucket, CurrencyPosting, account_key_expiry, is_player_account_key};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};

/// Buckets that may hold money of other buckets of the same wallet, each with those others.
///
/// That happens when the engine gives money a later expiry, and when money is taken back from
/// another bucket than the one it is missing in: whatever returns to the latter replaces it.
pub type BucketOrigins = BTreeMap<String, BTreeSet<String>>;

/// The part of an account key that all [`CurrencyBucket::PromoExpiring`] buckets of one wallet and
/// currency share, or `None` for any other account.
pub fn promo_wallet(account_key: &str) -> Option<&str> {
    let (wallet, _) = account_key.rsplit_once(':')?;
    let (_, bucket) = wallet.rsplit_once(':')?;
    (is_player_account_key(account_key) && bucket == CurrencyBucket::PromoExpiring.as_str())
        .then_some(wallet)
}

/// Balances of promotional buckets while the postings of one transaction are worked out.
///
/// It must hold every promotional bucket of every wallet it is asked about. Accounts of other
/// kinds may be passed in and to the methods; they are left alone.
#[derive(Debug, Clone, Default)]
pub struct PromoBuckets {
    balances: BTreeMap<String, i64>,
    origins: BucketOrigins,
    replaced: Vec<(String, String)>,
}

impl PromoBuckets {
    /// Takes the current `(account key, balance)` pairs, and the origins known for them. The
    /// latter are only needed for [`Self::collect`].
    pub fn new<'a>(
        accounts: impl IntoIterator<Item = (&'a str, i64)>,
        origins: BucketOrigins,
    ) -> Self {
        Self {
            balances: accounts
                .into_iter()
                .filter(|(key, _)| promo_wallet(key).is_some())
                .map(|(key, balance)| (key.to_string(), balance))
                .collect(),
            origins,
            replaced: Vec::new(),
        }
    }

    /// Credits a refund of `amount` to `account_key`.
    ///
    /// What a promotional bucket gets back first repays promotional debt of the same wallet:
    /// its own, then that of the others, soonest expiry first. Such debt arises when a grant is
    /// taken back while its money is in escrow.
    pub fn refund(&mut self, account_key: &str, amount: i64) -> Vec<CurrencyPosting> {
        let mut credited = Vec::new();
        let mut left = amount;
        if promo_wallet(account_key).is_some() {
            // Crediting the bucket repays its own debt.
            let own_debt = self.debt_of(account_key).min(amount);
            let mut spare = amount - own_debt;
            for key in self.others(account_key) {
                let repaid = self.debt_of(&key).min(spare);
                self.post(&key, repaid, &mut credited);
                spare -= repaid;
            }
            left = own_debt + spare;
        }
        self.post(account_key, left, &mut credited);
        credited
    }

    /// Redirects every credit among `postings` of one currency as [`Self::refund`] does.
    ///
    /// Credits follow the debits in the order of their accounts, soonest expiry first, because
    /// their order decides which bucket keeps what is left after repaying debt.
    pub fn refund_all(&mut self, postings: Vec<CurrencyPosting>) -> Vec<CurrencyPosting> {
        let (mut credits, mut redirected): (Vec<_>, Vec<_>) =
            postings.into_iter().partition(|p| p.delta > 0);
        credits.sort_by(|a, b| a.account_key.cmp(&b.account_key));
        for credit in credits {
            redirected.append(&mut self.refund(&credit.account_key, credit.delta));
        }
        redirected
    }

    /// Takes `amount` back from `account_key`.
    ///
    /// What a promotional bucket is short of comes from the other promotional buckets of the same
    /// wallet that can still be spent at `now`, soonest expiry first. Buckets that may hold money
    /// of this one count even after their expiry, as this one does. Only the rest
    /// becomes debt of `account_key`. Other kinds of currency are never touched.
    pub fn collect(
        &mut self,
        account_key: &str,
        amount: i64,
        now: DateTime<Utc>,
    ) -> Vec<CurrencyPosting> {
        let mut taken = Vec::new();
        let mut left = amount;
        if promo_wallet(account_key).is_some() {
            let own = self.available(account_key).min(amount);
            let mut short = amount - own;
            for key in self.others(account_key) {
                let live = account_key_expiry(&key).is_none_or(|t| t > now);
                if live || self.holds_money_of(&key, account_key) {
                    let part = self.available(&key).min(short);
                    self.post(&key, -part, &mut taken);
                    short -= part;
                    if part > 0 {
                        let origins = self.origins.entry(account_key.to_string()).or_default();
                        if origins.insert(key.clone()) {
                            self.replaced.push((account_key.to_string(), key));
                        }
                    }
                }
            }
            left = own + short;
        }
        self.post(account_key, -left, &mut taken);
        taken
    }

    /// New `(account key, origin)` pairs since the last call, to be remembered if the money
    /// [`Self::collect`] took is really taken.
    pub fn take_replaced(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.replaced)
    }

    fn available(&self, account_key: &str) -> i64 {
        self.balances.get(account_key).copied().unwrap_or(0).max(0)
    }

    fn debt_of(&self, account_key: &str) -> i64 {
        let balance = self.balances.get(account_key).copied().unwrap_or(0);
        balance.min(0).saturating_neg()
    }

    /// The other promotional buckets of the wallet of `account_key`, soonest expiry first.
    fn others(&self, account_key: &str) -> Vec<String> {
        let wallet = promo_wallet(account_key);
        let mut keys: Vec<String> = (self.balances.keys())
            .filter(|key| *key != account_key && promo_wallet(key) == wallet)
            .cloned()
            .collect();
        keys.sort_by_key(|key| account_key_expiry(key));
        keys
    }

    fn holds_money_of(&self, account_key: &str, original: &str) -> bool {
        let mut seen = BTreeSet::new();
        let mut open = vec![account_key];
        while let Some(key) = open.pop() {
            for source in self.origins.get(key).into_iter().flatten() {
                if source == original {
                    return true;
                }
                if seen.insert(source) {
                    open.push(source);
                }
            }
        }
        false
    }

    fn post(&mut self, account_key: &str, delta: i64, postings: &mut Vec<CurrencyPosting>) {
        if delta == 0 {
            return;
        }
        if promo_wallet(account_key).is_some() {
            let balance = self.balances.entry(account_key.to_string()).or_default();
            *balance = balance.saturating_add(delta);
        }
        postings.push(CurrencyPosting {
            account_key: account_key.to_string(),
            delta,
        });
    }
}
