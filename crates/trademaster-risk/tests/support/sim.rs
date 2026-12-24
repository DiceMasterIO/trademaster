//! A day of labelled player activity: ordinary trade plus planted abuse.
//!
//! The generator knows nothing about the detection thresholds. Planted schemes vary in size,
//! speed, fees, and how money moves, members of a scheme also trade normally, and the honest
//! side contains activity that resembles abuse (repaid loans, bulk buyers, contest prizes).
#![allow(dead_code)]

use chrono::{DateTime, Duration, TimeZone, Utc};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scheme {
    /// Money returning to its origin through this many accounts.
    Wash(usize),
    /// Like `Wash`, with every hop paid in several parts.
    SplitWash(usize),
    Structuring,
    /// Structuring disguised as auction purchases.
    AuctionStructuring,
    MuleFanOut,
    Giveaway,
}

impl Scheme {
    /// The rule that is supposed to notice the scheme.
    pub fn rule(self) -> &'static str {
        match self {
            Self::Wash(_) | Self::SplitWash(_) => "WASH_CYCLE",
            Self::Structuring | Self::AuctionStructuring => "PAIR_STRUCTURING",
            Self::MuleFanOut => "MULE_FAN_OUT",
            Self::Giveaway => "P2P_PURE_CURRENCY",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Payment {
    pub from: usize,
    pub to: usize,
    pub currency: &'static str,
    pub amount: i64,
    pub at: DateTime<Utc>,
    /// Paid for an auction purchase rather than given away.
    pub sale: bool,
    /// Which planted scheme the payment belongs to; `None` is honest.
    pub scheme: Option<(Scheme, usize)>,
}

pub struct Market {
    rng: StdRng,
    players: usize,
    pub start: DateTime<Utc>,
    payments: Vec<Payment>,
    schemes: usize,
}

impl Market {
    pub fn new(seed: u64, players: usize) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            players,
            start: Utc.with_ymd_and_hms(2026, 12, 1, 0, 0, 0).unwrap(),
            payments: Vec::new(),
            schemes: 0,
        }
    }

    /// Payments ordered by time.
    pub fn finish(mut self) -> Vec<Payment> {
        self.payments.sort_by_key(|p| p.at);
        self.payments
    }

    /// Log-normal value around `median`.
    fn value(&mut self, median: f64, sigma: f64) -> i64 {
        let (u, v): (f64, f64) = (self.rng.random_range(1e-9..1.0), self.rng.random());
        let normal = (-2.0 * u.ln()).sqrt() * (std::f64::consts::TAU * v).cos();
        ((median * (sigma * normal).exp()) as i64).max(1)
    }

    /// A few players do much of the trading.
    fn trader(&mut self) -> usize {
        let u: f64 = self.rng.random();
        ((u.powf(1.6) * self.players as f64) as usize).min(self.players - 1)
    }

    fn others(&mut self, n: usize) -> Vec<usize> {
        rand::seq::index::sample(&mut self.rng, self.players, n).into_vec()
    }

    fn minute(&mut self, range: std::ops::Range<i64>) -> DateTime<Utc> {
        self.start
            + Duration::minutes(self.rng.random_range(range))
            + Duration::milliseconds(self.rng.random_range(0..60_000))
    }

    fn pay(
        &mut self,
        (from, to): (usize, usize),
        amount: i64,
        at: DateTime<Utc>,
        sale: bool,
        scheme: Option<(Scheme, usize)>,
    ) {
        self.payments.push(Payment {
            from,
            to,
            currency: "gold",
            amount,
            at,
            sale,
            scheme,
        });
    }

    /// Auction sales between random players, with prices per item template.
    pub fn sales(&mut self, n: usize) {
        let prices: Vec<i64> = (0..60).map(|_| self.value(2_000.0, 1.5)).collect();
        for _ in 0..n {
            let (from, mut to) = (self.trader(), self.trader());
            if from == to {
                to = (to + 1) % self.players;
            }
            let base = prices[self.rng.random_range(0..prices.len())];
            let amount = ((base as f64 * self.rng.random_range(0.8..1.25)) as i64).max(1);
            let at = self.minute(0..1_440);
            self.pay((from, to), amount, at, true, None);
            if self.rng.random_bool(0.2)
                && let Some(last) = self.payments.last_mut()
            {
                last.currency = "gems";
            }
        }
    }

    /// Auction sales whose prices all lie within a factor of two, the hardest case for telling
    /// loops from coincidence.
    pub fn uniform_sales(&mut self, n: usize, low: i64) {
        for _ in 0..n {
            let pair = self.others(2);
            let amount = self.rng.random_range(low..low * 2);
            let at = self.minute(0..1_440);
            self.pay((pair[0], pair[1]), amount, at, true, None);
        }
    }

    pub fn honest_social(&mut self, small_gifts: usize, loans: usize, contests: usize) {
        for _ in 0..small_gifts {
            let pair = self.others(2);
            let amount = self.value(1_500.0, 1.0);
            let at = self.minute(0..1_440);
            self.pay((pair[0], pair[1]), amount, at, false, None);
        }
        for _ in 0..loans {
            let pair = self.others(2);
            let amount = self.value(8_000.0, 0.8);
            let lent = self.minute(0..900);
            let back = lent + Duration::minutes(self.rng.random_range(30..500));
            self.pay((pair[0], pair[1]), amount, lent, false, None);
            self.pay((pair[1], pair[0]), amount, back, false, None);
        }
        for _ in 0..contests {
            let host = self.others(1)[0];
            let begin = self.minute(0..1_300);
            for (i, winner) in self.others(15).into_iter().enumerate() {
                if winner != host {
                    let at = begin + Duration::minutes(i as i64);
                    self.pay((host, winner), 500, at, false, None);
                }
            }
        }
    }

    pub fn bulk_buyers(&mut self, n: usize) {
        for _ in 0..n {
            let buyer = self.others(1)[0];
            for seller in self.others(14) {
                if seller != buyer {
                    let amount = self.value(1_000.0, 0.7);
                    let at = self.minute(0..1_440);
                    self.pay((buyer, seller), amount, at, true, None);
                }
            }
        }
    }

    /// Players who buy many times a day from the same shop.
    pub fn regular_customers(&mut self, n: usize) {
        for _ in 0..n {
            let pair = self.others(2);
            for _ in 0..self.rng.random_range(3..10) {
                let amount = self.value(20_000.0, 0.7);
                let at = self.minute(0..1_440);
                self.pay((pair[0], pair[1]), amount, at, true, None);
            }
        }
    }

    pub fn plant(&mut self, scheme: Scheme, n: usize) {
        for _ in 0..n {
            let label = Some((scheme, self.schemes));
            self.schemes += 1;
            match scheme {
                Scheme::Wash(parties) => self.wash(parties, 1, label),
                Scheme::SplitWash(parties) => self.wash(parties, 3, label),
                Scheme::Structuring | Scheme::AuctionStructuring => {
                    let pair = self.others(2);
                    let parts = self.rng.random_range(4..=8);
                    let total = self.rng.random_range(60_000..200_000);
                    for _ in 0..parts {
                        let share = total / parts * self.rng.random_range(80..=120) / 100;
                        let at = self.minute(0..1_440);
                        let sale = scheme == Scheme::AuctionStructuring;
                        self.pay((pair[0], pair[1]), share, at, sale, label);
                    }
                }
                Scheme::MuleFanOut => {
                    let receivers = self.rng.random_range(10..=20);
                    let members = self.others(receivers + 1);
                    for &receiver in &members[1..] {
                        let amount = self.rng.random_range(5_000..40_000);
                        let at = self.minute(0..1_440);
                        self.pay((members[0], receiver), amount, at, false, label);
                    }
                }
                Scheme::Giveaway => {
                    let pair = self.others(2);
                    let amount = self.rng.random_range(50_000..2_000_000);
                    let at = self.minute(0..1_440);
                    self.pay((pair[0], pair[1]), amount, at, false, label);
                }
            }
        }
    }

    fn wash(&mut self, parties: usize, parts: i64, label: Option<(Scheme, usize)>) {
        let ring = self.others(parties);
        let sales = self.rng.random_bool(0.5);
        let mut amount = self.rng.random_range(15_000..600_000);
        let mut at = self.minute(0..700);
        for hop in 0..parties {
            for _ in 0..parts {
                let edge = (ring[hop], ring[(hop + 1) % parties]);
                self.pay(edge, amount / parts, at, sales, label);
                at += Duration::minutes(self.rng.random_range(1..180 / parts));
            }
            // Auction tax, or a cut kept by the member passing the money on.
            amount -= amount * self.rng.random_range(0..=10) / 100;
        }
    }
}

/// The day used for the reported precision and recall figures.
pub fn labelled_day(seed: u64, players: usize, sales: usize) -> Vec<Payment> {
    let mut market = Market::new(seed, players);
    market.sales(sales);
    market.honest_social(sales / 10, 10, 2);
    market.bulk_buyers(10);
    for parties in 2..=5 {
        market.plant(Scheme::Wash(parties), 10);
    }
    market.plant(Scheme::SplitWash(3), 10);
    market.plant(Scheme::Structuring, 10);
    market.plant(Scheme::MuleFanOut, 10);
    market.plant(Scheme::Giveaway, 10);
    market.finish()
}

/// Outcome of one rule over a labelled day.
#[derive(Debug, Default, Clone)]
pub struct Score {
    pub flagged: usize,
    pub correct: usize,
    pub schemes: usize,
    pub found: usize,
}

impl Score {
    /// Share of flagged payments that belong to a planted scheme.
    pub fn precision(&self) -> f64 {
        if self.flagged == 0 {
            1.0
        } else {
            self.correct as f64 / self.flagged as f64
        }
    }
    /// Share of planted schemes with at least one flagged payment.
    pub fn recall(&self) -> f64 {
        self.found as f64 / self.schemes.max(1) as f64
    }
}

/// Scores `rule` given the indexes of the payments it flagged. Recall covers the schemes
/// accepted by `counted`; a flag on a payment of any planted scheme is correct.
pub fn score(
    day: &[Payment],
    flagged: &[usize],
    rule: &str,
    counted: impl Fn(Scheme) -> bool,
) -> Score {
    use std::collections::BTreeSet;
    let planted: BTreeSet<usize> = day
        .iter()
        .filter_map(|p| p.scheme)
        .filter(|(s, _)| s.rule() == rule && counted(*s))
        .map(|(_, id)| id)
        .collect();
    let hits: Vec<(Scheme, usize)> = flagged.iter().filter_map(|&i| day[i].scheme).collect();
    let found: BTreeSet<usize> = hits
        .iter()
        .map(|(_, id)| *id)
        .filter(|id| planted.contains(id))
        .collect();
    Score {
        flagged: flagged.len(),
        correct: hits.len(),
        schemes: planted.len(),
        found: found.len(),
    }
}
