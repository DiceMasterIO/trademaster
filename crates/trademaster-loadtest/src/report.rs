//! Numbers of a run and how they are printed.

use crate::journal::{Entry, Outcome, Timing};
use serde::Serialize;
use std::collections::BTreeMap;
use std::fmt::Write;

/// Latencies of one kind of call, in microseconds.
#[derive(Default)]
struct Samples {
    micros: Vec<u64>,
    refused: BTreeMap<String, u64>,
    retries: u64,
}

/// Collects answers given between two moments.
pub struct Collector {
    from_ms: u64,
    to_ms: u64,
    ops: BTreeMap<String, Samples>,
    retry_reasons: BTreeMap<String, u64>,
    jobs: BTreeMap<String, Samples>,
    /// Answers per second of the whole run, for the longest silence.
    per_second: BTreeMap<u64, u64>,
    recovered: u64,
    /// Answers that should not happen.
    pub unexpected: BTreeMap<String, u64>,
}

/// One line of the latency table.
#[derive(Debug, Clone, Serialize)]
pub struct Line {
    /// Kind of call.
    pub op: String,
    /// Answers, refusals included.
    pub count: usize,
    /// Answers per second.
    pub per_second: f64,
    /// Median latency in milliseconds.
    pub p50_ms: f64,
    /// 95th percentile in milliseconds.
    pub p95_ms: f64,
    /// 99th percentile in milliseconds.
    pub p99_ms: f64,
    /// Slowest answer in milliseconds.
    pub max_ms: f64,
    /// Calls repeated after `Busy`.
    pub retries: u64,
    /// Ordinary refusals by code.
    pub refused: BTreeMap<String, u64>,
}

#[allow(clippy::cast_precision_loss)]
fn millis(sorted: &[u64], per_mille: usize) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = (sorted.len() * per_mille).div_ceil(1_000).max(1);
    sorted[rank - 1] as f64 / 1_000.0
}

/// Replaces digits, so that messages that differ only in ids are counted together.
fn shape(message: &str) -> String {
    let mut out = String::new();
    for c in message.chars().take(140) {
        let c = if c.is_ascii_digit() { '#' } else { c };
        if !(c == '#' && out.ends_with('#')) {
            out.push(c);
        }
    }
    out
}

impl Collector {
    /// Collects answers given from `from_ms` until `to_ms`.
    pub fn new(from_ms: u64, to_ms: u64) -> Self {
        Self {
            from_ms,
            to_ms,
            ops: BTreeMap::new(),
            retry_reasons: BTreeMap::new(),
            jobs: BTreeMap::new(),
            per_second: BTreeMap::new(),
            recovered: 0,
            unexpected: BTreeMap::new(),
        }
    }

    /// Takes one journal entry; `op` names the call a final answer belongs to.
    pub fn add(&mut self, op: &str, entry: &Entry) {
        match entry {
            Entry::Final {
                timing, outcome, ..
            } => self.answer(
                op,
                timing,
                match outcome {
                    Outcome::Done(_) => "ok",
                    Outcome::Refused(code) => code,
                },
            ),
            Entry::Read { op, timing, code } => self.answer(op, timing, code),
            Entry::Retry { reason } => {
                *self.retry_reasons.entry(shape(reason)).or_default() += 1;
            }
            Entry::Job { name, took, error } => {
                let job = self.jobs.entry(name.clone()).or_default();
                job.micros
                    .push(u64::try_from(took.as_micros()).unwrap_or(u64::MAX));
                if let Some((code, message)) = error {
                    *job.refused.entry(code.clone()).or_default() += 1;
                    if code != "Busy" {
                        let what = format!("{name}: {}", shape(message));
                        *self.unexpected.entry(what).or_default() += 1;
                    }
                }
            }
            Entry::Intent { .. } => {}
        }
    }

    fn answer(&mut self, op: &str, timing: &Timing, code: &str) {
        // Codes that carry a message are the ones no player should ever see.
        if code.contains(':') {
            let what = format!("{op}: {}", shape(code));
            *self.unexpected.entry(what).or_default() += 1;
        }
        *self.per_second.entry(timing.at_ms / 1_000).or_default() += 1;
        let Some(took) = timing.took else {
            self.recovered += 1;
            return;
        };
        if !(self.from_ms..self.to_ms).contains(&timing.at_ms) {
            return;
        }
        let samples = self.ops.entry(op.to_string()).or_default();
        samples
            .micros
            .push(u64::try_from(took.as_micros()).unwrap_or(u64::MAX));
        samples.retries += u64::from(timing.retries);
        if code != "ok" {
            *samples.refused.entry(code.to_string()).or_default() += 1;
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn line(&self, op: &str, samples: &mut Samples) -> Line {
        samples.micros.sort_unstable();
        let seconds = (self.to_ms.saturating_sub(self.from_ms)).max(1) as f64 / 1_000.0;
        Line {
            op: op.to_string(),
            count: samples.micros.len(),
            per_second: samples.micros.len() as f64 / seconds,
            p50_ms: millis(&samples.micros, 500),
            p95_ms: millis(&samples.micros, 950),
            p99_ms: millis(&samples.micros, 990),
            max_ms: millis(&samples.micros, 1_000),
            retries: samples.retries,
            refused: samples.refused.clone(),
        }
    }

    /// Longest time between two seconds in which any player got an answer.
    fn longest_silence(&self) -> u64 {
        self.per_second
            .keys()
            .zip(self.per_second.keys().skip(1))
            .map(|(a, b)| b - a - 1)
            .max()
            .unwrap_or(0)
    }

    /// Computes the tables: all calls together, each kind, and the background jobs.
    pub fn finish(mut self) -> Numbers {
        let mut all = Samples::default();
        let mut ops = std::mem::take(&mut self.ops);
        for samples in ops.values() {
            all.micros.extend(&samples.micros);
            all.retries += samples.retries;
            for (code, n) in &samples.refused {
                *all.refused.entry(code.clone()).or_default() += n;
            }
        }
        let writes = ops
            .iter()
            .filter(|(op, _)| !op.starts_with("read") && !op.starts_with("search"))
            .map(|(_, s)| s.micros.len())
            .sum();
        let mut jobs = std::mem::take(&mut self.jobs);
        Numbers {
            all: self.line("all", &mut all),
            writes,
            ops: ops.iter_mut().map(|(op, s)| self.line(op, s)).collect(),
            jobs: jobs.iter_mut().map(|(op, s)| self.line(op, s)).collect(),
            retry_reasons: self.retry_reasons.clone(),
            recovered: self.recovered,
            longest_silence_secs: self.longest_silence(),
            unexpected: self.unexpected,
        }
    }
}

/// Everything measured on the players' side.
#[derive(Debug, Clone, Serialize)]
pub struct Numbers {
    /// All calls together.
    pub all: Line,
    /// Answers to calls that change something.
    pub writes: usize,
    /// Per kind of call.
    pub ops: Vec<Line>,
    /// Background jobs over the whole run.
    pub jobs: Vec<Line>,
    /// Why calls had to be repeated.
    pub retry_reasons: BTreeMap<String, u64>,
    /// Calls finished by another process than the one that started them.
    pub recovered: u64,
    /// Longest time in which no player got any answer.
    pub longest_silence_secs: u64,
    /// Answers that should not happen.
    pub unexpected: BTreeMap<String, u64>,
}

fn table(out: &mut String, title: &str, lines: &[Line]) {
    let _ = writeln!(
        out,
        "\n{title:<18}{:>9}{:>9}{:>9}{:>9}{:>9}{:>10}{:>8}  refused",
        "count", "per s", "p50 ms", "p95 ms", "p99 ms", "max ms", "retries"
    );
    for l in lines {
        let refused: Vec<String> = l.refused.iter().map(|(c, n)| format!("{c} {n}")).collect();
        let _ = writeln!(
            out,
            "{:<18}{:>9}{:>9.1}{:>9.1}{:>9.1}{:>9.1}{:>10.1}{:>8}  {}",
            l.op,
            l.count,
            l.per_second,
            l.p50_ms,
            l.p95_ms,
            l.p99_ms,
            l.max_ms,
            l.retries,
            refused.join(", ")
        );
    }
}

impl Numbers {
    /// Renders the tables as text.
    pub fn render(&self) -> String {
        let mut out = String::new();
        let mut lines = self.ops.clone();
        lines.push(self.all.clone());
        table(&mut out, "call", &lines);
        if !self.jobs.is_empty() {
            table(&mut out, "background job", &self.jobs);
        }
        for (reason, n) in &self.retry_reasons {
            let _ = writeln!(out, "retried {n}x: {reason}");
        }
        let _ = writeln!(
            out,
            "\n{} calls that change something; {} finished by another process; longest time \
             without any answer {} s",
            self.writes, self.recovered, self.longest_silence_secs
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[allow(clippy::float_cmp)]
    fn percentiles_use_the_nearest_rank() {
        let sorted: Vec<u64> = (1..=100).map(|n| n * 1_000).collect();
        assert_eq!(millis(&sorted, 500), 50.0);
        assert_eq!(millis(&sorted, 990), 99.0);
        assert_eq!(millis(&sorted, 1_000), 100.0);
        assert_eq!(millis(&[], 990), 0.0);
    }

    #[test]
    fn messages_are_grouped_without_their_numbers() {
        assert_eq!(shape("row 12 of 345"), "row # of #");
    }
}
