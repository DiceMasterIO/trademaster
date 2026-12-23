//! What each simulated game server writes down, so that nothing has to be believed.
//!
//! A line reaches the kernel before the call it announces is made and before its answer is
//! acted on. A killed process therefore loses no line, and what the players were told can be
//! compared with the database afterwards.

use crate::ops::{Answer, Op};
use anyhow::{Context, Result, bail};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

/// Outcome of one call after all retries.
#[derive(Debug, Clone)]
pub enum Outcome {
    /// The engine confirmed it.
    Done(Answer),
    /// The engine refused it with this error code.
    Refused(String),
}

/// One line of a journal.
#[derive(Debug, Clone)]
pub enum Entry {
    /// A call is about to be made for the first time.
    Intent { key: String, op: Op },
    /// The final answer to a call that changes something.
    Final {
        key: String,
        timing: Timing,
        outcome: Outcome,
    },
    /// The final answer to a read.
    Read {
        op: String,
        timing: Timing,
        code: String,
    },
    /// The engine asked to retry.
    Retry { reason: String },
    /// A background job finished or failed.
    Job {
        name: String,
        took: Duration,
        error: Option<(String, String)>,
    },
}

/// When a call was answered and how long the player waited, retries included.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// Unix time of the answer in milliseconds.
    pub at_ms: u64,
    /// Time since the player wanted it, or `None` when another process took the call over.
    pub took: Option<Duration>,
    /// Number of retries.
    pub retries: u32,
}

/// Append-only journal of one process.
pub struct Journal(Mutex<File>);

impl Journal {
    /// Creates `path`, which must not exist yet.
    pub fn create(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .append(true)
            .create_new(true)
            .open(path)
            .with_context(|| format!("cannot create journal {}", path.display()))?;
        Ok(Self(Mutex::new(file)))
    }

    /// Hands one line to the kernel.
    pub fn write(&self, entry: &Entry) -> Result<()> {
        let mut line = render(entry)?;
        line.push('\n');
        let mut file = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        file.write_all(line.as_bytes())?;
        Ok(())
    }
}

fn one_line(text: &str) -> String {
    text.replace(['\t', '\n', '\r'], " ")
}

fn render_timing(t: &Timing) -> String {
    let micros = t
        .took
        .map_or(-1, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
    format!("{}\t{micros}\t{}", t.at_ms, t.retries)
}

fn render(entry: &Entry) -> Result<String> {
    Ok(match entry {
        Entry::Intent { key, op } => format!("I\t{key}\t{}", serde_json::to_string(op)?),
        Entry::Final {
            key,
            timing,
            outcome,
        } => {
            let timing = render_timing(timing);
            match outcome {
                Outcome::Done(answer) => {
                    format!("D\t{key}\t{timing}\t{}", serde_json::to_string(answer)?)
                }
                Outcome::Refused(code) => format!("X\t{key}\t{timing}\t{code}"),
            }
        }
        Entry::Read { op, timing, code } => format!("L\t{op}\t{}\t{code}", render_timing(timing)),
        Entry::Retry { reason } => format!("R\t{}", one_line(reason)),
        Entry::Job { name, took, error } => {
            let (code, message) = error
                .as_ref()
                .map_or(("ok", String::new()), |(c, m)| (c.as_str(), one_line(m)));
            format!("B\t{name}\t{}\t{code}\t{message}", took.as_micros())
        }
    })
}

/// Parses one complete line without its line break.
pub fn parse(line: &str) -> Result<Entry> {
    let mut parts = line.splitn(2, '\t');
    let kind = parts.next().unwrap_or_default();
    let rest = parts.next().unwrap_or_default();
    let fields = |n: usize| -> Result<Vec<&str>> {
        let found: Vec<&str> = rest.splitn(n, '\t').collect();
        if found.len() != n {
            bail!("malformed journal line: {line}");
        }
        Ok(found)
    };
    let timing = |f: &[&str]| -> Result<Timing> {
        let micros: i64 = f[1].parse()?;
        Ok(Timing {
            at_ms: f[0].parse()?,
            took: u64::try_from(micros).ok().map(Duration::from_micros),
            retries: f[2].parse()?,
        })
    };
    Ok(match kind {
        "I" => {
            let f = fields(2)?;
            Entry::Intent {
                key: f[0].to_string(),
                op: serde_json::from_str(f[1])?,
            }
        }
        "D" | "X" => {
            let f = fields(5)?;
            Entry::Final {
                key: f[0].to_string(),
                timing: timing(&f[1..4])?,
                outcome: if kind == "D" {
                    Outcome::Done(serde_json::from_str(f[4])?)
                } else {
                    Outcome::Refused(f[4].to_string())
                },
            }
        }
        "L" => {
            let f = fields(5)?;
            Entry::Read {
                op: f[0].to_string(),
                timing: timing(&f[1..4])?,
                code: f[4].to_string(),
            }
        }
        "R" => Entry::Retry {
            reason: rest.to_string(),
        },
        "B" => {
            let f = fields(4)?;
            Entry::Job {
                name: f[0].to_string(),
                took: Duration::from_micros(f[1].parse()?),
                error: (f[2] != "ok").then(|| (f[2].to_string(), f[3].to_string())),
            }
        }
        _ => bail!("unknown journal line: {line}"),
    })
}

/// Reads a journal, ignoring a last line its process did not live to finish.
pub fn read(path: &Path, mut each: impl FnMut(Entry) -> Result<()>) -> Result<()> {
    let mut reader = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut line = String::new();
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        let Some(complete) = line.strip_suffix('\n') else {
            return Ok(());
        };
        each(parse(complete)?)?;
    }
}

/// Journals in `dir`, of one slot or of all, oldest generation first.
pub fn list(dir: &Path, slot: Option<usize>) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let ids = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix("pod-")?.strip_suffix(".journal"))
            .and_then(|n| n.split_once('-'))
            .and_then(|(s, g)| Some((s.parse::<usize>().ok()?, g.parse::<u32>().ok()?)));
        if let Some((s, generation)) = ids
            && slot.is_none_or(|wanted| wanted == s)
        {
            found.push((s, generation, path));
        }
    }
    found.sort();
    Ok(found.into_iter().map(|(_, _, path)| path).collect())
}

/// Name of the journal of one process.
pub fn file_name(slot: usize, generation: u32) -> String {
    format!("pod-{slot}-{generation}.journal")
}

/// Calls of `slot` that were announced but never answered, in the order they were made. The
/// answer may be in the journal of another slot that took the players over.
pub fn unanswered(dir: &Path, slot: usize) -> Result<Vec<(String, Op)>> {
    let mut open: HashMap<String, (usize, Op)> = HashMap::new();
    let mut order = 0;
    for path in list(dir, Some(slot))? {
        read(&path, |entry| {
            if let Entry::Intent { key, op } = entry {
                order += 1;
                open.insert(key, (order, op));
            }
            Ok(())
        })?;
    }
    for path in list(dir, None)? {
        read(&path, |entry| {
            if let Entry::Final { key, .. } = entry {
                open.remove(&key);
            }
            Ok(())
        })?;
    }
    let mut open: Vec<_> = open.into_iter().collect();
    open.sort_by_key(|(_, (order, _))| *order);
    Ok(open.into_iter().map(|(key, (_, op))| (key, op)).collect())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn pay() -> Op {
        Op::Pay {
            from: "p1".to_string(),
            to: "p2".to_string(),
            amount: 3,
        }
    }

    #[test]
    fn calls_without_an_answer_are_found_even_after_a_torn_last_line() {
        let dir = std::env::temp_dir().join(format!("tm-journal-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let journal = Journal::create(&dir.join(file_name(1, 0))).unwrap();
        for key in ["a", "b", "c"] {
            journal
                .write(&Entry::Intent {
                    key: key.to_string(),
                    op: pay(),
                })
                .unwrap();
        }
        journal
            .write(&Entry::Final {
                key: "b".to_string(),
                timing: Timing {
                    at_ms: 5,
                    took: Some(Duration::from_micros(7)),
                    retries: 1,
                },
                outcome: Outcome::Refused("NotFound".to_string()),
            })
            .unwrap();
        journal.0.lock().unwrap().write_all(b"D\tc\t12").unwrap();
        let open = unanswered(&dir, 1).unwrap();
        let keys: Vec<&str> = open.iter().map(|(key, _)| key.as_str()).collect();
        assert_eq!(keys, ["a", "c"]);
        assert!(unanswered(&dir, 2).unwrap().is_empty());
        let other = Journal::create(&dir.join(file_name(0, 0))).unwrap();
        other
            .write(&Entry::Final {
                key: "a".to_string(),
                timing: Timing {
                    at_ms: 9,
                    took: None,
                    retries: 0,
                },
                outcome: Outcome::Refused("NotFound".to_string()),
            })
            .unwrap();
        assert_eq!(unanswered(&dir, 1).unwrap().len(), 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
