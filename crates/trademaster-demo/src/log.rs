//! The event log of a run: everything the page and the film show comes from here.
//!
//! One JSON object per line. `t` is milliseconds since the log began, `k` the kind. See
//! `docs/demo.md` for the kinds.

use anyhow::Result;
use serde_json::{Value, json};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

/// Unix time in microseconds.
pub fn unix_us() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
}

/// Locks a mutex whether or not another thread panicked while holding it.
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

struct Inner {
    file: BufWriter<File>,
    lines: Vec<Arc<str>>,
}

/// Append-only log, kept in memory for the page and written to a file as evidence.
pub struct Log {
    began_us: u64,
    inner: Mutex<Inner>,
    live: broadcast::Sender<Arc<str>>,
}

impl Log {
    /// Starts a log in `path`, replacing what was there.
    pub fn create(path: &Path) -> Result<Self> {
        Ok(Self {
            began_us: unix_us(),
            inner: Mutex::new(Inner {
                file: BufWriter::new(File::create(path)?),
                lines: Vec::new(),
            }),
            live: broadcast::channel(65_536).0,
        })
    }

    /// Milliseconds between the start of the log and a Unix time in microseconds.
    pub fn at(&self, us: u64) -> f64 {
        #[allow(clippy::cast_precision_loss)]
        let ms = (i128::from(us) - i128::from(self.began_us)) as f64 / 1_000.0;
        ms
    }

    /// Records something that happens now.
    pub fn now(&self, kind: &str, fields: Value) {
        self.put(unix_us(), kind, fields);
    }

    /// Records something that happened at `us`.
    pub fn put(&self, us: u64, kind: &str, fields: Value) {
        let mut entry = json!({ "t": (self.at(us) * 1_000.0).round() / 1_000.0, "k": kind });
        if let (Value::Object(entry), Value::Object(fields)) = (&mut entry, fields) {
            entry.extend(fields);
        }
        let line: Arc<str> = entry.to_string().into();
        let mut inner = lock(&self.inner);
        // The log in memory stays usable if the disk is full; `flush` reports the error.
        let _ = writeln!(inner.file, "{line}");
        inner.lines.push(line.clone());
        let _ = self.live.send(line);
    }

    /// Everything so far, and a receiver for what follows, without a gap between them.
    pub fn follow(&self) -> (Vec<Arc<str>>, broadcast::Receiver<Arc<str>>) {
        let inner = lock(&self.inner);
        (inner.lines.clone(), self.live.subscribe())
    }

    /// Hands everything to the file.
    pub fn flush(&self) -> Result<()> {
        lock(&self.inner).file.flush()?;
        Ok(())
    }
}
