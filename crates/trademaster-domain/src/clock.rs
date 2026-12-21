//! Injected authoritative time abstraction.
//!
//! Domain logic never calls raw `SystemTime::now()` directly; all timestamps
//! flow through [`Clock`] so production backends supply PostgreSQL server time
//! while deterministic chaos tests use [`VirtualClock`].

use chrono::{DateTime, Duration, Utc};
use std::sync::Mutex;

/// Single authoritative source of time for economy operations.
pub trait Clock: Send + Sync {
    /// Returns the current authoritative UTC timestamp.
    fn now(&self) -> DateTime<Utc>;
}

/// Deterministic, manually-advanceable clock for tests and chaos simulation.
#[derive(Debug)]
pub struct VirtualClock {
    current: Mutex<DateTime<Utc>>,
}

impl VirtualClock {
    /// Creates a virtual clock fixed at `initial`.
    pub fn new(initial: DateTime<Utc>) -> Self {
        Self {
            current: Mutex::new(initial),
        }
    }

    /// Advances the virtual clock by `delta`.
    pub fn advance(&self, delta: Duration) -> DateTime<Utc> {
        let mut guard = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard += delta;
        *guard
    }

    /// Sets the virtual clock to an exact timestamp.
    pub fn set(&self, ts: DateTime<Utc>) {
        let mut guard = self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = ts;
    }
}

impl Clock for VirtualClock {
    fn now(&self) -> DateTime<Utc> {
        *self
            .current
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// System-time clock adapter for local dev tools when no DB clock is attached.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}
