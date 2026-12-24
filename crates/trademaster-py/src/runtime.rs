//! The Tokio runtime behind `PgEconomy`: bound to the process that made it, and waited on in
//! slices so that signals are handled while a database call blocks.

use crate::errors::{internal, invalid, map_err};
use pyo3::exceptions::PyKeyboardInterrupt;
use pyo3::prelude::*;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::{Builder, Handle, Runtime};
use trademaster_domain::Result as DomainResult;
use trademaster_pg::PgEconomy;

/// How long a call blocks between two checks for signals.
const SIGNAL_SLICE: Duration = Duration::from_millis(100);

const UNKNOWN_OUTCOME: &str = "interrupted while waiting for the database: the operation still \
                               runs to completion, so its outcome is unknown; retry with the \
                               same idempotency key";

/// A runtime, usable only in the process that created it.
///
/// A forked child inherits the handles but none of the threads: any call, and even dropping
/// them, would hang. There they are refused, and leaked instead of dropped.
pub struct ProcessRuntime {
    /// `None` only while being dismantled.
    runtime: Option<Runtime>,
    /// Keeps the connection pool referenced, so that a child never drops it either.
    economy: Option<PgEconomy>,
    pid: u32,
}

impl ProcessRuntime {
    fn start() -> PyResult<Runtime> {
        Builder::new_multi_thread()
            .enable_all()
            .thread_name("trademaster-py-rt")
            .build()
            .map_err(|e| internal(format!("failed to start Tokio runtime: {e}")))
    }

    fn new(runtime: Runtime, economy: Option<PgEconomy>) -> Arc<Self> {
        Arc::new(Self {
            runtime: Some(runtime),
            economy,
            pid: std::process::id(),
        })
    }

    /// Connects on a new runtime.
    pub fn connect<F, Fut>(py: Python<'_>, connect: F) -> PyResult<(Arc<Self>, PgEconomy)>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = DomainResult<PgEconomy>> + Send + 'static,
    {
        let connecting = Self::new(Self::start()?, None);
        let economy = connecting.run(py, connect)?;
        let runtime = Arc::into_inner(connecting)
            .and_then(|mut spent| spent.runtime.take())
            .ok_or_else(|| internal("runtime still in use after connecting"))?;
        Ok((Self::new(runtime, Some(economy.clone())), economy))
    }

    /// Fails in a process other than the one that connected.
    pub fn check_process(&self) -> PyResult<()> {
        if self.pid == std::process::id() {
            Ok(())
        } else {
            Err(invalid(
                "economy",
                "PgEconomy cannot be used across fork(): connect after forking",
            ))
        }
    }

    /// Runs the future to completion with the thread detached from Python.
    ///
    /// The future is driven on the calling thread, so a `context_tags` resolver runs there.
    /// If a signal handler raises, the future moves to the runtime's workers and finishes
    /// there: every transaction then commits or rolls back as usual.
    pub fn run<T, F, Fut>(&self, py: Python<'_>, make_fut: F) -> PyResult<T>
    where
        T: Send + 'static,
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = DomainResult<T>> + Send + 'static,
    {
        self.check_process()?;
        if Handle::try_current().is_ok() {
            return Err(invalid(
                "context_tags",
                "a resolver cannot call into PgEconomy or RiskEngine",
            ));
        }
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| internal("runtime is shut down"))?;
        let mut future = Box::pin(make_fut());
        loop {
            let slice = py.detach(|| {
                runtime.block_on(async { tokio::time::timeout(SIGNAL_SLICE, &mut future).await })
            });
            if let Ok(result) = slice {
                return result.map_err(map_err);
            }
            if let Err(interrupt) = py.check_signals() {
                drop(runtime.spawn(future));
                return Err(explain(py, interrupt));
            }
        }
    }
}

/// Says on the exception raised by a signal handler that the outcome is unknown.
fn explain(py: Python<'_>, interrupt: PyErr) -> PyErr {
    let value = interrupt.value(py);
    let bare = interrupt.is_instance_of::<PyKeyboardInterrupt>(py)
        && value
            .getattr("args")
            .and_then(|args| args.len())
            .is_ok_and(|len| len == 0);
    // Failing to annotate must not replace the interrupt itself.
    let _ = if bare {
        value.setattr("args", (UNKNOWN_OUTCOME,))
    } else {
        value.call_method1("add_note", (UNKNOWN_OUTCOME,)).map(drop)
    };
    interrupt
}

impl Drop for ProcessRuntime {
    fn drop(&mut self) {
        if self.pid != std::process::id() {
            std::mem::forget(self.economy.take());
            std::mem::forget(self.runtime.take());
        } else if let Some(runtime) = self.runtime.take() {
            // Does not wait for an interrupted operation still in flight.
            runtime.shutdown_background();
        }
    }
}
