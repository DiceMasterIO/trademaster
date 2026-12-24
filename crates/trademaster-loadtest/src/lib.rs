//! Simulated players, game server processes, faults, and the audit that checks them.
//!
//! The load test (`docs/load-testing.md`) and the demo (`docs/demo.md`) are built from these.

#![allow(missing_docs)] // Not published; the items that need explaining have it.

pub mod audit;
pub mod coordinator;
pub mod database;
pub mod journal;
pub mod ops;
pub mod pod;
pub mod proxy;
pub mod report;
