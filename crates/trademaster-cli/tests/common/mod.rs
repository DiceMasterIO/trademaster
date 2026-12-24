//! Shared setup for the process-level CLI tests.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use serde_json::Value;
use std::process::{Command, Output};
use trademaster_domain::{
    AccountId, AdminContext, CurrencyBucket, CurrencyId, IdempotencyKey, OperatorId, RealmId,
};
use trademaster_pg::{PgConfig, PgEconomy};

/// `DATABASE_URL`, or `None` to skip outside CI.
pub fn database_url() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            assert!(
                std::env::var("CI").is_err(),
                "DATABASE_URL must be set when running in CI so CLI E2E tests never skip"
            );
            None
        }
    }
}

/// The binary with trace logging on, so a log line on stdout breaks JSON parsing.
pub fn command(database_url: &str, schema: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_trademaster-cli"));
    command
        .env("RUST_LOG", "trace")
        .args(["--database-url", database_url, "--schema", schema])
        .args(args);
    command
}

pub fn run_cli(database_url: &str, schema: &str, args: &[&str]) -> Output {
    command(database_url, schema, args)
        .output()
        .expect("failed to spawn trademaster-cli")
}

pub fn stderr_of(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).to_string()
}

/// Asserts success and that stdout is one JSON document.
pub fn stdout_json(out: &Output) -> Value {
    assert!(out.status.success(), "{}", stderr_of(out));
    serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "stdout is not JSON ({e}):\n{}",
            String::from_utf8_lossy(&out.stdout)
        )
    })
}

pub fn gold() -> CurrencyId {
    CurrencyId::new("gold").unwrap()
}

/// A freshly migrated schema.
pub struct Db {
    pub url: String,
    pub schema: String,
    pub econ: PgEconomy,
}

impl Db {
    pub async fn create(prefix: &str) -> Option<Self> {
        let url = database_url()?;
        let raw = uuid::Uuid::new_v4().simple().to_string();
        let schema = format!("{prefix}_{}", &raw[..12]);
        let econ = PgEconomy::connect(&url, PgConfig::with_schema(&schema))
            .await
            .unwrap();
        econ.migrate().await.unwrap();
        Some(Self { url, schema, econ })
    }

    pub fn command(&self, args: &[&str]) -> Command {
        command(&self.url, &self.schema, args)
    }

    pub fn run(&self, args: &[&str]) -> Output {
        run_cli(&self.url, &self.schema, args)
    }

    pub async fn grant(&self, account: &str, amount: i64, key: &str) {
        self.econ
            .admin()
            .grant_currency(
                &AdminContext::new(OperatorId::new("seed").unwrap(), "seed").unwrap(),
                &RealmId::new("eu").unwrap(),
                &AccountId::new(account).unwrap(),
                None,
                &gold(),
                CurrencyBucket::Free,
                None,
                amount,
                &IdempotencyKey::new(key).unwrap(),
            )
            .await
            .unwrap();
    }

    pub async fn drop_schema(&self) {
        let schema = &self.schema;
        trademaster_pg::stmt::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(self.econ.pool())
            .await
            .unwrap();
    }
}
