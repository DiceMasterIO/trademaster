//! Loading the risk engine's thresholds from a JSON file.

use anyhow::{Context, Result, bail};
use clap::Args;
use serde_json::Value;
use std::path::{Path, PathBuf};
use trademaster_risk::RiskConfig;

/// `--risk-config` of the commands that run the risk engine.
#[derive(Debug, Args)]
pub(crate) struct RiskConfigArg {
    /// JSON file of risk thresholds (`RiskConfig` field names). Fields left out keep their
    /// default; unknown keys and unusable values are refused.
    #[arg(long, env = "TRADEMASTER_RISK_CONFIG")]
    risk_config: Option<PathBuf>,
}

impl RiskConfigArg {
    /// The configuration of the file, or `None` without one.
    pub(crate) fn load(&self) -> Result<Option<RiskConfig>> {
        self.risk_config
            .as_deref()
            .map(|path| {
                parse(path).with_context(|| format!("invalid risk config `{}`", path.display()))
            })
            .transpose()
    }

    /// Like [`Self::load`], falling back to the defaults and saying so on stderr.
    pub(crate) fn load_or_default(&self) -> Result<RiskConfig> {
        Ok(self.load()?.unwrap_or_else(|| {
            eprintln!("note: using the default risk thresholds (no --risk-config)");
            RiskConfig::default()
        }))
    }
}

fn parse(path: &Path) -> Result<RiskConfig> {
    let text = std::fs::read_to_string(path)?;
    let value: Value = serde_json::from_str(&text)?;
    // Deserialization would also take a list of values in field order.
    let overrides = value.get("currency_overrides").and_then(Value::as_object);
    if !value.is_object() || overrides.is_some_and(|o| o.values().any(|v| !v.is_object())) {
        bail!("expected a JSON object, also for each currency override");
    }
    let config: RiskConfig = serde_json::from_str(&text)?;
    config.validate()?;
    Ok(config)
}
