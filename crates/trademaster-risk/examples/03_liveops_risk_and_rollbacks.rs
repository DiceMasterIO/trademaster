//! Example 03: Async Anti-RMT Risk Engine, LiveOps 3-mode Rollback, IAP Chargeback, and GDPR Erasure.
//!
//! Run against PostgreSQL 18:
//! ```bash
//! DATABASE_URL=postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster \
//!   cargo run -p trademaster-risk --example 03_liveops_risk_and_rollbacks
//! ```

use chrono::{Duration, Utc};
use serde_json::json;
use std::error::Error;
use trademaster_domain::{
    AccountId, AdminContext, BindingPolicy, ContainerId, CurrencyBucket, CurrencyId,
    IdempotencyKey, OperatorId, PostAuctionRequest, ProviderTxId, RealmId, RollbackMode,
    SpendPriority, TemplateId,
};
use trademaster_pg::{PgConfig, PgEconomy};
use trademaster_risk::{RiskConfig, RiskEngine, RiskFlagStatus};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("Set DATABASE_URL to run this example.");
        return Ok(());
    };

    let raw = uuid::Uuid::new_v4().simple().to_string();
    let schema = format!("tm_ex3_{}", &raw[..8]);
    let econ = PgEconomy::connect(&database_url, PgConfig::with_schema(&schema)).await?;
    econ.migrate().await?;

    let realm = RealmId::new("liveops-realm")?;
    let gold = CurrencyId::new("gold")?;
    let gems = CurrencyId::new("gems")?;
    let bag = ContainerId::new("backpack")?;
    let tpl = TemplateId::new("linen_cloth")?;
    let gm = AdminContext::new(OperatorId::new("gm_trust_safety")?, "liveops_example")?;

    let seller = AccountId::new("rmt_seller")?;
    let buyer = AccountId::new("rmt_buyer")?;

    let legit = AccountId::new("honest_crafter")?;
    for (acct, amt) in [(&seller, 500), (&buyer, 100_000), (&legit, 500)] {
        econ.admin()
            .grant_currency(
                &gm,
                &realm,
                acct,
                None,
                &gold,
                CurrencyBucket::Free,
                None,
                amt,
                &IdempotencyKey::new(format!("ex3_g_{acct}"))?,
            )
            .await?;
    }

    // Three crafters list one each at 10g, plus 1 suspicious 50,000g listing of the exact same item!
    for i in 0..3 {
        let crafter = AccountId::new(format!("honest_crafter_{i}"))?;
        let cheap = econ
            .admin()
            .mint_item(
                &gm,
                &realm,
                &tpl,
                &crafter,
                None,
                &bag,
                1,
                BindingPolicy::Unbound,
                json!({}),
                &IdempotencyKey::new(format!("ex3_cheap_m_{i}"))?,
            )
            .await?;
        econ.player()
            .create_auction(
                &PostAuctionRequest {
                    realm_id: realm.clone(),
                    seller_account_id: crafter.clone(),
                    seller_character_id: None,
                    instance_id: cheap.instance_id,
                    valuation_bucket: Some("default".to_string()),
                    currency_id: gold.clone(),
                    starting_bid: 10,
                    min_increment: 1,
                    buyout_price: Some(10),
                    listing_deposit: 0,
                    deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                    tax_bps: 500,
                    extend_on_late_bid_secs: 0,
                    expires_at: Utc::now() + Duration::hours(2),
                },
                &IdempotencyKey::new(format!("ex3_cheap_p_{i}"))?,
            )
            .await?;
    }

    let rmt_item = econ
        .admin()
        .mint_item(
            &gm,
            &realm,
            &tpl,
            &seller,
            None,
            &bag,
            1,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("ex3_rmt_m")?,
        )
        .await?;
    let rmt_listing = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: seller.clone(),
                seller_character_id: None,
                instance_id: rmt_item.instance_id,
                valuation_bucket: Some("default".to_string()),
                currency_id: gold.clone(),
                starting_bid: 50_000,
                min_increment: 100,
                buyout_price: Some(50_000),
                listing_deposit: 0,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 500,
                extend_on_late_bid_secs: 0,
                expires_at: Utc::now() + Duration::hours(2),
            },
            &IdempotencyKey::new("ex3_rmt_p")?,
        )
        .await?;

    // Buyer skips the 3 x 10g listings and buys the 50,000g linen cloth!
    econ.player()
        .buyout_auction(
            &realm,
            rmt_listing.listing_id,
            &buyer,
            None,
            &bag,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("ex3_rmt_buy")?,
        )
        .await?;

    // 1. Run async RiskEngine off the hot path: detects AH_ORDERBOOK_SKIP and emits critical flag.
    let risk = RiskEngine::new(econ.clone(), RiskConfig::default());
    risk.refresh_baselines().await?;
    let flags = risk.poll_outbox("example_risk_worker", 200).await?;
    if let Some(flag) = flags.first() {
        risk.resolve_flag(&gm, &realm, flag.flag_id, RiskFlagStatus::Confirmed)
            .await?;
    }

    // 2. Patch-day baseline reset opens a discovery window so new metas don't false-positive.
    econ.admin()
        .reset_market_baseline(&gm, &realm, std::slice::from_ref(&tpl), Duration::hours(24))
        .await?;

    // 3. Demonstrate 3-mode Rollback (DryRun -> Compensating) on a direct currency transfer.
    let tx_res = econ
        .player()
        .transfer_currency(
            &realm,
            &buyer,
            None,
            &legit,
            None,
            &gold,
            250,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("ex3_tx")?,
        )
        .await?;
    let dry = econ
        .admin()
        .rollback_tx(
            &gm,
            &realm,
            tx_res.tx_id,
            RollbackMode::DryRun,
            &IdempotencyKey::new("ex3_rb_dry")?,
        )
        .await?;
    let comp = econ
        .admin()
        .rollback_tx(
            &gm,
            &realm,
            tx_res.tx_id,
            RollbackMode::Compensating,
            &IdempotencyKey::new("ex3_rb_comp")?,
        )
        .await?;

    // 4. IAP chargeback clawback + GDPR anonymization + checkpoints + zero-vacuum archival.
    let provider_tx = ProviderTxId::new("stripe_dispute_9001")?;
    econ.admin()
        .grant_currency_with_provider(
            &gm,
            &realm,
            &provider_tx,
            &buyer,
            None,
            &gems,
            CurrencyBucket::Paid,
            None,
            1_200,
            &IdempotencyKey::new("ex3_iap")?,
        )
        .await?;
    let clawback = econ
        .admin()
        .execute_chargeback_clawback(
            &gm,
            &realm,
            &provider_tx,
            true,
            &IdempotencyKey::new("ex3_cb")?,
        )
        .await?;
    let anon = econ.admin().anonymize_subject(&gm, &realm, &seller).await?;
    let checkpoints = econ.admin().write_balance_checkpoints().await?;
    let detached = econ.sweeper().detach_expired_partitions(90).await?;
    let inv = econ.admin().verify_invariants().await?;

    println!(
        "Risk flags={} | Rollback dry_exec={} comp_exec={} | Chargeback={} | Anonymized subject={} | Checkpoints={} | Detached={} | Violations={}",
        flags.len(),
        dry.executed,
        comp.executed,
        clawback.clawed_back_amount,
        anon.subject_id,
        checkpoints.len(),
        detached.len(),
        inv.violations.len()
    );

    sqlx::raw_sql(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await?;
    Ok(())
}
