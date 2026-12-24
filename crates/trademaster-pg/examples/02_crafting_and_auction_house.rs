//! Example 02: Atomic multi-stack crafting + Escrow-backed Auction House with CQRS search.
//!
//! Run against PostgreSQL 18:
//! ```bash
//! DATABASE_URL=postgres://trademaster:trademaster_dev_password@127.0.0.1:5439/trademaster \
//!   cargo run -p trademaster-pg --example 02_crafting_and_auction_house
//! ```

use chrono::{Duration, Utc};
use serde_json::json;
use std::error::Error;
use trademaster_domain::{
    AccountId, AdminContext, AuctionSearchFilter, BindingPolicy, ContainerId, CraftCatalyst,
    CraftCurrencyFee, CraftItemInput, CraftOutputSpec, CraftRequest, CurrencyBucket, CurrencyId,
    IdempotencyKey, OperatorId, PostAuctionRequest, RealmId, SpendPriority, TemplateId,
};
use trademaster_pg::{PgConfig, PgEconomy};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let Ok(database_url) = std::env::var("DATABASE_URL") else {
        eprintln!("Set DATABASE_URL to run this example.");
        return Ok(());
    };

    let raw = uuid::Uuid::new_v4().simple().to_string();
    let schema = format!("tm_ex2_{}", &raw[..8]);
    let econ = PgEconomy::connect(&database_url, PgConfig::with_schema(&schema)).await?;
    econ.migrate().await?;

    let realm = RealmId::new("us-east-1")?;
    let smith = AccountId::new("blacksmith")?;
    let bidder = AccountId::new("bidder_one")?;
    let buyer = AccountId::new("whale_buyer")?;
    let gold = CurrencyId::new("gold")?;
    let bag = ContainerId::new("backpack")?;
    let gm = AdminContext::new(OperatorId::new("gm_events")?, "example_seed")?;

    for (acct, amt) in [(&smith, 500), (&bidder, 2_000), (&buyer, 5_000)] {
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
                &IdempotencyKey::new(format!("ex2_seed_{acct}"))?,
            )
            .await?;
    }

    // Mint two separate ore stacks + a non-consumed hammer catalyst.
    let ore_a = econ
        .admin()
        .mint_item(
            &gm,
            &realm,
            &TemplateId::new("mithril_ore")?,
            &smith,
            None,
            &bag,
            12,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("ex2_ore_a")?,
        )
        .await?;
    let ore_b = econ
        .admin()
        .mint_item(
            &gm,
            &realm,
            &TemplateId::new("mithril_ore")?,
            &smith,
            None,
            &bag,
            15,
            BindingPolicy::Unbound,
            json!({}),
            &IdempotencyKey::new("ex2_ore_b")?,
        )
        .await?;
    let hammer = econ
        .admin()
        .mint_item(
            &gm,
            &realm,
            &TemplateId::new("runed_hammer")?,
            &smith,
            None,
            &bag,
            1,
            BindingPolicy::AccountBound,
            json!({ "durability": 100 }),
            &IdempotencyKey::new("ex2_hammer")?,
        )
        .await?;

    // 1. Atomic craft consuming 20 ore across 2 stacks + verifying catalyst + burning 100g fee.
    let crafted = econ
        .player()
        .craft(
            &CraftRequest {
                realm_id: realm.clone(),
                account_id: smith.clone(),
                character_id: None,
                recipe_id: "forge_mithril_blade".to_string(),
                inputs: vec![CraftItemInput {
                    template_id: TemplateId::new("mithril_ore")?,
                    instance_ids: vec![ore_a.instance_id, ore_b.instance_id],
                    total_quantity: 20,
                }],
                catalysts: vec![CraftCatalyst {
                    instance_id: hammer.instance_id,
                    required_template_id: TemplateId::new("runed_hammer")?,
                }],
                currency_fees: vec![CraftCurrencyFee {
                    currency_id: gold.clone(),
                    amount: 100,
                    priority: SpendPriority::SoonestExpiringFirst,
                }],
                outputs: vec![CraftOutputSpec {
                    template_id: TemplateId::new("mithril_blade")?,
                    container_id: bag.clone(),
                    quantity: 1,
                    binding_policy: BindingPolicy::Unbound,
                    metadata: json!({ "rarity": "epic", "bonus_dps": 42 }),
                }],
                rng_seed: Some("craft_roll_v1_42".to_string()),
            },
            &IdempotencyKey::new("ex2_craft_1")?,
        )
        .await?;
    let blade = &crafted.minted_outputs[0];

    // 2. Post crafted blade on Escrow-Backed Auction House with 5% tax & soft-close protection.
    let listing = econ
        .player()
        .create_auction(
            &PostAuctionRequest {
                realm_id: realm.clone(),
                seller_account_id: smith.clone(),
                seller_character_id: None,
                instance_id: blade.instance_id,
                valuation_bucket: Some("epic".to_string()),
                currency_id: gold.clone(),
                starting_bid: 500,
                min_increment: 50,
                buyout_price: Some(1_200),
                listing_deposit: 25,
                deposit_spend_priority: SpendPriority::SoonestExpiringFirst,
                tax_bps: 500,
                extend_on_late_bid_secs: 300,
                expires_at: Utc::now() + Duration::hours(2),
            },
            &IdempotencyKey::new("ex2_ah_post")?,
        )
        .await?;

    // 3. Query CQRS search projection (zero row locks on hot auction table!).
    let results = econ
        .player()
        .search_auctions(&AuctionSearchFilter {
            realm_id: realm.clone(),
            template_id: Some(TemplateId::new("mithril_blade")?),
            valuation_bucket: Some("epic".to_string()),
            currency_id: Some(gold.clone()),
            max_buyout_price: Some(1_500),
            metadata_contains: Some(json!({ "rarity": "epic" })),
            limit: 20,
            after: None,
        })
        .await?;

    // 4. Bid -> Buyout -> Replay forensic `debug_listing` timeline.
    econ.player()
        .place_bid(
            &realm,
            listing.listing_id,
            &bidder,
            None,
            &bag,
            600,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("ex2_bid_1")?,
        )
        .await?;
    let settled = econ
        .player()
        .buyout_auction(
            &realm,
            listing.listing_id,
            &buyer,
            None,
            &bag,
            SpendPriority::SoonestExpiringFirst,
            &IdempotencyKey::new("ex2_buyout_1")?,
        )
        .await?;

    let history = econ
        .debug()
        .debug_listing(&realm, listing.listing_id, None, 50)
        .await?;
    let inv = econ.admin().verify_invariants().await?;

    println!(
        "CQRS hits={} | Sold listing {} for net={} tax={} | debug_listing entries={} | violations={}",
        results.len(),
        settled.listing.listing_id,
        settled.seller_net_payout,
        settled.tax_burned,
        history.items.len(),
        inv.violations.len()
    );

    sqlx::raw_sql(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(econ.pool())
        .await?;
    Ok(())
}
