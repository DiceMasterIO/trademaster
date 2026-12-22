//! Configuration limits and partial template rule changes in the reference engine.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use chrono::{Duration, Utc};
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::{
    AdminContext, BindingPolicy, EconomyError, OperatorId, RealmId, TemplateId, TemplateRulePatch,
    VirtualClock,
};

fn field_of(err: EconomyError) -> String {
    match err {
        EconomyError::InvalidInput { field, .. } => field,
        other => panic!("expected InvalidInput, got {other}"),
    }
}

#[test]
fn memory_config_rejects_values_the_engine_cannot_honour() {
    type Spoil = fn(&mut MemoryConfig);
    let broken: [(&str, Spoil); 9] = [
        ("max_open_trades_per_character", |c| {
            c.max_open_trades_per_character = -5;
        }),
        ("max_active_listings_per_account", |c| {
            c.max_active_listings_per_account = 0;
        }),
        ("idempotency_ttl", |c| {
            c.idempotency_ttl = Duration::seconds(-1)
        }),
        ("prepared_token_ttl", |c| {
            c.prepared_token_ttl = Duration::zero()
        }),
        ("max_trade_ttl", |c| c.max_trade_ttl = Duration::zero()),
        ("max_auction_duration", |c| {
            c.max_auction_duration = Duration::days(36_501);
        }),
        ("auction_payout_review_window", |c| {
            c.auction_payout_review_window = Duration::seconds(-1);
        }),
        ("payout_screening.min_price_ratio_bps", |c| {
            c.payout_screening.min_price_ratio_bps = 9_999;
        }),
        ("payout_screening.hold_secs", |c| {
            c.payout_screening.hold_secs = 0
        }),
    ];
    MemoryConfig::default().validate().unwrap();
    for (field, spoil) in broken {
        let mut cfg = MemoryConfig::default();
        spoil(&mut cfg);
        assert_eq!(field_of(cfg.validate().unwrap_err()), field);
    }
}

#[test]
fn patching_a_template_rule_keeps_the_fields_it_does_not_name() {
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let mut engine = MemoryEngine::new(clock, MemoryConfig::default());
    let ctx = AdminContext::new(OperatorId::new("gm").unwrap(), "patch").unwrap();
    let realm = RealmId::new("r").unwrap();
    let template = TemplateId::new("sword").unwrap();
    let patch = |engine: &mut MemoryEngine, patch| {
        engine
            .admin()
            .patch_template_rule(&ctx, &realm, &template, patch)
    };
    let freeze = TemplateRulePatch {
        frozen: Some(true),
        ..Default::default()
    };

    assert_eq!(
        field_of(patch(&mut engine, freeze).unwrap_err()),
        "patch",
        "a new rule needs every field"
    );
    patch(
        &mut engine,
        TemplateRulePatch {
            max_stack_size: Some(1),
            binding_policy: Some(BindingPolicy::CharacterBound),
            retired: Some(true),
            frozen: Some(false),
        },
    )
    .unwrap();
    let rule = patch(&mut engine, freeze).unwrap();
    assert_eq!(rule.max_stack_size, 1);
    assert_eq!(rule.binding_policy, BindingPolicy::CharacterBound);
    assert!(rule.retired);
    assert!(rule.frozen);

    let empty = patch(&mut engine, TemplateRulePatch::default());
    assert_eq!(field_of(empty.unwrap_err()), "patch");
    let zero = TemplateRulePatch {
        max_stack_size: Some(0),
        ..Default::default()
    };
    assert_eq!(
        field_of(patch(&mut engine, zero).unwrap_err()),
        "max_stack_size"
    );
}
