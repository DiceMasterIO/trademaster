//! Tests of the pure domain rules, including arithmetic at the limits of time and money.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use chrono::{DateTime, Duration, Utc};
use common::*;
use proptest::prelude::*;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::sync::Arc;
use trademaster_domain::memory::{MemoryConfig, MemoryEngine};
use trademaster_domain::*;
use uuid::Uuid;

fn account(
    key: &str,
    bucket: CurrencyBucket,
    expires_at: Option<DateTime<Utc>>,
    balance: i64,
) -> CurrencyAccount {
    CurrencyAccount {
        account_key: key.to_string(),
        realm_id: realm(),
        account_id: acct("subject"),
        character_id: None,
        currency_id: gold(),
        bucket,
        expires_at,
        balance,
        allow_negative: balance < 0,
        version: 1,
    }
}

fn leg(key: &str, bucket: CurrencyBucket, expires_at: Option<DateTime<Utc>>) -> EscrowCurrencyLeg {
    EscrowCurrencyLeg {
        source_account_key: key.to_string(),
        bucket,
        expires_at,
        amount: 100,
    }
}

fn nested(levels: usize) -> Value {
    (0..levels).fold(json!(1), |inner, i| {
        if i % 2 == 0 {
            json!([inner])
        } else {
            json!({ "k": inner })
        }
    })
}

#[test]
fn metadata_may_nest_64_containers_but_not_65() {
    validate_metadata("metadata", &nested(64)).unwrap();
    assert_invalid(validate_metadata("metadata", &nested(65)), "metadata");
}

#[test]
fn request_inputs_reject_unknown_fields_and_results_do_not() {
    let w = World::new();
    let request = w.auction_request("s", InstanceId::deterministic(t0(), 1), 5, Some(9));
    let mut raw = serde_json::to_value(&request).unwrap();
    serde_json::from_value::<PostAuctionRequest>(raw.clone()).unwrap();
    raw["buyout_prise"] = json!(9);
    let err = serde_json::from_value::<PostAuctionRequest>(raw).unwrap_err();
    assert!(err.to_string().contains("buyout_prise"));

    let output = json!({
        "template_id": "x", "quantity": 1, "binding_policy": "unbound",
        "container_id": "bag", "metadata": {}
    });
    let craft = json!({
        "realm_id": "eu", "account_id": "p", "character_id": null, "recipe_id": "r",
        "inputs": [], "catalysts": [], "currency_fees": [], "outputs": [output], "rng_seed": null
    });
    serde_json::from_value::<CraftRequest>(craft.clone()).unwrap();
    let mut top = craft.clone();
    top["seed"] = json!("x");
    assert!(serde_json::from_value::<CraftRequest>(top).is_err());
    let mut inner = craft;
    inner["outputs"][0]["qty"] = json!(2);
    assert!(serde_json::from_value::<CraftRequest>(inner).is_err());

    let filter: AuctionSearchFilter = serde_json::from_value(json!({ "realm_id": "eu" })).unwrap();
    assert_eq!(filter.effective_limit(), 50);
    assert!(filter.after.is_none());
    assert!(
        serde_json::from_value::<AuctionSearchFilter>(json!({ "realm_id": "eu", "limits": 5 }))
            .is_err()
    );

    // Stored rows stay readable in both directions across an upgrade.
    let mut side = serde_json::to_value(TradeSide::new(acct("a"), None, bag())).unwrap();
    side.as_object_mut().unwrap().remove("engaged");
    side["from_the_future"] = json!(1);
    assert!(!serde_json::from_value::<TradeSide>(side).unwrap().engaged);
}

#[test]
fn search_limit_is_clamped() {
    let mut filter = AuctionSearchFilter::new(realm());
    filter.limit = 0;
    assert_eq!(filter.effective_limit(), 1);
    filter.limit = 10_000;
    assert_eq!(filter.effective_limit(), 200);
}

#[test]
fn escrow_only_uses_buckets_that_outlive_the_deadline() {
    let deadline = t0() + Duration::hours(1);
    let accounts = [
        account(
            "early",
            CurrencyBucket::PromoExpiring,
            Some(deadline - Duration::seconds(1)),
            100,
        ),
        account("exact", CurrencyBucket::PromoExpiring, Some(deadline), 100),
        account(
            "late",
            CurrencyBucket::PromoExpiring,
            Some(deadline + Duration::seconds(1)),
            100,
        ),
        account("free", CurrencyBucket::Free, None, 100),
    ];
    let plan = |amount, must_outlive| {
        plan_spend_split_outliving(
            &accounts,
            &acct("p"),
            &gold(),
            amount,
            SpendPriority::SoonestExpiringFirst,
            t0(),
            must_outlive,
        )
    };
    let keys: Vec<String> = plan(200, Some(deadline))
        .unwrap()
        .into_iter()
        .map(|l| l.source_account_key)
        .collect();
    assert_eq!(keys, ["late", "free"]);
    assert_eq!(
        plan(201, Some(deadline)).unwrap_err(),
        EconomyError::InsufficientFunds {
            account_id: "p".to_string(),
            currency_id: "gold".to_string(),
            required: 201,
            available: 200
        }
    );
    assert_eq!(plan(400, None).unwrap().len(), 4);
}

#[test]
fn lowering_an_offer_refunds_in_reverse_spend_order_whatever_the_storage_order() {
    let promo = leg(
        "a-promo",
        CurrencyBucket::PromoExpiring,
        Some(t0() + Duration::hours(1)),
    );
    let free = leg("m-free", CurrencyBucket::Free, None);
    let paid = leg("b-paid", CurrencyBucket::Paid, None);
    for (priority, expected) in [
        (
            SpendPriority::SoonestExpiringFirst,
            ["b-paid", "m-free", "a-promo"],
        ),
        (
            SpendPriority::FreeBeforePaid,
            ["b-paid", "m-free", "a-promo"],
        ),
        (
            SpendPriority::PaidBeforeFree,
            ["m-free", "a-promo", "b-paid"],
        ),
    ] {
        for mut stored in [
            vec![promo.clone(), free.clone(), paid.clone()],
            vec![paid.clone(), promo.clone(), free.clone()],
            vec![free.clone(), paid.clone(), promo.clone()],
        ] {
            let refunded = take_refund_legs_by_priority(&mut stored, 250, priority).unwrap();
            let keys: Vec<_> = refunded
                .iter()
                .map(|l| l.source_account_key.as_str())
                .collect();
            assert_eq!(keys, expected);
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0].source_account_key, expected[2]);
            assert_eq!(stored[0].amount, 50);
        }
    }
    let mut short = vec![paid];
    assert!(take_refund_legs_by_priority(&mut short, 101, SpendPriority::default()).is_err());
    assert_eq!(short[0].amount, 100);
}

#[test]
fn proceeds_keep_the_lifetime_their_money_had_left() {
    let at = |hours: i64| t0() + Duration::hours(hours);
    let expiry = |expires: i64, deadline, settled, credited| {
        let times = SettlementTimes {
            deadline: at(deadline),
            settled_at: at(settled),
            credited_at: at(credited),
        };
        assert_eq!(proceeds_expiry(None, &times), None);
        let end = proceeds_expiry(Some(at(expires)), &times).unwrap();
        assert!(end > at(credited), "never worthless on arrival");
        end
    };
    // In time, or a buyout before the deadline: unchanged.
    assert_eq!(expiry(9, 5, 5, 5), at(9));
    assert_eq!(expiry(3, 5, 2, 2), at(3));
    // Held: the clock stands still between sale and release.
    assert_eq!(expiry(9, 5, 5, 29), at(33));
    assert_eq!(expiry(6, 5, 5, 29), at(30));
    // Settled after the money expired: what was left at the deadline, at least an hour.
    assert_eq!(expiry(9, 5, 20, 20), at(24));
    assert_eq!(expiry(5, 5, 20, 20), at(21));
    assert_eq!(expiry(2, 5, 20, 20), at(21), "deadline moved by a pause");
    // Both.
    assert_eq!(expiry(9, 5, 20, 40), at(44));
}

#[test]
fn order_book_skip_needs_enough_cheaper_listings_and_the_ratio() {
    let rule = PayoutScreening::default();
    let hit = |price, competing: &[i64], appraised| {
        let book = OrderBookSnapshot::new(price, competing.iter().copied().enumerate());
        rule.is_order_book_skip(price, &book, appraised)
    };
    assert!(hit(500, &[100, 100, 100], None));
    assert!(!hit(499, &[100, 100, 100], None));
    assert!(!hit(500, &[100, 100], None));
    assert!(!hit(500, &[100, 100, 500], None));
    assert!(hit(500, &[100, 499, 499], None));
    assert!(!hit(500, &[100, 100, 100], Some(400)));
    assert!(hit(500, &[100, 100, 100], Some(100)));
    assert!(hit(500, &[100, 100, 100], Some(0)));
    assert!(hit(i64::MAX, &[1, 1, 1], None));
    let crowded = OrderBookSnapshot::new(500, [("a", 90), ("a", 100), ("b", 100), ("b", 600)]);
    assert_eq!(crowded.cheaper_listings, 2, "each seller counts once");
    assert_eq!(crowded.lowest_unit_price, Some(90));
    let off = PayoutScreening {
        enabled: false,
        ..rule
    };
    assert!(!off.is_order_book_skip(
        500,
        &OrderBookSnapshot::new(500, [(1, 1), (2, 1), (3, 1)]),
        None
    ));
}

#[test]
fn payout_hold_is_the_latest_of_all_reasons() {
    let now = t0();
    let (hour, day) = (Duration::hours(1), Duration::hours(24));
    let none = Duration::zero();
    assert_eq!(payout_hold_deadline(now, None, none, None), None);
    assert_eq!(
        payout_hold_deadline(now, Some(now - hour), none, None),
        None
    );
    assert_eq!(
        payout_hold_deadline(now, Some(now + hour), none, Some(day)),
        Some(now + day)
    );
    assert_eq!(
        payout_hold_deadline(now, Some(now + day * 2), hour, Some(day)),
        Some(now + day * 2)
    );
    assert_eq!(
        payout_hold_deadline(now, None, hour, None),
        Some(now + hour)
    );
    assert_eq!(
        payout_hold_deadline(now, None, Duration::MAX, None),
        Some(DateTime::<Utc>::MAX_UTC)
    );
}

#[test]
fn event_types_round_trip_and_all_is_complete() {
    let mut names = BTreeSet::new();
    for &event in EventType::ALL {
        assert_eq!(event.as_str().parse::<EventType>().unwrap(), event);
        assert!(names.insert(event.as_str()));
    }
    // RiskFlagResolved is declared last, so its discriminant counts all variants before it.
    assert_eq!(
        EventType::ALL.len(),
        EventType::RiskFlagResolved as usize + 1
    );
    let reversible: Vec<_> = EventType::ALL
        .iter()
        .filter(|e| e.is_reversible())
        .map(|e| e.as_str())
        .collect();
    assert_eq!(
        reversible,
        [
            "ItemMinted",
            "ItemMovedContainer",
            "CurrencyGranted",
            "CurrencyTransferred",
            "TradeCommitted",
            "ItemCrafted",
            "AuctionBuyout",
            "AuctionExpired"
        ]
    );
}

#[test]
fn bind_on_equip_decisions() {
    let mut w = World::new();
    let id = w.mint_with("p", None, "ring", 1, BindingPolicy::BindOnEquip, json!({}));
    let base = w.engine.items()[&id].clone();
    let with = |policy, character: Option<&str>| ItemInstance {
        binding_policy: policy,
        character_id: character.map(ch),
        ..base.clone()
    };
    let decide = |item: &ItemInstance| validate_bind_on_equip(item, &ch("knight"), None);
    use BindingPolicy::*;
    assert!(decide(&with(BindOnEquip, None)).unwrap());
    assert!(decide(&with(BindOnEquip, Some("knight"))).unwrap());
    assert!(!decide(&with(CharacterBound, Some("knight"))).unwrap());
    assert_eq!(
        decide(&with(CharacterBound, Some("mage")))
            .unwrap_err()
            .code(),
        "ItemBound"
    );
    assert_invalid(decide(&with(BindOnEquip, Some("mage"))), "character_id");
    assert_invalid(decide(&with(Unbound, None)), "binding_policy");
    assert_invalid(decide(&with(AccountBound, None)), "binding_policy");
    let rule = TemplateRule {
        realm_id: realm(),
        template_id: tpl("ring"),
        max_stack_size: 1,
        binding_policy: BindOnEquip,
        retired: false,
        frozen: false,
    };
    assert!(validate_bind_on_equip(&with(Unbound, None), &ch("knight"), Some(&rule)).unwrap());
}

#[test]
fn token_signature_covers_every_field_and_is_bound_to_type_and_key() {
    let signer = TokenSigner::new([7; TOKEN_KEY_LEN]);
    let mut token = PreparedTransferToken {
        token_id: PreparedTokenId::deterministic(t0(), 1),
        realm_id: realm(),
        instance_id: InstanceId::deterministic(t0(), 2),
        expected_version: 1,
        expected_from_account: acct("a"),
        to_account: acct("b"),
        to_character: None,
        to_container: bag(),
        issued_at: t0(),
        expires_at: t0() + Duration::seconds(30),
        signature: String::new(),
    };
    assert_invalid(signer.verify(&token), "token");
    signer.sign(&mut token).unwrap();
    signer.verify(&token).unwrap();
    assert_invalid(TokenSigner::new([8; 32]).verify(&token), "token");
    assert!(TokenSigner::from_slice(&[0; 31]).is_err());
    assert!(!format!("{signer:?}").contains('7'));

    let raw = serde_json::to_value(&token).unwrap();
    for (name, value) in raw.as_object().unwrap() {
        let mut changed = raw.clone();
        changed[name] = match value {
            Value::Null => json!("someone"),
            Value::Number(_) => json!(2),
            Value::String(s) if name == "signature" => {
                let flipped = if s.starts_with('0') { "1" } else { "0" };
                json!(format!("{flipped}{}", &s[1..]))
            }
            _ if name.ends_with("_at") => json!(t0() + Duration::days(9)),
            _ if name.ends_with("_id") && name != "realm_id" => {
                json!(InstanceId::deterministic(t0(), 99))
            }
            _ => json!("changed"),
        };
        let forged: PreparedTransferToken = serde_json::from_value(changed).unwrap();
        assert_ne!(forged, token, "{name}");
        assert_invalid(signer.verify(&forged), "token");
    }
}

#[test]
fn token_signature_survives_javascript_number_formatting() {
    let signer = TokenSigner::new([7; TOKEN_KEY_LEN]);
    let token = |metadata: Value| PreparedCraftToken {
        token_id: PreparedTokenId::deterministic(t0(), 1),
        request: CraftRequest {
            realm_id: realm(),
            account_id: acct("p"),
            character_id: None,
            recipe_id: "r".to_string(),
            inputs: vec![],
            catalysts: vec![],
            currency_fees: vec![],
            outputs: vec![CraftOutputSpec {
                template_id: tpl("x"),
                quantity: 1,
                binding_policy: BindingPolicy::Unbound,
                container_id: bag(),
                metadata,
            }],
            rng_seed: None,
        },
        item_versions: Default::default(),
        issued_at: t0(),
        expires_at: t0(),
        signature: String::new(),
    };
    let mut issued = token(json!({ "z": 1.0, "a": [0.1, -0.0, 3] }));
    signer.sign(&mut issued).unwrap();
    let mut returned = token(json!({ "a": [0.1, 0, 3.0], "z": 1 }));
    returned.signature = issued.signature;
    signer.verify(&returned).unwrap();
}

#[test]
fn legacy_craft_event_decodes_but_is_not_reversible() {
    let legacy = json!({
        "recipe_id": "r", "rng_seed": null, "consumed": [], "minted_outputs": [],
        "currency_postings": []
    });
    let plan = RollbackPlan::build(
        [RollbackSourceEvent {
            event_type: EventType::ItemCrafted,
            state_before: None,
            state_after: Some(&legacy),
        }],
        &[],
    );
    assert_eq!(plan.unsupported.len(), 1);
}

#[test]
fn legacy_grant_is_reversible_only_with_its_ledger_postings() {
    let after = json!({ "currency_id": "gold", "amount": 5 });
    let event = RollbackSourceEvent {
        event_type: EventType::CurrencyGranted,
        state_before: None,
        state_after: Some(&after),
    };
    assert!(!RollbackPlan::build([event], &[]).unsupported.is_empty());
    let original = |key: &str, delta| RollbackLeg {
        currency_id: gold(),
        posting: CurrencyPosting {
            account_key: key.to_string(),
            delta,
        },
        renews: None,
    };
    let ledger = [
        original("system:eu:mint:gold:0", -5),
        original("player:x", 5),
    ];
    let plan = RollbackPlan::build([event], &ledger);
    assert!(plan.unsupported.is_empty());
    let legs = plan.currency_legs(t0(), |_| SalePayoutState::Held).unwrap();
    assert_eq!(legs[1].posting.delta, -5);
}

#[test]
fn rollback_plan_refuses_unbalanced_or_escrow_legs() {
    let transfer = |postings: Value| json!({ "currency_id": "gold", "postings": postings });
    for after in [
        transfer(json!([{ "account_key": "player:a", "delta": 5 }])),
        transfer(json!([
            { "account_key": "escrow:eu:trade:x:gold", "delta": 5 },
            { "account_key": "player:a", "delta": -5 }
        ])),
    ] {
        let plan = RollbackPlan::build(
            [RollbackSourceEvent {
                event_type: EventType::CurrencyTransferred,
                state_before: None,
                state_after: Some(&after),
            }],
            &[],
        );
        assert!(plan.unsupported.is_empty());
        assert!(plan.currency_legs(t0(), |_| SalePayoutState::Held).is_err());
    }
}

#[test]
fn a_reversed_sale_returns_expiring_money_with_the_time_it_was_held() {
    let at = |hours: i64| t0() + Duration::hours(hours);
    let key = |hours: i64| {
        format!(
            "player:eu:x:_:gold:promo_expiring:{}",
            at(hours).timestamp_millis()
        )
    };
    let after = json!({
        "item_moves": [], "currency_id": "gold", "tax_burned": 0, "seller_net_payout": 30,
        "payout_escrow_key": "escrow:eu:auction_payout:l:gold",
        "seller_payout_legs": [{ "account_key": "player:eu:s:_:gold:free:none", "amount": 30 }],
        "buyer_payment_legs": [
            { "account_key": key(3), "amount": 10 },
            { "account_key": key(12), "amount": 15 },
            { "account_key": "player:eu:x:_:gold:free:none", "amount": 5 }
        ],
        "listing": {
            "listing_id": Uuid::nil(), "expires_at": at(2), "closed_at": at(5),
        },
    });
    let plan = RollbackPlan::build(
        [RollbackSourceEvent {
            event_type: EventType::AuctionExpired,
            state_before: None,
            state_after: Some(&after),
        }],
        &[],
    );
    assert_eq!(plan.unsupported, Vec::<String>::new());
    let credits = |state: SalePayoutState| -> Vec<(String, Option<String>)> {
        let legs = plan.currency_legs(at(20), |_| state.clone()).unwrap();
        let credits = legs.into_iter().filter(|l| l.posting.delta > 0);
        credits.map(|l| (l.posting.account_key, l.renews)).collect()
    };
    let free = "player:eu:x:_:gold:free:none".to_string();
    // Held: one hour left at the deadline of a sale settled late, and seven at the sale.
    assert_eq!(
        credits(SalePayoutState::Held),
        [
            (key(21), Some(key(3))),
            (key(27), Some(key(12))),
            (free.clone(), None)
        ]
    );
    // Paid out: the buckets it came from, with a warning about the expired ones.
    let paid = [(key(3), None), (key(12), None), (free, None)];
    assert_eq!(credits(SalePayoutState::PaidAtSale), paid);
    let legs = plan
        .currency_legs(at(11), |_| SalePayoutState::PaidAtSale)
        .unwrap();
    let warnings = expired_credit_warnings(&legs, at(11));
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].starts_with("10 go back to `") && warnings[0].contains(&key(3)));
}

fn any_time() -> impl Strategy<Value = DateTime<Utc>> {
    prop_oneof![
        Just(DateTime::<Utc>::MIN_UTC),
        Just(DateTime::<Utc>::MAX_UTC),
        Just(DateTime::<Utc>::UNIX_EPOCH),
        (
            DateTime::<Utc>::MIN_UTC.timestamp()..=DateTime::<Utc>::MAX_UTC.timestamp(),
            0u32..1_000_000_000
        )
            .prop_map(|(s, n)| DateTime::from_timestamp(s, n).unwrap()),
    ]
}

fn any_i64() -> impl Strategy<Value = i64> {
    prop_oneof![
        Just(i64::MIN),
        Just(i64::MAX),
        Just(0),
        Just(1),
        any::<i64>(),
        1i64..100_000
    ]
}

fn any_duration() -> impl Strategy<Value = Duration> {
    prop_oneof![
        Just(Duration::MIN),
        Just(Duration::MAX),
        any_i64().prop_map(|ms| Duration::try_milliseconds(ms).unwrap_or(Duration::MAX)),
    ]
}

fn any_id() -> impl Strategy<Value = String> {
    prop_oneof![
        "[:_%25A3F]{1,8}",
        "[a-z]{1,6}",
        Just("_".to_string()),
        Just("none".to_string())
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1_000))]

    #[test]
    fn player_keys_are_injective_and_parse_back(
        a in (any_id(), any_id(), prop::option::of(any_id()), any_id()),
        b in (any_id(), any_id(), prop::option::of(any_id()), any_id()),
        time in prop::option::of(any_time()),
    ) {
        type Parts = (String, String, Option<String>, String);
        let build = |(realm, owner, character, currency): &Parts| {
            player_currency_account_key(
                &RealmId::new(realm).unwrap(),
                owner,
                character.as_deref().map(ch).as_ref(),
                &cur(currency),
                CurrencyBucket::Paid,
                time,
            )
        };
        prop_assert_eq!(build(&a) == build(&b), a == b);
        let parsed = parse_player_currency_account_key(&build(&a)).unwrap();
        prop_assert_eq!(parsed.realm_id.as_str(), &a.0);
        prop_assert_eq!(&parsed.owner_key, &a.1);
        prop_assert_eq!(parsed.character_id.map(CharacterId::into_inner), a.2);
        prop_assert_eq!(parsed.currency_id.as_str(), &a.3);
        prop_assert_eq!(parsed.expires_at_ms, time.map(|t| t.timestamp_millis()));
    }

    #[test]
    fn spending_succeeds_exactly_up_to_the_spendable_balance(
        balances in prop::collection::vec((any_i64(), 0u8..3, prop::option::of(-10i64..10)), 0..6),
        amount in 1i64..=i64::MAX,
    ) {
        let accounts: Vec<_> = balances
            .iter()
            .enumerate()
            .map(|(i, (balance, bucket, hours))| {
                let bucket = [
                    CurrencyBucket::Paid,
                    CurrencyBucket::Free,
                    CurrencyBucket::PromoExpiring,
                ][usize::from(*bucket)];
                account(
                    &format!("k{i}"),
                    bucket,
                    hours.map(|h| t0() + Duration::hours(h)),
                    *balance,
                )
            })
            .collect();
        let spendable = wallet_spendable(&accounts, t0());
        let plan = |amount| {
            plan_spend_split(
                &accounts,
                &acct("p"),
                &gold(),
                amount,
                SpendPriority::default(),
                t0(),
            )
        };
        if spendable > 0 && spendable < i64::MAX {
            let total: i64 = plan(spendable).unwrap().iter().map(|l| l.amount).sum();
            prop_assert_eq!(total, spendable);
            prop_assert!(plan(spendable + 1).is_err());
        }
        prop_assert_eq!(plan(amount).is_ok(), amount <= spendable);
    }

    #[test]
    fn engine_never_panics_or_corrupts_state_at_extreme_times(
        now in any_time(),
        later in any_time(),
        ttl in any_duration(),
        window in any_i64(),
        amount in any_i64(),
        expires in any_time(),
        config_time in any_duration(),
    ) {
        let clock = Arc::new(VirtualClock::new(now));
        let mut engine = MemoryEngine::new(
            clock.clone(),
            MemoryConfig {
                idempotency_ttl: config_time,
                prepared_token_ttl: config_time,
                max_trade_ttl: ttl,
                max_auction_duration: Duration::MAX,
                auction_payout_review_window: config_time,
                ..MemoryConfig::default()
            },
        );
        let (r, a, b) = (realm(), acct("a"), acct("b"));
        for who in [&a, &b] {
            let _ = engine.admin().grant_currency(
                &gm(), &r, who, None, &gold(), CurrencyBucket::PromoExpiring, Some(expires), amount,
                &key(format!("g1{who}")),
            );
            let _ = engine.admin().grant_currency(
                &gm(), &r, who, None, &gold(), CurrencyBucket::Free, None, amount,
                &key(format!("g2{who}")),
            );
        }
        let item = engine
            .admin()
            .mint_item(
                &gm(), &r, tpl("x"), a.clone(), None, bag(), 1, BindingPolicy::Unbound, json!({}),
                &key("m"),
            )
            .unwrap();
        if let Ok(trade) = engine.player().open_trade(&r, &a, None, &b, None, ttl, &key("o")) {
            let _ = engine.player().set_trade_currency(
                &r, &b, trade.trade_id, &gold(), amount, SpendPriority::default(), &key("s"),
            );
        }
        let token = engine
            .player()
            .prepare_transfer_item(&r, &a, item.instance_id, &b, None, bag());
        let _ = engine.player().commit_prepared_transfer(&token.unwrap(), &key("t"));
        let owner = engine.items()[&item.instance_id].account_id.clone();
        let bidder = if owner == a { &b } else { &a };
        let listing = engine.player().create_auction(
            &PostAuctionRequest {
                realm_id: r.clone(),
                seller_account_id: owner.clone(),
                seller_character_id: None,
                instance_id: item.instance_id,
                valuation_bucket: None,
                currency_id: gold(),
                starting_bid: amount.saturating_div(2),
                min_increment: 1,
                buyout_price: Some(amount),
                listing_deposit: 1,
                deposit_spend_priority: SpendPriority::default(),
                tax_bps: 100,
                extend_on_late_bid_secs: window,
                expires_at: later,
            },
            &key("l"),
        );
        if let Ok(listing) = listing {
            for (i, bid) in [amount.saturating_div(2), amount].into_iter().enumerate() {
                let _ = engine.player().place_bid(
                    &r, listing.listing_id, bidder, None, bag(), bid, SpendPriority::default(),
                    &key(format!("b{i}")),
                );
            }
            let mut raw = listing;
            raw.extend_on_late_bid_secs = window;
            raw.maybe_extend_soft_close(later);
            raw.extend_for_pause(now, later);
        }
        engine.admin().set_auctions_paused(&gm(), &r, true);
        clock.set(later);
        engine.admin().set_auctions_paused(&gm(), &r, false);
        engine.sweeper().sweep_expired_auctions(10).unwrap();
        engine.sweeper().sweep_expired_trades(10).unwrap();
        clock.advance(ttl);
        engine.sweeper().sweep_expired_auctions(10).unwrap();
        engine.sweeper().sweep_due_auction_payouts(10).unwrap();
        engine.sweeper().prune_idempotency_keys();
        let report = engine.verify_invariants();
        prop_assert!(report.is_ok(), "{:?}", report.violations);
    }
}

#[test]
fn a_payout_hold_names_every_reason_in_force() {
    use PayoutHoldReason::{ListingHold, OrderBookSkip, ReviewWindow};
    let now = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let h = Duration::hours;
    let rule = PayoutScreening::default();
    let assess = |existing: Option<i64>, window: i64, skip: bool| {
        assess_payout_hold(now, existing.map(|t| now + h(t)), h(window), &rule, skip)
    };
    assert_eq!(assess(None, 0, false), None);
    assert_eq!(assess(Some(-1), 0, false), None, "the hold is over");
    assert_eq!(
        assess(Some(-1), 0, true),
        Some((now + h(24), vec![OrderBookSkip]))
    );
    assert_eq!(
        assess(Some(720), 48, true),
        Some((now + h(720), vec![ListingHold, ReviewWindow, OrderBookSkip]))
    );
    assert_eq!(
        assess(Some(1), 48, false),
        Some((now + h(48), vec![ListingHold, ReviewWindow]))
    );
}
