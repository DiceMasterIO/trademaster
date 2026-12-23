//! GDPR erasure removes the external id everywhere without disturbing anybody else.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;

async fn erase(econ: &PgEconomy, who: &str) -> Result<SubjectIdentity> {
    econ.admin()
        .anonymize_subject(&admin(), &realm(), &account(who))
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn erased_id_leaves_live_tables_and_sweeps_do_not_bring_it_back() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let econ = connect(&url, config("gone"))
        .await
        .with_clock(clock.clone());
    econ.migrate().await.unwrap();
    grant(&econ, "alice-pii", 100).await.unwrap();
    post_auction(&econ, "alice-pii", Duration::hours(1))
        .await
        .unwrap();

    erase(&econ, "alice-pii").await.unwrap();
    assert_eq!(
        columns_containing(&econ, "alice-pii").await,
        Vec::<String>::new()
    );
    clock.advance(Duration::hours(2));
    assert_eq!(econ.sweeper().sweep_expired_auctions(5).await.unwrap(), 1);
    assert_eq!(
        columns_containing(&econ, "alice-pii").await,
        Vec::<String>::new()
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn erasing_a_short_id_keeps_other_players_rejected_attempts() {
    let url = require_db!();
    let econ = migrated(&url, config("short")).await;
    grant(&econ, "1", 1).await.unwrap();
    let details = "SELECT string_agg(md5(details::TEXT), ',' ORDER BY attempt_id) \
                   FROM {{S}}.rejected_attempts";
    for i in 10..50 {
        grant(&econ, &format!("player{i}"), 1).await.unwrap();
        transfer(&econ, &format!("player{i}"), "bank", 1_000 + i)
            .await
            .unwrap_err();
    }
    let before = texts(&econ, details).await;
    erase(&econ, "1").await.unwrap();
    assert_eq!(texts(&econ, details).await, before);
    drop_schema(&econ).await;
}

const ALICE: &str = "alice-pii@example.org";

async fn open_trade(econ: &PgEconomy, from: &str, to: &str) -> TradeSession {
    econ.player()
        .open_trade(
            &realm(),
            &account(from),
            None,
            &account(to),
            None,
            Duration::hours(2),
            &key(),
        )
        .await
        .unwrap()
}

async fn offer_gold(econ: &PgEconomy, trade: TradeId, who: &str, amount: i64) -> TradeSession {
    econ.player()
        .set_trade_currency(
            &realm(),
            &account(who),
            trade,
            &gold(),
            amount,
            SpendPriority::default(),
            &key(),
        )
        .await
        .unwrap()
}

/// Everything an account can take part in, some of it finished and some still open.
async fn live_a_full_life(econ: &PgEconomy, who: &str, friend: &str) {
    let me = account(who);
    let player = econ.player();
    grant(econ, who, 10_000).await.unwrap();
    grant(econ, friend, 10_000).await.unwrap();

    // Items: split, merge, metadata, custom lock, move, craft.
    let ore = mint_stack(econ, who, "ore", 50).await.instance_id;
    let part = player
        .split_item(&realm(), &me, ore, 10, &key())
        .await
        .unwrap()
        .child
        .instance_id;
    player
        .merge_items(&realm(), &me, part, ore, &key())
        .await
        .unwrap();
    let sword = mint(econ, who).await;
    player
        .update_metadata(
            &realm(),
            &me,
            sword.instance_id,
            1,
            None,
            MetadataPatch::MergePatch(json!({ "gem": "ruby" })),
            &key(),
        )
        .await
        .unwrap();
    player
        .lock_item(
            &realm(),
            &me,
            sword.instance_id,
            LockKind::Custom("mail".to_string()),
            &LockRef::new("m1").unwrap(),
            Some(Utc::now() + Duration::hours(1)),
            &key(),
        )
        .await
        .unwrap();
    player
        .craft(
            &CraftRequest {
                realm_id: realm(),
                account_id: me.clone(),
                character_id: None,
                recipe_id: "smelt".to_string(),
                inputs: vec![CraftItemInput {
                    template_id: TemplateId::new("ore").unwrap(),
                    instance_ids: vec![ore],
                    total_quantity: 5,
                }],
                catalysts: vec![],
                currency_fees: vec![CraftCurrencyFee {
                    currency_id: gold(),
                    amount: 7,
                    priority: SpendPriority::default(),
                }],
                outputs: vec![CraftOutputSpec {
                    template_id: TemplateId::new("ingot").unwrap(),
                    quantity: 1,
                    binding_policy: BindingPolicy::Unbound,
                    container_id: bag(),
                    metadata: json!({}),
                }],
                rng_seed: None,
            },
            &key(),
        )
        .await
        .unwrap();
    let gift = mint(econ, who).await;
    player
        .transfer_item(
            &realm(),
            &me,
            gift.instance_id,
            &account(friend),
            None,
            &bag(),
            None,
            &key(),
        )
        .await
        .unwrap();
    transfer(econ, who, friend, 100).await.unwrap();

    // A committed trade, and one left open in each direction.
    let trade = open_trade(econ, who, friend).await.trade_id;
    let revision = offer_gold(econ, trade, who, 50).await.revision;
    for side in [who, friend] {
        player
            .confirm_trade(&realm(), &account(side), trade, revision, &key())
            .await
            .unwrap();
    }
    player
        .commit_trade(&realm(), &me, trade, revision, &key())
        .await
        .unwrap();
    for (from, to) in [(who, friend), (friend, who)] {
        let trade = open_trade(econ, from, to).await.trade_id;
        offer_gold(econ, trade, who, 60).await;
        // Outsiders are told both participants in one string.
        player
            .cancel_trade(&realm(), &account("mallory"), trade, &key())
            .await
            .unwrap_err();
    }

    // Auctions as seller, bidder, outbid bidder, and buyer.
    let mine = post_auction(econ, who, Duration::hours(1)).await.unwrap();
    bid(econ, mine.listing_id, friend, 40).await.unwrap();
    let theirs = post_auction(econ, friend, Duration::hours(1))
        .await
        .unwrap();
    bid(econ, theirs.listing_id, who, 30).await.unwrap();
    let lost = post_auction(econ, friend, Duration::hours(1))
        .await
        .unwrap();
    bid(econ, lost.listing_id, who, 10).await.unwrap();
    bid(econ, lost.listing_id, friend_of(friend), 20)
        .await
        .unwrap();

    // Purchases: one kept, one charged back into quarantine.
    for tx in ["kept", "charged-back"] {
        econ.admin()
            .grant_currency_with_provider(
                &admin(),
                &realm(),
                &ProviderTxId::new(format!("{tx}-{friend}")).unwrap(),
                &me,
                None,
                &gold(),
                CurrencyBucket::Paid,
                None,
                500,
                &key(),
            )
            .await
            .unwrap();
    }

    // Rejections by the player, and by others about the player's things.
    transfer(econ, who, friend, 1_000_000).await.unwrap_err();
    for (thief, item) in [(who, gift.instance_id), ("mallory", sword.instance_id)] {
        player
            .split_item(&realm(), &account(thief), item, 1, &key())
            .await
            .unwrap_err();
    }
    econ.admin()
        .execute_chargeback_clawback(
            &admin(),
            &realm(),
            &ProviderTxId::new(format!("charged-back-{friend}")).unwrap(),
            true,
            &key(),
        )
        .await
        .unwrap();
    transfer(econ, who, friend, 1).await.unwrap_err();
}

/// A bidder who outbids and never shares an account with `friend`.
fn friend_of(_friend: &str) -> &'static str {
    "outbidder"
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_leads_back_to_an_erased_player_and_all_their_business_still_settles() {
    let url = require_db!();
    let clock = Arc::new(VirtualClock::new(Utc::now()));
    let mut cfg = config("life");
    cfg.max_open_trades_per_character = 10;
    let econ = connect(&url, cfg).await.with_clock(clock.clone());
    econ.migrate().await.unwrap();
    grant(&econ, "outbidder", 1_000).await.unwrap();
    live_a_full_life(&econ, ALICE, "bob").await;
    let before = columns_containing(&econ, ALICE).await;
    for table in [
        "subject_identities",
        "item_instances",
        "trade_sessions.initiator",
        "trade_sessions.counterparty",
        "auction_listings.seller",
        "auction_listings.highest_bidder",
        "quarantined_accounts",
        "iap_currency_grants",
        "idempotency_keys",
        "rejected_attempts",
    ] {
        assert!(
            before.iter().any(|c| c.starts_with(table)),
            "scenario does not cover {table}: {before:?}"
        );
    }
    let rejections = count(&econ, "SELECT count(*) FROM {{S}}.rejected_attempts").await;

    let erased = erase(&econ, ALICE).await.unwrap();
    assert_eq!(erased.external_account_id, None);
    assert!(erased.anonymized_at.is_some());
    assert_eq!(columns_containing(&econ, ALICE).await, Vec::<String>::new());
    let subject = erased.subject_id.to_string();
    assert_eq!(
        texts(
            &econ,
            "SELECT DISTINCT external_account_id FROM {{S}}.subject_identities \
             WHERE anonymized_at IS NOT NULL"
        )
        .await,
        [format!("erased:{subject}")]
    );
    // The logs keep the opaque subject id, and every rejection is still there.
    let traces = columns_containing(&econ, &subject).await;
    for column in [
        "ledger_entries.account_key",
        "economy_event_log.state_after",
    ] {
        assert!(traces.iter().any(|c| c.starts_with(column)), "{traces:?}");
    }
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.rejected_attempts").await,
        rejections
    );
    let pairs = texts(
        &econ,
        "SELECT details ->> 'expected_account' FROM {{S}}.rejected_attempts \
         WHERE action = 'cancel_trade' ORDER BY 1",
    )
    .await;
    assert_eq!(
        pairs,
        [
            format!("bob or erased:{subject}"),
            format!("erased:{subject} or bob")
        ]
    );

    // Everything left open settles, under the alias.
    clock.advance(Duration::hours(3));
    let sweeper = econ.sweeper();
    assert_eq!(sweeper.sweep_expired_trades(10).await.unwrap(), 2);
    assert_eq!(sweeper.sweep_expired_auctions(10).await.unwrap(), 3);
    assert_eq!(sweeper.sweep_expired_locks(10).await.unwrap(), 1);
    assert_eq!(columns_containing(&econ, ALICE).await, Vec::<String>::new());
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.currency_accounts WHERE account_id = 'escrow' AND balance <> 0").await,
        0
    );
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.subject_identities").await,
        4,
        "alice, bob, the outbidder, and mallory"
    );
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);

    // The same id registered again is somebody new.
    grant(&econ, ALICE, 5).await.unwrap();
    assert_eq!(balance(&econ, ALICE).await, 5);
    assert_eq!(
        count(
            &econ,
            &format!("SELECT count(*) FROM {{{{S}}}}.item_instances WHERE account_id = '{ALICE}'")
        )
        .await,
        0
    );
    let again = erase(&econ, ALICE).await.unwrap();
    assert_ne!(again.subject_id, erased.subject_id);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn repeating_an_erasure_changes_nothing() {
    let url = require_db!();
    let econ = migrated(&url, config("twice")).await;
    mint(&econ, "alice").await;
    let first = erase(&econ, "alice").await.unwrap();
    let state = "SELECT md5(string_agg(t::TEXT, '' ORDER BY t::TEXT)) FROM ( \
                    SELECT to_jsonb(s) FROM {{S}}.subject_identities s \
                    UNION ALL SELECT to_jsonb(i) FROM {{S}}.item_instances i \
                    UNION ALL SELECT to_jsonb(e) FROM {{S}}.economy_event_log e) t";
    let before = texts(&econ, state).await;
    assert_eq!(erase(&econ, "alice").await.unwrap_err().code(), "NotFound");
    let alias = format!("erased:{}", first.subject_id);
    assert_eq!(erase(&econ, &alias).await.unwrap(), first);
    assert_eq!(texts(&econ, state).await, before);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nobody_can_act_as_or_deal_with_an_erased_player() {
    let url = require_db!();
    let econ = migrated(&url, config("alias")).await;
    grant(&econ, "alice", 100).await.unwrap();
    grant(&econ, "bob", 100).await.unwrap();
    let item = mint(&econ, "alice").await.instance_id;
    let bobs = mint(&econ, "bob").await.instance_id;
    let listing = post_auction(&econ, "bob", Duration::hours(1))
        .await
        .unwrap();
    let subject = erase(&econ, "alice").await.unwrap().subject_id;
    let identities = "SELECT count(*) FROM {{S}}.subject_identities";
    let known = count(&econ, identities).await;

    fn refused<T: std::fmt::Debug>(result: Result<T>) {
        match result.unwrap_err() {
            EconomyError::InvalidInput { reason, .. } => assert!(reason.contains("reserved")),
            other => panic!("{other:?}"),
        }
    }
    let player = econ.player();
    let (r, b) = (realm(), account("bob"));
    for ghost in [format!("erased:{subject}"), "erased:anything".to_string()] {
        let a = account(&ghost);
        refused(transfer(&econ, &ghost, "bob", 1).await);
        refused(transfer(&econ, "bob", &ghost, 1).await);
        for (from, id, to) in [(&a, item, &b), (&b, bobs, &a)] {
            refused(
                player
                    .transfer_item(&r, from, id, to, None, &bag(), None, &key())
                    .await,
            );
        }
        for (from, to) in [(&a, &b), (&b, &a)] {
            refused(
                player
                    .open_trade(&r, from, None, to, None, Duration::hours(1), &key())
                    .await,
            );
        }
        refused(player.split_item(&r, &a, item, 1, &key()).await);
        refused(bid(&econ, listing.listing_id, &ghost, 5).await);
        refused(
            player
                .cancel_auction(&r, listing.listing_id, &a, &key())
                .await,
        );
    }
    // Nor can such an id be created through the admin surface.
    refused(grant(&econ, "erased:anything", 1).await);
    assert_eq!(count(&econ, identities).await, known);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn other_realms_lookalike_ids_and_host_metadata_are_left_alone() {
    let url = require_db!();
    let mut cfg = config("else");
    cfg.max_open_trades_per_character = 10;
    let econ = migrated(&url, cfg).await;
    let us = RealmId::new("us").unwrap();
    let mint_in = async |realm: &RealmId, who: &str, metadata: serde_json::Value| {
        econ.admin()
            .mint_item(
                &admin(),
                realm,
                &TemplateId::new("sword").unwrap(),
                &account(who),
                None,
                &bag(),
                1,
                BindingPolicy::Unbound,
                metadata,
                &key(),
            )
            .await
            .unwrap()
    };
    // "ann or bob" is one player; so are "ann" and "bob".
    for who in ["ann", "bob", "ann or bob", "Ann", "ann2", "\"ann\""] {
        mint_in(&realm(), who, json!({ "account_id": "ann" })).await;
        mint_in(&us, who, json!({})).await;
    }
    for (from, to) in [("ann", "bob"), ("ann or bob", "bob"), ("ann", "ann or bob")] {
        let trade = open_trade(&econ, from, to).await.trade_id;
        econ.player()
            .cancel_trade(&realm(), &account("mallory"), trade, &key())
            .await
            .unwrap_err();
    }
    let item = mint_in(&realm(), "ann or bob", json!({})).await;
    econ.player()
        .split_item(&realm(), &account("mallory"), item.instance_id, 1, &key())
        .await
        .unwrap_err();

    let subject = erase(&econ, "ann").await.unwrap().subject_id;
    let gone = format!("erased:{subject}");
    let mut expected = vec![
        format!("{gone} or bob"),
        "ann or bob or bob".to_string(),
        format!("{gone} or ann or bob"),
        "ann or bob".to_string(),
    ];
    let mut named = texts(
        &econ,
        "SELECT details ->> 'expected_account' FROM {{S}}.rejected_attempts",
    )
    .await;
    expected.sort();
    named.sort();
    assert_eq!(named, expected);
    let owners = |realm: &str| {
        format!(
            "SELECT DISTINCT account_id FROM {{{{S}}}}.item_instances \
             WHERE realm_id = '{realm}' ORDER BY account_id COLLATE \"C\""
        )
        .replace(
            "SELECT DISTINCT account_id",
            "SELECT DISTINCT account_id COLLATE \"C\" AS account_id",
        )
    };
    assert_eq!(
        texts(&econ, &owners("us")).await,
        ["\"ann\"", "Ann", "ann", "ann or bob", "ann2", "bob"]
    );
    assert_eq!(
        texts(&econ, &owners("eu")).await,
        ["\"ann\"", "Ann", "ann or bob", "ann2", "bob", gone.as_str()]
    );
    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.item_instances WHERE metadata ->> 'account_id' = 'ann'"
        )
        .await,
        6
    );
    // A cached response replays with the alias but keeps its metadata.
    assert_eq!(
        count(
            &econ,
            "SELECT count(*) FROM {{S}}.idempotency_keys \
             WHERE response_json #>> '{metadata,account_id}' = 'ann' \
               AND response_json ->> 'account_id' LIKE 'erased:%'"
        )
        .await,
        1
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn erasure_during_play_leaves_no_mix_of_old_and_new_identity() {
    let url = require_db!();
    let mut cfg = config("live");
    cfg.max_open_trades_per_character = 1_000;
    let econ = migrated(&url, cfg).await;
    for round in 0..6 {
        let who = format!("player-{round}-pii");
        grant(&econ, &who, 1_000).await.unwrap();
        grant(&econ, "bob", 1_000).await.unwrap();
        let items: Vec<_> = {
            let mut items = Vec::new();
            for _ in 0..8 {
                items.push(mint(&econ, &who).await.instance_id);
            }
            items
        };
        let barrier = Arc::new(tokio::sync::Barrier::new(9));
        let mut tasks = Vec::new();
        for (n, item) in items.into_iter().enumerate() {
            let (econ, who, barrier) = (econ.clone(), who.clone(), barrier.clone());
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                for _ in 0..4 {
                    // Outcomes depend on who comes first; only the state afterwards matters.
                    let _ = match n % 4 {
                        0 => transfer(&econ, &who, "bob", 1).await,
                        1 => transfer(&econ, "bob", &who, 1).await,
                        2 => econ
                            .player()
                            .transfer_item(
                                &realm(),
                                &account(&who),
                                item,
                                &account("bob"),
                                None,
                                &bag(),
                                None,
                                &key(),
                            )
                            .await
                            .map(|_| ()),
                        // Rejected, naming the owner.
                        _ => econ
                            .player()
                            .split_item(&realm(), &account("mallory"), item, 1, &key())
                            .await
                            .map(|_| ()),
                    };
                }
            }));
        }
        let eraser = {
            let (econ, who, barrier) = (econ.clone(), who.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                loop {
                    match erase(&econ, &who).await {
                        Ok(identity) => return identity,
                        Err(e) => assert!(e.is_retryable(), "{e}"),
                    }
                }
            })
        };
        for task in tasks {
            task.await.unwrap();
        }
        let erased = eraser.await.unwrap();
        // No item minted for the erased player may belong to whoever registered since.
        assert_eq!(
            count(
                &econ,
                &format!(
                    "SELECT count(*) FROM {{{{S}}}}.item_instances WHERE account_id = '{who}'"
                )
            )
            .await,
            0
        );
        // Requests that came after the erasure registered the id again. Erase that as well.
        match erase(&econ, &who).await {
            Ok(second) => assert_ne!(second.subject_id, erased.subject_id),
            Err(e) => assert_eq!(e.code(), "NotFound"),
        }
        assert_eq!(columns_containing(&econ, &who).await, Vec::<String>::new());
    }
    let audit = econ.admin().verify_invariants().await.unwrap();
    assert!(audit.is_ok(), "{:?}", audit.violations);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejection_logged_after_the_erasure_does_not_name_the_player() {
    let url = require_db!();
    let econ = migrated(&url, config("log")).await;
    let item = mint(&econ, "alice-pii").await.instance_id;
    // Holds up the log entry, which looks for a trade first, until the player is erased.
    let mut gate = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("LOCK TABLE {{S}}.trade_sessions IN EXCLUSIVE MODE"))
        .execute(&mut *gate)
        .await
        .unwrap();
    let attempt = tokio::spawn({
        let econ = econ.clone();
        async move {
            econ.player()
                .split_item(&realm(), &account("mallory"), item, 1, &key())
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    for renamed in [
        "UPDATE {{S}}.item_instances SET account_id = \
            (SELECT 'erased:' || subject_id FROM {{S}}.subject_identities WHERE external_account_id = 'alice-pii')",
        "UPDATE {{S}}.subject_identities SET external_account_id = 'erased:' || subject_id \
         WHERE external_account_id = 'alice-pii'",
        "UPDATE {{S}}.idempotency_keys SET response_json = 'null'",
    ] {
        stmt::query(&econ.sql(renamed))
            .execute(&mut *gate)
            .await
            .unwrap();
    }
    gate.commit().await.unwrap();
    attempt.await.unwrap().unwrap_err();
    assert_eq!(
        texts(
            &econ,
            "SELECT details ->> 'expected_account' FROM {{S}}.rejected_attempts"
        )
        .await,
        ["erased"]
    );
    assert_eq!(
        columns_containing(&econ, "alice-pii").await,
        Vec::<String>::new()
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_waits_for_a_gift_that_is_already_on_its_way() {
    let url = require_db!();
    let econ = migrated(&url, config("gift")).await;
    grant(&econ, "alice-pii", 1).await.unwrap();
    let item = mint(&econ, "bob").await.instance_id;
    // Stops both operations just before they commit, after they wrote everything else.
    let mut gate = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("LOCK TABLE {{S}}.economy_event_log IN SHARE MODE"))
        .execute(&mut *gate)
        .await
        .unwrap();
    let gift = tokio::spawn({
        let econ = econ.clone();
        async move {
            econ.player()
                .transfer_item(
                    &realm(),
                    &account("bob"),
                    item,
                    &account("alice-pii"),
                    None,
                    &bag(),
                    None,
                    &key(),
                )
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let erasure = tokio::spawn({
        let econ = econ.clone();
        async move { erase(&econ, "alice-pii").await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    gate.commit().await.unwrap();
    gift.await.unwrap().unwrap();
    let subject = erasure.await.unwrap().unwrap().subject_id;
    let held = econ
        .player()
        .get_item(&realm(), item)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(held.account_id.as_str(), format!("erased:{subject}"));
    assert_eq!(
        columns_containing(&econ, "alice-pii").await,
        Vec::<String>::new()
    );
    drop_schema(&econ).await;
}

/// Transactions lock a player's items first and the identity afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn an_erasure_never_holds_the_identity_while_waiting_for_an_item() {
    let url = require_db!();
    let econ = migrated(&url, config("order")).await;
    mint(&econ, "alice-pii").await;
    let mut player = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql("SELECT 1 FROM {{S}}.item_instances FOR UPDATE"))
        .execute(&mut *player)
        .await
        .unwrap();
    let erasure = tokio::spawn({
        let econ = econ.clone();
        async move { erase(&econ, "alice-pii").await }
    });
    for _ in 0..10 {
        tokio::time::sleep(std::time::Duration::from_millis(70)).await;
        let mut other = econ.pool().begin().await.unwrap();
        stmt::query(&econ.sql(
            "SELECT 1 FROM {{S}}.subject_identities \
             WHERE external_account_id = 'alice-pii' FOR KEY SHARE NOWAIT",
        ))
        .execute(&mut *other)
        .await
        .expect("the identity must stay available");
        other.rollback().await.unwrap();
    }
    assert!(!erasure.is_finished());
    player.commit().await.unwrap();
    assert!(!erasure.await.unwrap().unwrap().erasure_pending);
    drop_schema(&econ).await;
}

/// Fills both quoting tables with rows about other players, half of them as an older release
/// left them.
async fn fill_quotations(econ: &PgEconomy, rows: usize) {
    exec(
        econ,
        &format!(
            "INSERT INTO {{{{S}}}}.idempotency_keys \
             SELECT 'eu', gen_random_uuid()::TEXT, 'h', 'completed', \
                    jsonb_build_object('account_id', 'other' || g, 'pad', repeat(md5(g::TEXT), 50)), \
                    now(), now() + interval '1 day' FROM generate_series(1, {rows}) g; \
             INSERT INTO {{{{S}}}}.rejected_attempts \
             SELECT gen_random_uuid(), now(), 'eu', gen_random_uuid(), NULL, NULL, NULL, NULL, 'x', 'x', \
                    jsonb_build_object('account_id', 'other' || g) FROM generate_series(1, {rows}) g; \
             UPDATE {{{{S}}}}.idempotency_keys SET mentioned_subjects = NULL WHERE random() < 0.5; \
             UPDATE {{{{S}}}}.rejected_attempts SET mentioned_subjects = NULL WHERE random() < 0.5;"
        ),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn others_play_on_while_a_player_with_a_long_history_is_erased() {
    let url = require_db!();
    let econ = migrated(&url, config("crowd")).await;
    for who in ["gone-pii", "seller", "bidder"] {
        grant(&econ, who, 1_000_000).await.unwrap();
    }
    let rows = std::env::var("TM_ERASURE_ROWS").map_or(60_000, |n| n.parse().unwrap());
    fill_quotations(&econ, rows).await;
    let listing = post_auction(&econ, "seller", Duration::hours(1))
        .await
        .unwrap()
        .listing_id;
    bid(&econ, listing, "gone-pii", 5).await.unwrap();

    // Holds up the rewriting of cached responses, however few there are.
    let mut replay = econ.pool().begin().await.unwrap();
    stmt::query(&econ.sql(
        "SELECT 1 FROM {{S}}.idempotency_keys \
         WHERE response_json #>> '{listing,highest_bidder_account_id}' = 'gone-pii' FOR SHARE",
    ))
    .fetch_one(&mut *replay)
    .await
    .unwrap();
    let erasure = tokio::spawn({
        let econ = econ.clone();
        async move {
            let started = std::time::Instant::now();
            (erase(&econ, "gone-pii").await, started.elapsed())
        }
    });
    let mut slowest = std::time::Duration::ZERO;
    let mut bids = 0;
    while !erasure.is_finished() {
        let started = std::time::Instant::now();
        bid(&econ, listing, "bidder", 10 + bids).await.unwrap();
        slowest = slowest.max(started.elapsed());
        bids += 1;
        if bids == 20 {
            assert!(!erasure.is_finished());
            replay.commit().await.unwrap();
            replay = econ.pool().begin().await.unwrap();
        }
    }
    assert!(
        bids >= 20,
        "the erasure did not wait for the locked response"
    );
    let (erased, took) = erasure.await.unwrap();
    println!("{rows} rows: erasure {took:?}, {bids} bids meanwhile, slowest {slowest:?}");
    assert!(!erased.unwrap().erasure_pending);
    // Blocked by the erasure it would take the lock timeout of 5 s; a busy disk takes less.
    assert!(slowest < std::time::Duration::from_secs(3), "{slowest:?}");
    assert_eq!(
        columns_containing(&econ, "gone-pii").await,
        Vec::<String>::new()
    );
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupted_erasure_says_so_and_maintenance_finishes_it() {
    let url = require_db!();
    let econ = migrated(&url, config("half")).await;
    mint(&econ, "alice-pii").await;
    let item = mint(&econ, "bob").await.instance_id;
    let theirs = mint(&econ, "alice-pii").await.instance_id;
    let steal = async |who: &str, item| {
        econ.player()
            .split_item(&realm(), &account(who), item, 1, &key())
            .await
            .unwrap_err()
    };
    steal("alice-pii", item).await;
    steal("bob", theirs).await;
    exec(
        &econ,
        "CREATE FUNCTION {{S}}.fail() RETURNS TRIGGER LANGUAGE plpgsql AS \
            $$ BEGIN RAISE EXCEPTION 'disk full'; END $$; \
         CREATE TRIGGER fail BEFORE UPDATE ON {{S}}.rejected_attempts \
            FOR EACH ROW EXECUTE FUNCTION {{S}}.fail();",
    )
    .await
    .unwrap();
    let half = erase(&econ, "alice-pii").await.unwrap();
    assert!(half.erasure_pending);
    assert!(half.anonymized_at.is_some());
    let mut left = columns_containing(&econ, "alice-pii").await;
    left.sort();
    assert_eq!(
        left,
        [
            "pending_erasures.external_account_id: 1",
            "rejected_attempts.details: 2"
        ],
        "live rows and responses are done"
    );
    let report = econ.sweeper().maintain_singleton().await.unwrap();
    assert_eq!(report.erasures_completed, 0);
    assert_eq!(report.step_errors[0].step, "finish_erasures");

    // Somebody registers the id again in the meantime. Their rows are not the old player's.
    mint(&econ, "alice-pii").await;
    steal("alice-pii", item).await;
    exec(&econ, "DROP TRIGGER fail ON {{S}}.rejected_attempts")
        .await
        .unwrap();
    let report = econ.sweeper().maintain_singleton().await.unwrap();
    assert!(report.step_errors.is_empty(), "{:?}", report.step_errors);
    assert_eq!(report.erasures_completed, 1);
    assert_eq!(
        count(&econ, "SELECT count(*) FROM {{S}}.pending_erasures").await,
        0
    );
    let alias = format!("erased:{}", half.subject_id);
    let named = "SELECT COALESCE(details ->> 'expected_account', '') || '/' || (details ->> 'actual_account') \
                 FROM {{S}}.rejected_attempts ORDER BY occurred_at";
    assert_eq!(
        texts(&econ, named).await,
        [
            format!("bob/{alias}"),
            format!("{alias}/bob"),
            "bob/alice-pii".to_string()
        ]
    );
    let second = erase(&econ, "alice-pii").await.unwrap();
    assert!(!second.erasure_pending);
    assert_ne!(second.subject_id, half.subject_id);
    assert_eq!(
        columns_containing(&econ, "alice-pii").await,
        Vec::<String>::new()
    );
    drop_schema(&econ).await;
}
