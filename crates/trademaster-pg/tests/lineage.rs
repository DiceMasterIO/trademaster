//! `trace_item` follows splits, merges, and crafts in both directions.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;

async fn split(econ: &PgEconomy, item: InstanceId, quantity: i64) -> InstanceId {
    econ.player()
        .split_item(&realm(), &account("p"), item, quantity, &key())
        .await
        .unwrap()
        .child
        .instance_id
}

fn events(page: &CursorPage<TimelineEntry>) -> Vec<EventType> {
    page.items
        .iter()
        .filter_map(|e| match e {
            TimelineEntry::Committed(e) => Some(e.event_type),
            TimelineEntry::Rejected(_) => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_grandchild_stack_is_traced_back_to_its_mint() {
    let url = require_db!();
    let econ = migrated(&url, config("lin")).await;
    let root = mint_stack(&econ, "p", "ore", 100).await.instance_id;
    let child = split(&econ, root, 40).await;
    let grandchild = split(&econ, child, 10).await;
    let page = econ
        .debug()
        .trace_item(&realm(), grandchild, None, 100)
        .await
        .unwrap();
    assert_eq!(
        events(&page),
        [
            EventType::ItemMinted,
            EventType::ItemSplit,
            EventType::ItemSplit
        ]
    );
    drop_schema(&econ).await;
}

async fn trace(econ: &PgEconomy, item: InstanceId) -> CursorPage<TimelineEntry> {
    econ.debug()
        .trace_item(&realm(), item, None, 500)
        .await
        .unwrap()
}

/// Items named by the events of a page.
fn items(page: &CursorPage<TimelineEntry>) -> std::collections::BTreeSet<String> {
    page.items
        .iter()
        .filter_map(|e| match e {
            TimelineEntry::Committed(e) => Some(&e.entity_refs),
            TimelineEntry::Rejected(_) => None,
        })
        .flatten()
        .map(|r| r.entity_id.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn crafts_and_merges_are_followed_both_ways_and_unrelated_stacks_left_out() {
    let url = require_db!();
    let econ = migrated(&url, config("both")).await;
    let ore = mint_stack(&econ, "p", "ore", 100).await.instance_id;
    let other_ore = mint_stack(&econ, "p", "ore", 5).await.instance_id;
    let sibling = split(&econ, ore, 10).await;
    let used = split(&econ, ore, 40).await;
    econ.player()
        .merge_items(&realm(), &account("p"), other_ore, used, &key())
        .await
        .unwrap();
    let crafted = econ
        .player()
        .craft(
            &CraftRequest {
                realm_id: realm(),
                account_id: account("p"),
                character_id: None,
                recipe_id: "smelt".to_string(),
                inputs: vec![CraftItemInput {
                    template_id: TemplateId::new("ore").unwrap(),
                    instance_ids: vec![used],
                    total_quantity: 20,
                }],
                catalysts: vec![],
                currency_fees: vec![],
                outputs: vec![CraftOutputSpec {
                    template_id: TemplateId::new("ingot").unwrap(),
                    quantity: 4,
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
    let ingots = crafted.minted_outputs[0].instance_id;
    let sold = split(&econ, ingots, 1).await;
    // Happens to an ancestor after the ingots were made, so it is none of their business.
    split(&econ, ore, 2).await;
    // A failed attempt on a relative shows up as well.
    econ.player()
        .split_item(&realm(), &account("thief"), used, 1, &key())
        .await
        .unwrap_err();

    let page = trace(&econ, sold).await;
    use EventType::{ItemCrafted, ItemMerged, ItemMinted, ItemSplit};
    assert_eq!(
        events(&page),
        [
            ItemMinted,
            ItemMinted,
            ItemSplit,
            ItemSplit,
            ItemMerged,
            ItemCrafted,
            ItemSplit
        ]
    );
    let lineage = [ore, other_ore, used, ingots, sold].map(|i| i.to_string());
    assert_eq!(items(&page), lineage.clone().into());
    assert!(!page.truncated);

    let forward = trace(&econ, other_ore).await;
    assert_eq!(
        events(&forward),
        [ItemMinted, ItemMerged, ItemCrafted, ItemSplit]
    );
    assert_eq!(
        forward.items.len(),
        5,
        "with the rejected attempt on its merge target"
    );
    assert_eq!(
        events(&trace(&econ, sibling).await),
        [ItemMinted, ItemSplit]
    );

    // Pages add up to the whole.
    let mut cursor = None;
    let mut paged = Vec::new();
    loop {
        let page = econ
            .debug()
            .trace_item(&realm(), sold, cursor.as_deref(), 2)
            .await
            .unwrap();
        assert!(page.items.len() <= 2);
        paged.extend(page.items);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(paged, page.items);
    drop_schema(&econ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_huge_lineage_is_cut_and_marked() {
    let url = require_db!();
    let econ = migrated(&url, config("huge")).await;
    let root = mint_stack(&econ, "p", "ore", 100).await.instance_id;
    split(&econ, root, 1).await;
    assert!(!trace(&econ, root).await.truncated);
    exec(
        &econ,
        "WITH e AS ( \
            INSERT INTO {{S}}.economy_event_log \
                (event_id, occurred_at, realm_id, tx_id, correlation_id, source, event_type, state_after) \
            SELECT gen_random_uuid(), now(), realm_id, tx_id, correlation_id, source, event_type, \
                   jsonb_set(state_after, '{child,instance_id}', to_jsonb(gen_random_uuid())) \
            FROM {{S}}.economy_event_log, generate_series(1, 1500) \
            WHERE event_type = 'ItemSplit' RETURNING *), \
         r AS ( \
            INSERT INTO {{S}}.event_entity_refs \
            SELECT realm_id, 'item', id, occurred_at, event_id FROM e, \
                   unnest(ARRAY[state_after ->> 'parent_instance_id', state_after #>> '{child,instance_id}']) id) \
         UPDATE {{S}}.entity_activity_bounds SET last_seen_at = now()",
    )
    .await
    .unwrap();
    let page = trace(&econ, root).await;
    assert!(page.truncated);
    assert_eq!(page.items.len(), 500);
    drop_schema(&econ).await;
}
