//! Prepared tokens are honoured only exactly as this deployment issued them.
#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::*;

fn assert_token_refused<T: std::fmt::Debug>(res: Result<T>) {
    match res.unwrap_err() {
        EconomyError::InvalidInput { field, .. } => assert_eq!(field, "token"),
        other => panic!("expected a token error, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn altered_tokens_are_refused_and_another_node_accepts_genuine_ones() {
    let url = require_db!();
    let econ = migrated(&url, config("token")).await;
    let other_node = connect(&url, econ.config().clone()).await;
    let (realm, alice, bob, bag) = (realm(), account("alice"), account("bob"), bag());
    let item = mint(&econ, "alice").await;

    let token = econ
        .player()
        .prepare_transfer_item(&realm, &alice, item.instance_id, &bob, None, &bag)
        .await
        .unwrap();
    let mut redirected = token.clone();
    redirected.to_account = account("mallory");
    assert_token_refused(
        econ.player()
            .commit_prepared_transfer(&redirected, &key())
            .await,
    );
    let mut unsigned = token.clone();
    unsigned.signature.clear();
    assert_token_refused(
        econ.player()
            .commit_prepared_transfer(&unsigned, &key())
            .await,
    );

    // A token survives the JSON round trip through a client language and another server.
    let wire = serde_json::to_string(&token).unwrap();
    let back: PreparedTransferToken = serde_json::from_str(&wire).unwrap();
    let moved = other_node
        .player()
        .commit_prepared_transfer(&back, &key())
        .await
        .unwrap();
    assert_eq!(moved.account_id, bob);
}
