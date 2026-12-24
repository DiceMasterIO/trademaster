//! Fixtures for rollback tests: a world with short verbs, state dumps, and tx lookup.

use super::*;
use std::collections::BTreeMap;

pub fn tpl(id: &str) -> TemplateId {
    TemplateId::new(id).unwrap()
}

pub struct World {
    pub econ: PgEconomy,
    pub clock: Arc<VirtualClock>,
}

impl World {
    pub async fn new(url: &str, prefix: &str) -> Self {
        let mut cfg = config(prefix);
        cfg.max_connections = 12;
        Self::with_config(url, cfg).await
    }

    pub async fn with_config(url: &str, cfg: PgConfig) -> Self {
        let clock = Arc::new(VirtualClock::new(Utc::now()));
        let econ = connect(url, cfg).await.with_clock(clock.clone());
        econ.migrate().await.unwrap();
        Self { econ, clock }
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    /// Verifies invariants and removes the schema.
    pub async fn finish(self) {
        self.assert_ok().await;
        drop_schema(&self.econ).await;
    }

    pub async fn assert_ok(&self) {
        let report = self.econ.admin().verify_invariants().await.unwrap();
        assert!(report.is_ok(), "{:?}", report.violations);
    }

    pub async fn grant(&self, who: &str, amount: i64) -> TxId {
        self.grant_in(who, CurrencyBucket::Free, amount).await
    }

    pub async fn grant_in(&self, who: &str, bucket: CurrencyBucket, amount: i64) -> TxId {
        self.econ
            .admin()
            .grant_currency(
                &admin(),
                &realm(),
                &account(who),
                None,
                &gold(),
                bucket,
                None,
                amount,
                &key(),
            )
            .await
            .unwrap()
            .tx_id
    }

    pub async fn provider_grant(&self, provider: &str, who: &str, amount: i64) -> TxId {
        self.econ
            .admin()
            .grant_currency_with_provider(
                &admin(),
                &realm(),
                &ProviderTxId::new(provider).unwrap(),
                &account(who),
                None,
                &gold(),
                CurrencyBucket::Paid,
                None,
                amount,
                &key(),
            )
            .await
            .unwrap()
            .tx_id
    }

    pub async fn chargeback(&self, provider: &str) -> Result<ChargebackResult> {
        self.econ
            .admin()
            .execute_chargeback_clawback(
                &admin(),
                &realm(),
                &ProviderTxId::new(provider).unwrap(),
                false,
                &key(),
            )
            .await
    }

    pub async fn mint(&self, who: &str, template: &str, quantity: i64) -> InstanceId {
        self.mint_with(who, template, quantity, json!({})).await
    }

    pub async fn mint_with(
        &self,
        who: &str,
        template: &str,
        quantity: i64,
        metadata: serde_json::Value,
    ) -> InstanceId {
        self.econ
            .admin()
            .mint_item(
                &admin(),
                &realm(),
                &tpl(template),
                &account(who),
                None,
                &bag(),
                quantity,
                BindingPolicy::Unbound,
                metadata,
                &key(),
            )
            .await
            .unwrap()
            .instance_id
    }

    pub async fn item(&self, id: InstanceId) -> Option<ItemInstance> {
        self.econ.player().get_item(&realm(), id).await.unwrap()
    }

    pub async fn move_item(&self, from: &str, item: InstanceId, to: &str) -> Result<TxId> {
        let k = key();
        self.econ
            .player()
            .transfer_item(
                &realm(),
                &account(from),
                item,
                &account(to),
                None,
                &ContainerId::new("vault").unwrap(),
                None,
                &k,
            )
            .await?;
        Ok(self.tx_of(&k).await)
    }

    pub async fn pay(&self, from: &str, to: &str, amount: i64) -> Result<TxId> {
        self.econ
            .player()
            .transfer_currency(
                &realm(),
                &account(from),
                None,
                &account(to),
                None,
                &gold(),
                amount,
                SpendPriority::default(),
                &key(),
            )
            .await
            .map(|r| r.tx_id)
    }

    pub async fn balance(&self, who: &str) -> i64 {
        balance(&self.econ, who).await
    }

    pub async fn craft(&self, ore: InstanceId, units: i64, fee: i64) -> Result<CraftResult> {
        self.econ
            .player()
            .craft(&craft_request(ore, units, fee), &key())
            .await
    }

    /// Lists a fresh item of `seller` with a deposit of 5 (the seller must be able to pay it).
    pub async fn list(&self, seller: &str, price: i64) -> AuctionListing {
        let item = self.mint(seller, "sword", 1).await;
        self.list_item(seller, item, price).await
    }

    pub async fn list_item(&self, seller: &str, item: InstanceId, price: i64) -> AuctionListing {
        self.econ
            .player()
            .create_auction(
                &PostAuctionRequest {
                    realm_id: realm(),
                    seller_account_id: account(seller),
                    seller_character_id: None,
                    instance_id: item,
                    valuation_bucket: None,
                    currency_id: gold(),
                    starting_bid: price,
                    min_increment: 1,
                    buyout_price: Some(price * 2),
                    listing_deposit: 5,
                    deposit_spend_priority: SpendPriority::default(),
                    tax_bps: 1_000,
                    extend_on_late_bid_secs: 60,
                    expires_at: self.now() + Duration::hours(1),
                },
                &key(),
            )
            .await
            .unwrap()
    }

    pub async fn bid(&self, listing: ListingId, who: &str, amount: i64) -> TxId {
        let k = key();
        self.econ
            .player()
            .place_bid(
                &realm(),
                listing,
                &account(who),
                None,
                &bag(),
                amount,
                SpendPriority::default(),
                &k,
            )
            .await
            .unwrap();
        self.tx_of(&k).await
    }

    pub async fn buyout(&self, listing: ListingId, who: &str) -> TxId {
        let k = key();
        self.econ
            .player()
            .buyout_auction(
                &realm(),
                listing,
                &account(who),
                None,
                &bag(),
                SpendPriority::default(),
                &k,
            )
            .await
            .unwrap();
        self.tx_of(&k).await
    }

    pub async fn hold_payout(&self, listing: ListingId, hours: i64) {
        self.econ
            .admin()
            .set_auction_payout_hold(
                &admin(),
                &realm(),
                listing,
                self.now() + Duration::hours(hours),
            )
            .await
            .unwrap();
    }

    pub async fn open_trade(&self, from: &str, to: &str) -> (TradeSession, TxId) {
        let k = key();
        let trade = self
            .econ
            .player()
            .open_trade(
                &realm(),
                &account(from),
                None,
                &account(to),
                None,
                Duration::hours(1),
                &k,
            )
            .await
            .unwrap();
        (trade, self.tx_of(&k).await)
    }

    pub async fn offer_item(&self, trade: TradeId, who: &str, item: InstanceId) -> TxId {
        let k = key();
        self.econ
            .player()
            .add_trade_item(&realm(), &account(who), trade, item, &k)
            .await
            .unwrap();
        self.tx_of(&k).await
    }

    pub async fn offer_gold(&self, trade: TradeId, who: &str, amount: i64) -> TxId {
        let k = key();
        self.econ
            .player()
            .set_trade_currency(
                &realm(),
                &account(who),
                trade,
                &gold(),
                amount,
                SpendPriority::default(),
                &k,
            )
            .await
            .unwrap();
        self.tx_of(&k).await
    }

    pub async fn confirm(&self, trade: TradeId, who: &str) -> TxId {
        let k = key();
        let revision: i64 = stmt::query_scalar(
            &self
                .econ
                .sql("SELECT revision FROM {{S}}.trade_sessions WHERE trade_id = $1"),
        )
        .bind(trade.as_uuid())
        .fetch_one(self.econ.pool())
        .await
        .unwrap();
        self.econ
            .player()
            .confirm_trade(&realm(), &account(who), trade, revision, &k)
            .await
            .unwrap();
        self.tx_of(&k).await
    }

    /// Confirms for both sides and commits.
    pub async fn commit_trade(&self, trade: TradeId, one: &str, other: &str) -> TxId {
        self.confirm(trade, one).await;
        self.confirm(trade, other).await;
        let revision: i64 = stmt::query_scalar(
            &self
                .econ
                .sql("SELECT revision FROM {{S}}.trade_sessions WHERE trade_id = $1"),
        )
        .bind(trade.as_uuid())
        .fetch_one(self.econ.pool())
        .await
        .unwrap();
        let k = key();
        self.econ
            .player()
            .commit_trade(&realm(), &account(one), trade, revision, &k)
            .await
            .unwrap();
        self.tx_of(&k).await
    }

    pub async fn rollback(&self, tx: TxId, mode: RollbackMode) -> Result<RollbackReport> {
        self.rollback_as(tx, mode, &key()).await
    }

    pub async fn rollback_as(
        &self,
        tx: TxId,
        mode: RollbackMode,
        k: &IdempotencyKey,
    ) -> Result<RollbackReport> {
        self.econ
            .admin()
            .rollback_tx(&admin(), &realm(), tx, mode, k)
            .await
    }

    /// Transaction that recorded events under an idempotency key.
    pub async fn tx_of(&self, k: &IdempotencyKey) -> TxId {
        let id: Uuid =
            stmt::query_scalar(&self.econ.sql(
                "SELECT tx_id FROM {{S}}.economy_event_log WHERE idempotency_key = $1 LIMIT 1",
            ))
            .bind(k.as_str())
            .fetch_one(self.econ.pool())
            .await
            .unwrap();
        TxId::from_uuid(id)
    }

    /// Transaction of the latest event of a type.
    pub async fn last_tx(&self, event_type: EventType) -> TxId {
        let id: Uuid = stmt::query_scalar(&self.econ.sql(
            "SELECT tx_id FROM {{S}}.economy_event_log WHERE event_type = $1 \
             ORDER BY occurred_at DESC, event_id DESC LIMIT 1",
        ))
        .bind(event_type.as_str())
        .fetch_one(self.econ.pool())
        .await
        .unwrap();
        TxId::from_uuid(id)
    }

    /// Everything players own: items without version and lock, and non-zero balances.
    pub async fn assets(&self) -> BTreeMap<String, String> {
        let rows: Vec<(String, String)> = stmt::query_as(&self.econ.sql(
            "SELECT 'item ' || instance_id, \
                    (to_jsonb(i) - 'version' - 'lock_kind' - 'lock_ref' - 'lock_expires_at')::TEXT \
             FROM {{S}}.item_instances i \
             UNION ALL \
             SELECT CASE WHEN account_id = 'system' THEN 'system ' || currency_id ELSE account_key END, \
                    sum(balance)::TEXT \
             FROM {{S}}.currency_accounts GROUP BY 1 HAVING sum(balance) <> 0",
        ))
        .fetch_all(self.econ.pool())
        .await
        .unwrap();
        rows.into_iter().collect()
    }

    /// Digest of every row of every table, to prove that a call wrote nothing at all.
    pub async fn digest(&self) -> BTreeMap<String, String> {
        let tables = texts(
            &self.econ,
            "SELECT c.relname::TEXT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = '{{S}}' AND c.relkind IN ('r', 'p') AND NOT c.relispartition",
        )
        .await;
        let mut out = BTreeMap::new();
        for table in tables {
            let digest = texts(
                &self.econ,
                &format!(
                    "SELECT count(*) || ':' || COALESCE(md5(string_agg(t::TEXT, '|' ORDER BY t::TEXT)), '') \
                     FROM {{{{S}}}}.\"{table}\" t"
                ),
            )
            .await;
            out.insert(table, digest[0].clone());
        }
        out
    }

    /// Asserts that `tx` cannot be rolled back in any mode, that trying writes nothing, and that
    /// the dry run says why.
    pub async fn assert_refused(&self, tx: TxId, context: &str) {
        let before = self.digest().await;
        let dry = self.rollback(tx, RollbackMode::DryRun).await.unwrap();
        assert!(!dry.executed, "{context}");
        assert!(!dry.hard_blocking_reasons.is_empty(), "{context}: {dry:?}");
        for mode in [RollbackMode::Strict, RollbackMode::Compensating] {
            let result = self.rollback(tx, mode).await;
            assert!(
                matches!(&result, Err(e) if e.code() == "RollbackBlocked"),
                "{context} {mode}: {result:?}"
            );
        }
        assert_eq!(self.digest().await, before, "{context} wrote something");
    }
}

pub fn craft_request(ore: InstanceId, units: i64, fee: i64) -> CraftRequest {
    CraftRequest {
        realm_id: realm(),
        account_id: account("smith"),
        character_id: None,
        recipe_id: "sword".to_string(),
        inputs: vec![CraftItemInput {
            template_id: tpl("ore"),
            instance_ids: vec![ore],
            total_quantity: units,
        }],
        catalysts: vec![],
        currency_fees: vec![CraftCurrencyFee {
            currency_id: gold(),
            amount: fee,
            priority: SpendPriority::default(),
        }],
        outputs: vec![CraftOutputSpec {
            template_id: tpl("sword"),
            quantity: 1,
            binding_policy: BindingPolicy::Unbound,
            container_id: bag(),
            metadata: json!({}),
        }],
        rng_seed: None,
    }
}
