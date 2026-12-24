//! Market scenarios on a virtual clock.

use super::*;

/// Engine whose clock only moves when told to.
pub struct World {
    pub econ: PgEconomy,
    pub clock: Arc<VirtualClock>,
}

/// Whole seconds, so timestamps survive a round trip through PostgreSQL unchanged.
pub fn whole_second_now() -> DateTime<Utc> {
    DateTime::from_timestamp(Utc::now().timestamp(), 0).unwrap()
}

impl World {
    pub async fn new(url: &str, prefix: &str) -> Self {
        Self::with(url, config(prefix)).await
    }

    pub async fn with(url: &str, cfg: PgConfig) -> Self {
        let clock = Arc::new(VirtualClock::new(whole_second_now()));
        let econ = connect(url, cfg).await.with_clock(clock.clone());
        econ.migrate().await.unwrap();
        Self { econ, clock }
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    pub fn in_hours(&self, hours: i64) -> DateTime<Utc> {
        self.now() + Duration::hours(hours)
    }

    pub async fn finish(self) {
        let report = self.econ.admin().verify_invariants().await.unwrap();
        assert!(report.is_ok(), "{:?}", report.violations);
        drop_schema(&self.econ).await;
    }

    /// A one hour listing without buyout, deposit, tax, or soft close.
    pub fn listing(&self, seller: &str, item: &ItemInstance) -> PostAuctionRequest {
        PostAuctionRequest {
            realm_id: realm(),
            seller_account_id: account(seller),
            seller_character_id: None,
            instance_id: item.instance_id,
            valuation_bucket: None,
            currency_id: gold(),
            starting_bid: 100,
            min_increment: 1,
            buyout_price: None,
            listing_deposit: 0,
            deposit_spend_priority: SpendPriority::default(),
            tax_bps: 0,
            extend_on_late_bid_secs: 0,
            expires_at: self.in_hours(1),
        }
    }

    pub async fn post(&self, request: &PostAuctionRequest) -> Result<AuctionListing> {
        self.econ.player().create_auction(request, &key()).await
    }

    /// Mints an item for `seller` and lists it after `edit` adjusted the request.
    pub async fn list(
        &self,
        seller: &str,
        edit: impl FnOnce(&mut PostAuctionRequest),
    ) -> AuctionListing {
        let item = mint(&self.econ, seller).await;
        let mut request = self.listing(seller, &item);
        edit(&mut request);
        self.post(&request).await.unwrap()
    }

    pub async fn buyout(&self, listing: ListingId, buyer: &str) -> Result<AuctionSettlementResult> {
        self.econ
            .player()
            .buyout_auction(
                &realm(),
                listing,
                &account(buyer),
                None,
                &bag(),
                SpendPriority::default(),
                &key(),
            )
            .await
    }

    pub async fn auction(&self, listing: ListingId) -> AuctionListing {
        self.econ
            .player()
            .get_auction(&realm(), listing)
            .await
            .unwrap()
            .unwrap()
    }

    pub async fn open(&self, from: &str, to: &str, ttl: Duration) -> Result<TradeSession> {
        self.econ
            .player()
            .open_trade(
                &realm(),
                &account(from),
                None,
                &account(to),
                None,
                ttl,
                &key(),
            )
            .await
    }

    pub async fn offer(
        &self,
        trade: TradeId,
        who: &str,
        amount: i64,
        priority: SpendPriority,
    ) -> Result<TradeSession> {
        self.econ
            .player()
            .set_trade_currency(
                &realm(),
                &account(who),
                trade,
                &gold(),
                amount,
                priority,
                &key(),
            )
            .await
    }

    /// Confirms both sides and commits.
    pub async fn commit(&self, trade: &TradeSession) -> Result<TradeSession> {
        let p = self.econ.player();
        for side in [&trade.initiator, &trade.counterparty] {
            p.confirm_trade(
                &realm(),
                &side.account_id,
                trade.trade_id,
                trade.revision,
                &key(),
            )
            .await?;
        }
        p.commit_trade(
            &realm(),
            &trade.initiator.account_id,
            trade.trade_id,
            trade.revision,
            &key(),
        )
        .await
    }

    pub async fn item(&self, item: &ItemInstance) -> ItemInstance {
        self.econ
            .player()
            .get_item(&realm(), item.instance_id)
            .await
            .unwrap()
            .unwrap()
    }

    pub async fn pause_auctions(&self, paused: bool) {
        self.econ
            .admin()
            .set_auctions_paused(&admin(), &realm(), paused)
            .await
            .unwrap();
    }

    pub async fn pause_trading(&self, paused: bool) {
        self.econ
            .admin()
            .set_trading_paused(&admin(), &realm(), paused)
            .await
            .unwrap();
    }
}

/// Grants into a specific bucket.
pub async fn grant_bucket(
    econ: &PgEconomy,
    who: &str,
    bucket: CurrencyBucket,
    expires_at: Option<DateTime<Utc>>,
    amount: i64,
) {
    econ.admin()
        .grant_currency(
            &admin(),
            &realm(),
            &account(who),
            None,
            &gold(),
            bucket,
            expires_at,
            amount,
            &key(),
        )
        .await
        .unwrap();
}

/// Leaves `who` owing `amount` by clawing back a purchase that was already spent.
pub async fn put_in_debt(econ: &PgEconomy, who: &str, amount: i64) {
    let provider = ProviderTxId::new(Uuid::new_v4().to_string()).unwrap();
    econ.admin()
        .grant_currency_with_provider(
            &admin(),
            &realm(),
            &provider,
            &account(who),
            None,
            &gold(),
            CurrencyBucket::Paid,
            None,
            amount,
            &key(),
        )
        .await
        .unwrap();
    econ.player()
        .transfer_currency(
            &realm(),
            &account(who),
            None,
            &account("sink"),
            None,
            &gold(),
            amount,
            SpendPriority::PaidBeforeFree,
            &key(),
        )
        .await
        .unwrap();
    econ.admin()
        .execute_chargeback_clawback(&admin(), &realm(), &provider, false, &key())
        .await
        .unwrap();
}

/// Balance of one bucket of the account-wide wallet of `who`.
pub async fn bucket_balance(econ: &PgEconomy, who: &str, bucket: CurrencyBucket) -> i64 {
    count(
        econ,
        &format!(
            "SELECT COALESCE(SUM(c.balance), 0)::BIGINT FROM {{{{S}}}}.currency_accounts c \
             JOIN {{{{S}}}}.subject_identities s ON s.subject_id::TEXT = c.account_id \
             WHERE s.external_account_id = '{who}' AND c.bucket = '{}'",
            bucket.as_str()
        ),
    )
    .await
}
