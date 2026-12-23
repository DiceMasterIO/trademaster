/** A numeric argument: a safe integer `number` or a 64-bit `bigint`. Fractions, `NaN`,
 * infinities and unsafe integers are refused. */
export type AmountInput = number | bigint;

/** An integer result: a `number` while it is safe, otherwise a `bigint`. The same rule
 * applies to every integer inside a returned object, including item metadata. */
export type Amount = number | bigint;

/** Engine error codes. More may be added. */
export type ErrorCode =
  | 'InvalidInput' | 'InsufficientFunds' | 'IdempotencyConflict' | 'NotFound'
  | 'UnauthorizedOwner' | 'StaleVersion' | 'StaleTradeRevision' | 'InvalidTradeState'
  | 'ItemBound' | 'ItemAlreadyLocked' | 'ItemNotLocked' | 'LockOwnerMismatch' | 'CapExceeded'
  | 'CircuitBreakerActive' | 'AccountFrozen' | 'TemplateRetired' | 'InsufficientQuantity'
  | 'StackMergeMismatch' | 'Overflow' | 'PreparedTokenExpired' | 'InvalidAuctionState'
  | 'BidTooLow' | 'RollbackBlocked' | 'AlreadyClawedBack' | 'Busy' | 'Internal';

/** Thrown by synchronous methods and used to reject promises. */
export class TradeMasterError extends Error {
  private constructor();
  readonly name: 'TradeMasterError';
  readonly code: ErrorCode;
  /** Structured fields of the error, e.g. `required` and `available`. */
  readonly details: Record<string, unknown>;
  /** `true` when the same call may succeed if tried again shortly (`Busy`). */
  readonly retryable: boolean;
}

/** An error carried inside a report; same fields as a thrown `TradeMasterError`. */
export interface ReportedError {
  code: ErrorCode;
  message: string;
  details: Record<string, unknown>;
  retryable: boolean;
}

/** Holds the payout of a sale that skipped several cheaper identical listings. */
export interface PayoutScreeningOptions {
  enabled?: boolean;
  minCheaperListings?: AmountInput;
  /** Price over the lowest competing one, in basis points (50000 = 5x). */
  minPriceRatioBps?: AmountInput;
  holdSecs?: AmountInput;
}

/** Options of the `MemoryEngine` constructor. Unknown keys are errors. */
export interface MemoryOptions {
  maxOpenTradesPerCharacter?: AmountInput;
  maxActiveListingsPerAccount?: AmountInput;
  maxTradeTtlSecs?: AmountInput;
  maxAuctionDurationSecs?: AmountInput;
  auctionPayoutReviewWindowSecs?: AmountInput;
  payoutScreening?: PayoutScreeningOptions;
  idempotencyTtlSecs?: AmountInput;
  preparedTokenTtlSecs?: AmountInput;
  defaultTradeReceiveContainer?: string;
  deterministicIds?: boolean;
}

/** Options of `PgEconomy.connect`. Unknown keys are errors. */
export interface ConnectOptions {
  schema?: string;
  maxConnections?: AmountInput;
  pgbouncerTransactionPooling?: boolean;
  lockTimeoutMs?: AmountInput;
  statementTimeoutMs?: AmountInput;
  maintenanceStatementTimeoutMs?: AmountInput;
  minConnections?: AmountInput;
  acquireTimeoutMs?: AmountInput;
  idleConnectionTimeoutMs?: AmountInput;
  maxConnectionLifetimeMs?: AmountInput;
  idleInTransactionTimeoutMs?: AmountInput;
  playerOperationTimeoutMs?: AmountInput;
  maxTransientRetries?: AmountInput;
  retryBaseBackoffMs?: AmountInput;
  maxOpenTradesPerCharacter?: AmountInput;
  maxActiveListingsPerAccount?: AmountInput;
  maxTradeTtlSecs?: AmountInput;
  maxAuctionDurationSecs?: AmountInput;
  /** Holds every auction payout this long; 0 disables. */
  auctionPayoutReviewWindowSecs?: AmountInput;
  payoutScreening?: PayoutScreeningOptions;
  rejectedAttemptRetentionSecs?: AmountInput;
  outboxRetentionSecs?: AmountInput;
  closedEscrowRetentionSecs?: AmountInput;
  idempotencyTtlSecs?: AmountInput;
  preparedTokenTtlSecs?: AmountInput;
  defaultTradeReceiveContainer?: string;
  serverNodeId?: string;
}

export type PlayerMethod =
  | 'spendableBalance' | 'getItem' | 'getAuction' | 'transferCurrency' | 'transferItem'
  | 'prepareTransferItem' | 'commitPreparedTransfer' | 'splitItem' | 'mergeItems'
  | 'updateMetadata' | 'lockItem' | 'unlockItem' | 'openTrade' | 'addTradeItem'
  | 'removeTradeItem' | 'setTradeCurrency' | 'confirmTrade' | 'commitTrade'
  | 'prepareTradeCommit' | 'commitPreparedTrade' | 'cancelTrade' | 'craft' | 'prepareCraft'
  | 'commitPreparedCraft' | 'createAuction' | 'placeBid' | 'buyoutAuction'
  | 'prepareAuctionBuyout' | 'commitPreparedAuctionBuyout' | 'cancelAuction' | 'searchAuctions'
  | 'bindItem';
export type AdminMethod =
  | 'grantCurrency' | 'grantCurrencyWithProvider' | 'mintItem' | 'burnItem' | 'forceUnlockItem'
  | 'setTemplateRule' | 'setTradingPaused' | 'setAuctionsPaused' | 'setAccountQuarantine'
  | 'setAuctionPayoutHold' | 'anonymizeSubject' | 'rollbackTx' | 'executeChargebackClawback'
  | 'verifyInvariants' | 'extendAuctionPayoutHold' | 'patchTemplateRule';
export type SweeperMethod =
  | 'sweepExpiredTrades' | 'sweepExpiredLocks' | 'sweepExpiredAuctions'
  | 'sweepDueAuctionPayouts';
export type DebugMethod = 'debugTrade' | 'debugListing' | 'traceItem' | 'debugPlayer';
export type MemorySweeperMethod = SweeperMethod | 'pruneIdempotencyKeys';
export type PgAdminMethod =
  | AdminMethod | 'resetMarketBaseline' | 'writeBalanceCheckpoints' | 'rebaseLedgerTotals';
export type PgSweeperMethod =
  | SweeperMethod | 'maintainSingleton' | 'detachExpiredPartitions' | 'sweepAll'
  | 'listDetachedPartitions' | 'detachPartitions' | 'exportDetachedPartition'
  | 'dropDetachedPartition' | 'archiveExpiredPartitions';

export interface TemplateRule {
  realm_id: string;
  template_id: string;
  max_stack_size: Amount;
  binding_policy: BindingPolicy;
  retired: boolean;
  frozen: boolean;
}

export interface OutboxCursor {
  tx_xid: Amount;
  outbox_id: string;
}

export type EventType =
  | 'ItemMinted' | 'ItemSplit' | 'ItemMerged' | 'ItemMovedContainer' | 'ItemMetadataPatched'
  | 'ItemLocked' | 'ItemUnlocked' | 'ItemBound' | 'ItemBurned' | 'CurrencyGranted'
  | 'CurrencyTransferred' | 'TradeOpened' | 'TradeItemAdded' | 'TradeItemRemoved'
  | 'TradeCurrencySet' | 'TradeRevisionBumped' | 'TradeConfirmed' | 'TradeUnconfirmed'
  | 'TradeCommitted' | 'TradeCancelled' | 'TradeExpired' | 'CircuitBreakerUpdated'
  | 'TemplateRuleUpdated' | 'AccountQuarantined' | 'SubjectAnonymized' | 'ItemCrafted'
  | 'AuctionPosted' | 'AuctionBidPlaced' | 'AuctionOutbidRefunded' | 'AuctionSoftCloseExtended'
  | 'AuctionBuyout' | 'AuctionCancelled' | 'AuctionExpired' | 'AuctionPayoutHeld'
  | 'AuctionPayoutSettled' | 'RollbackExecuted' | 'ChargebackClawback' | 'MarketBaselineReset'
  | 'LedgerTotalsRebased' | 'RiskFlagCreated' | 'RiskFlagEscalated'
  | 'RiskFlagResolved';

export interface OutboxDelivery {
  event: {
    outbox_id: string;
    schema_version: number;
    occurred_at: string;
    realm_id: string;
    event_type: EventType;
    aggregate_type: string;
    aggregate_id: string;
    payload: Record<string, unknown>;
  };
  cursor: OutboxCursor;
}

/**
 * Commit-ordered, at-least-once outbox consumption. The same event can arrive again, so
 * deduplicate on `event.outbox_id`.
 */
export interface OutboxView {
  register(consumerId: string): Promise<void>;
  unregister(consumerId: string): Promise<boolean>;
  /** Up to `limit` (1-1000, default 100) events after the cursor; does not move it. */
  poll(consumerId: string, limit?: AmountInput | null): Promise<OutboxDelivery[]>;
  /** `false` when the consumer was already at least that far. */
  ack(consumerId: string, cursor: OutboxCursor): Promise<boolean>;
}

export interface SweepStepReport {
  completed: number;
  failures: Array<{
    realm_id: string;
    entity_id: string;
    error: ReportedError;
    attempts: number;
    next_attempt_at: string;
  }>;
  /** Set when the sweep stopped early. */
  error: ReportedError | null;
}

export interface MaintenanceReport {
  acquired_lock: boolean;
  partitions_created: number;
  idempotency_keys_pruned: Amount;
  rejected_attempts_pruned: Amount;
  outbox_events_pruned: Amount;
  escrow_accounts_pruned: Amount;
  sweep_failures_pruned: Amount;
  used_tokens_pruned: Amount;
  erasures_completed: Amount;
  step_errors: Array<{ step: string; error: ReportedError }>;
}

export interface SweepSummary {
  /** `true` only when nothing failed. */
  ok: boolean;
  trades: SweepStepReport;
  auctions: SweepStepReport;
  payouts: SweepStepReport;
  locks: SweepStepReport;
  maintenance: MaintenanceReport;
  maintenance_error: ReportedError | null;
}

export interface PartitionFailure {
  table_name: string;
  step: 'detach' | 'export' | 'verify' | 'drop' | 'manifest';
  error: ReportedError;
}

export interface PartitionDetachReport {
  detached: string[];
  failures: PartitionFailure[];
}

export interface ArchivedPartitionArtifact {
  schema: string;
  table_name: string;
  format: 'ndjson+gzip' | 'ndjson';
  file_path: string;
  manifest_path: string;
  row_count: Amount;
  bytes_written: Amount;
  sha256: string;
  content_sha256: string;
  exported_at: string;
  dropped: boolean;
}

export interface ArchiveOptions {
  outputDir: string;
  /** Default 90. */
  retentionDays?: AmountInput;
  /** Default true. */
  compressGzip?: boolean;
  /** Default false. */
  dropAfterExport?: boolean;
  /** Default true. */
  includeAlreadyDetached?: boolean;
}

export interface PartitionArchiveReport {
  schema: string;
  retention_days: number;
  detached_now: string[];
  archived: ArchivedPartitionArtifact[];
  dropped: string[];
  /** Check this even though the call resolved. */
  failures: PartitionFailure[];
}

export interface LedgerRebaseReport {
  realm_id: string;
  executed: boolean;
  history_starts_at: string | null;
  accounts_adjusted: Amount;
  accounts_not_eligible: Amount;
  adjustments: Array<{ account_key: string; currency_id: string; adjustment: Amount }>;
}

export type PayoutHoldReason = 'listing_hold' | 'review_window' | 'order_book_skip';

export interface AuctionSettlementResult {
  listing: Record<string, unknown>;
  delivered_item: Record<string, unknown>;
  seller_net_payout: Amount;
  tax_burned: Amount;
  deposit_refunded: Amount;
  payout_held: boolean;
  payout_hold_reasons: PayoutHoldReason[];
}

/** A token from a `prepare*` method. Any change to it makes the commit fail. */
export type PreparedToken = Record<string, unknown> & { signature: string };

export type CurrencyBucket = 'paid' | 'free' | 'promo_expiring';
export type SpendPriority = 'soonest_expiring_first' | 'free_before_paid' | 'paid_before_free';
export type BindingPolicy = 'unbound' | 'bind_on_equip' | 'account_bound' | 'character_bound';
export type MetadataPatchMode = 'merge_patch' | 'replace';
export type RollbackMode = 'dry_run' | 'strict' | 'compensating';
export type RiskFlagStatus = 'open' | 'investigating' | 'dismissed' | 'confirmed';

export interface CraftItemInput {
  template_id: string;
  instance_ids: string[];
  total_quantity: AmountInput;
}

export interface CraftCatalyst {
  instance_id: string;
  required_template_id: string;
}

export interface CraftCurrencyFee {
  currency_id: string;
  amount: AmountInput;
  priority: SpendPriority;
}

export interface CraftOutputSpec {
  template_id: string;
  container_id: string;
  quantity: AmountInput;
  binding_policy: BindingPolicy;
  metadata: Record<string, unknown>;
}

export interface CraftRequest {
  realm_id: string;
  account_id: string;
  character_id?: string | null;
  recipe_id: string;
  inputs: CraftItemInput[];
  catalysts: CraftCatalyst[];
  currency_fees: CraftCurrencyFee[];
  outputs: CraftOutputSpec[];
  rng_seed?: string | null;
}

export interface PostAuctionRequest {
  realm_id: string;
  seller_account_id: string;
  seller_character_id?: string | null;
  instance_id: string;
  valuation_bucket?: string | null;
  currency_id: string;
  starting_bid: AmountInput;
  min_increment: AmountInput;
  buyout_price?: AmountInput | null;
  listing_deposit: AmountInput;
  deposit_spend_priority: SpendPriority;
  tax_bps: AmountInput;
  extend_on_late_bid_secs: AmountInput;
  expires_at: string;
}

export interface AuctionSearchFilter {
  realm_id: string;
  template_id?: string | null;
  valuation_bucket?: string | null;
  currency_id?: string | null;
  max_buyout_price?: AmountInput | null;
  metadata_contains?: Record<string, unknown> | null;
  limit?: AmountInput | null;
  /** Position of the last row of the previous page. */
  after?: AuctionSearchCursor | null;
}

/** Copy these three fields from the last row; the whole row is refused. */
export interface AuctionSearchCursor {
  current_price: AmountInput;
  expires_at: string;
  listing_id: string;
}

export interface InvariantReport {
  items_checked: number;
  accounts_checked: number;
  ledger_entries_checked: number;
  trades_checked: number;
  auctions_checked: number;
  /** Lists at most 100 violations of each kind; see `violation_counts` for the full numbers. */
  violations: Array<Record<string, unknown>>;
  violation_counts: Record<string, number>;
  possibly_shared_accounts: number;
}

export function version(): string;

export class MemoryEngine {
  constructor(startTime?: string | null, options?: MemoryOptions);
  constructor(
    startTime?: string | null,
    maxOpenTradesPerAccount?: AmountInput | null,
    maxActiveListingsPerAccount?: AmountInput | null,
    preparedTokenTtlSecs?: AmountInput | null,
  );
  player(): Pick<MemoryEngine, PlayerMethod>;
  admin(): Pick<MemoryEngine, AdminMethod>;
  sweeper(): Pick<MemoryEngine, MemorySweeperMethod>;
  debug(): Pick<MemoryEngine, DebugMethod>;
  advanceTimeSecs(seconds: AmountInput): string;
  nowIso(): string;
  stateFingerprint(): string;
  verifyInvariants(): InvariantReport;
  spendableBalance(
    realmId: string,
    accountId: string,
    currencyId: string,
    characterId?: string | null,
  ): Amount;
  getItem(realmId: string, instanceId: string): Record<string, unknown> | null;
  getAuction(realmId: string, listingId: string): Record<string, unknown> | null;
  grantCurrency(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    bucket?: CurrencyBucket | null,
    characterId?: string | null,
    expiresAt?: string | null,
  ): Record<string, unknown>;
  grantCurrencyWithProvider(
    operatorId: string,
    reason: string,
    realmId: string,
    providerTxId: string,
    accountId: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    bucket?: CurrencyBucket | null,
    characterId?: string | null,
    expiresAt?: string | null,
  ): Record<string, unknown>;
  transferCurrency(
    realmId: string,
    fromAccount: string,
    toAccount: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    priority?: SpendPriority | null,
    fromCharacter?: string | null,
    toCharacter?: string | null,
  ): Record<string, unknown>;
  mintItem(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    accountId: string,
    containerId: string,
    quantity: AmountInput,
    idempotencyKey: string,
    bindingPolicy?: BindingPolicy | null,
    metadata?: Record<string, unknown> | null,
    characterId?: string | null,
  ): Record<string, unknown>;
  burnItem(
    operatorId: string,
    reason: string,
    realmId: string,
    instanceId: string,
    quantity: AmountInput,
    idempotencyKey: string,
  ): Record<string, unknown> | null;
  transferItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    toAccount: string,
    toContainer: string,
    idempotencyKey: string,
    toCharacter?: string | null,
    expectedVersion?: AmountInput | null,
  ): Record<string, unknown>;
  prepareTransferItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    toAccount: string,
    toContainer: string,
    toCharacter?: string | null,
  ): PreparedToken;
  commitPreparedTransfer(
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Record<string, unknown>;
  splitItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    splitQty: AmountInput,
    idempotencyKey: string,
  ): Record<string, unknown>;
  mergeItems(
    realmId: string,
    actorAccount: string,
    sourceId: string,
    targetId: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  updateMetadata(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    expectedVersion: AmountInput,
    patchValue: unknown,
    idempotencyKey: string,
    mode?: MetadataPatchMode | null,
    affectQuantity?: AmountInput | null,
  ): Record<string, unknown>;
  lockItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    lockKind: string,
    lockRef: string,
    idempotencyKey: string,
    expiresAt?: string | null,
  ): Record<string, unknown>;
  bindItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    characterId: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  unlockItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    lockRef: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  forceUnlockItem(
    operatorId: string,
    reason: string,
    realmId: string,
    instanceId: string,
  ): Record<string, unknown>;
  openTrade(
    realmId: string,
    initiatorAccount: string,
    counterpartyAccount: string,
    ttlSecs: AmountInput,
    idempotencyKey: string,
    initiatorCharacter?: string | null,
    counterpartyCharacter?: string | null,
    initiatorReceiveContainer?: string | null,
    counterpartyReceiveContainer?: string | null,
  ): Record<string, unknown>;
  addTradeItem(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    instanceId: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  removeTradeItem(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    instanceId: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  setTradeCurrency(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): Record<string, unknown>;
  confirmTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: AmountInput,
    idempotencyKey: string,
  ): Record<string, unknown>;
  commitTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: AmountInput,
    idempotencyKey: string,
  ): Record<string, unknown>;
  prepareTradeCommit(
    realmId: string,
    tradeId: string,
    expectedRevision: AmountInput,
  ): PreparedToken;
  commitPreparedTrade(
    actorAccount: string,
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Record<string, unknown>;
  cancelTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  craft(request: CraftRequest, idempotencyKey: string): Record<string, unknown>;
  prepareCraft(request: CraftRequest): PreparedToken;
  commitPreparedCraft(
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Record<string, unknown>;
  createAuction(request: PostAuctionRequest, idempotencyKey: string): Record<string, unknown>;
  placeBid(
    realmId: string,
    listingId: string,
    bidderAccount: string,
    receiveContainer: string,
    bidAmount: AmountInput,
    idempotencyKey: string,
    priority?: SpendPriority | null,
    bidderCharacter?: string | null,
  ): Record<string, unknown>;
  buyoutAuction(
    realmId: string,
    listingId: string,
    buyerAccount: string,
    receiveContainer: string,
    idempotencyKey: string,
    priority?: SpendPriority | null,
    buyerCharacter?: string | null,
  ): AuctionSettlementResult;
  prepareAuctionBuyout(
    realmId: string,
    listingId: string,
    buyerAccount: string,
    receiveContainer: string,
    buyerCharacter?: string | null,
  ): PreparedToken;
  commitPreparedAuctionBuyout(
    token: Record<string, unknown>,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): AuctionSettlementResult;
  cancelAuction(
    realmId: string,
    listingId: string,
    sellerAccount: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  searchAuctions(filter: AuctionSearchFilter): Array<Record<string, unknown>>;
  /** Creates or replaces a rule; every field is required. */
  setTemplateRule(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    maxStackSize: AmountInput,
    bindingPolicy: BindingPolicy,
    retired: boolean,
    frozen: boolean,
  ): void;
  /** Changes only the given fields. A template without a rule needs all of them. */
  patchTemplateRule(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    maxStackSize?: AmountInput | null,
    bindingPolicy?: BindingPolicy | null,
    retired?: boolean | null,
    frozen?: boolean | null,
  ): TemplateRule;
  setTradingPaused(operatorId: string, reason: string, realmId: string, paused: boolean): void;
  setAuctionsPaused(operatorId: string, reason: string, realmId: string, paused: boolean): void;
  setAccountQuarantine(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
    quarantined: boolean,
  ): void;
  setAuctionPayoutHold(
    operatorId: string,
    reason: string,
    realmId: string,
    listingId: string,
    holdUntil: string,
  ): Record<string, unknown>;
  /** Like `setAuctionPayoutHold`, but never shortens a hold. */
  extendAuctionPayoutHold(
    operatorId: string,
    reason: string,
    realmId: string,
    listingId: string,
    holdUntil: string,
  ): Record<string, unknown>;
  anonymizeSubject(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
  ): Record<string, unknown>;
  rollbackTx(
    operatorId: string,
    reason: string,
    realmId: string,
    targetTxId: string,
    mode: RollbackMode,
    idempotencyKey: string,
  ): Record<string, unknown>;
  executeChargebackClawback(
    operatorId: string,
    reason: string,
    realmId: string,
    providerTxId: string,
    idempotencyKey: string,
    autoQuarantine?: boolean | null,
  ): Record<string, unknown>;
  sweepExpiredTrades(batchSize?: AmountInput | null): number;
  sweepExpiredLocks(): number;
  sweepExpiredAuctions(batchSize?: AmountInput | null): number;
  sweepDueAuctionPayouts(batchSize?: AmountInput | null): number;
  pruneIdempotencyKeys(): number;
  debugTrade(
    realmId: string,
    tradeId: string,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Record<string, unknown>;
  debugListing(
    realmId: string,
    listingId: string,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Record<string, unknown>;
  traceItem(
    realmId: string,
    instanceId: string,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Record<string, unknown>;
  debugPlayer(
    realmId: string,
    accountId: string,
    fromTs?: string | null,
    toTs?: string | null,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Record<string, unknown>;
}

export class PgEconomy {
  private constructor();
  static connect(databaseUrl: string, options?: ConnectOptions): Promise<PgEconomy>;
  static connect(
    databaseUrl: string,
    schema?: string | null,
    maxConnections?: AmountInput | null,
    pgbouncerTransactionPooling?: boolean | null,
  ): Promise<PgEconomy>;
  player(): Pick<PgEconomy, PlayerMethod>;
  admin(): Pick<PgEconomy, PgAdminMethod>;
  sweeper(): Pick<PgEconomy, PgSweeperMethod>;
  outbox(): OutboxView;
  debug(): Pick<PgEconomy, DebugMethod>;
  schema(): string;
  migrate(): Promise<void>;
  verifyInvariants(): Promise<InvariantReport>;
  writeBalanceCheckpoints(): Promise<Array<Record<string, unknown>>>;
  spendableBalance(
    realmId: string,
    accountId: string,
    currencyId: string,
    characterId?: string | null,
  ): Promise<Amount>;
  getItem(realmId: string, instanceId: string): Promise<Record<string, unknown> | null>;
  getAuction(realmId: string, listingId: string): Promise<Record<string, unknown> | null>;
  grantCurrency(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    bucket?: CurrencyBucket | null,
    characterId?: string | null,
    expiresAt?: string | null,
  ): Promise<Record<string, unknown>>;
  grantCurrencyWithProvider(
    operatorId: string,
    reason: string,
    realmId: string,
    providerTxId: string,
    accountId: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    bucket?: CurrencyBucket | null,
    characterId?: string | null,
    expiresAt?: string | null,
  ): Promise<Record<string, unknown>>;
  transferCurrency(
    realmId: string,
    fromAccount: string,
    toAccount: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    priority?: SpendPriority | null,
    fromCharacter?: string | null,
    toCharacter?: string | null,
  ): Promise<Record<string, unknown>>;
  mintItem(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    accountId: string,
    containerId: string,
    quantity: AmountInput,
    idempotencyKey: string,
    bindingPolicy?: BindingPolicy | null,
    metadata?: Record<string, unknown> | null,
    characterId?: string | null,
  ): Promise<Record<string, unknown>>;
  burnItem(
    operatorId: string,
    reason: string,
    realmId: string,
    instanceId: string,
    quantity: AmountInput,
    idempotencyKey: string,
  ): Promise<Record<string, unknown> | null>;
  transferItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    toAccount: string,
    toContainer: string,
    idempotencyKey: string,
    toCharacter?: string | null,
    expectedVersion?: AmountInput | null,
  ): Promise<Record<string, unknown>>;
  prepareTransferItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    toAccount: string,
    toContainer: string,
    toCharacter?: string | null,
  ): Promise<PreparedToken>;
  commitPreparedTransfer(
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  splitItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    splitQty: AmountInput,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  mergeItems(
    realmId: string,
    actorAccount: string,
    sourceId: string,
    targetId: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  updateMetadata(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    expectedVersion: AmountInput,
    patchValue: unknown,
    idempotencyKey: string,
    mode?: MetadataPatchMode | null,
    affectQuantity?: AmountInput | null,
  ): Promise<Record<string, unknown>>;
  lockItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    lockKind: string,
    lockRef: string,
    idempotencyKey: string,
    expiresAt?: string | null,
  ): Promise<Record<string, unknown>>;
  bindItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    characterId: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  unlockItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    lockRef: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  forceUnlockItem(
    operatorId: string,
    reason: string,
    realmId: string,
    instanceId: string,
  ): Promise<Record<string, unknown>>;
  openTrade(
    realmId: string,
    initiatorAccount: string,
    counterpartyAccount: string,
    ttlSecs: AmountInput,
    idempotencyKey: string,
    initiatorCharacter?: string | null,
    counterpartyCharacter?: string | null,
    initiatorReceiveContainer?: string | null,
    counterpartyReceiveContainer?: string | null,
  ): Promise<Record<string, unknown>>;
  addTradeItem(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    instanceId: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  removeTradeItem(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    instanceId: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  setTradeCurrency(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    currencyId: string,
    amount: AmountInput,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): Promise<Record<string, unknown>>;
  confirmTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: AmountInput,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  commitTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: AmountInput,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  prepareTradeCommit(
    realmId: string,
    tradeId: string,
    expectedRevision: AmountInput,
  ): Promise<PreparedToken>;
  commitPreparedTrade(
    actorAccount: string,
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  cancelTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  craft(request: CraftRequest, idempotencyKey: string): Promise<Record<string, unknown>>;
  prepareCraft(request: CraftRequest): Promise<PreparedToken>;
  commitPreparedCraft(
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  createAuction(
    request: PostAuctionRequest,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  placeBid(
    realmId: string,
    listingId: string,
    bidderAccount: string,
    receiveContainer: string,
    bidAmount: AmountInput,
    idempotencyKey: string,
    priority?: SpendPriority | null,
    bidderCharacter?: string | null,
  ): Promise<Record<string, unknown>>;
  buyoutAuction(
    realmId: string,
    listingId: string,
    buyerAccount: string,
    receiveContainer: string,
    idempotencyKey: string,
    priority?: SpendPriority | null,
    buyerCharacter?: string | null,
  ): Promise<AuctionSettlementResult>;
  prepareAuctionBuyout(
    realmId: string,
    listingId: string,
    buyerAccount: string,
    receiveContainer: string,
    buyerCharacter?: string | null,
  ): Promise<PreparedToken>;
  commitPreparedAuctionBuyout(
    token: Record<string, unknown>,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): Promise<AuctionSettlementResult>;
  cancelAuction(
    realmId: string,
    listingId: string,
    sellerAccount: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  searchAuctions(filter: AuctionSearchFilter): Promise<Array<Record<string, unknown>>>;
  /** Creates or replaces a rule; every field is required. */
  setTemplateRule(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    maxStackSize: AmountInput,
    bindingPolicy: BindingPolicy,
    retired: boolean,
    frozen: boolean,
  ): Promise<void>;
  /** Changes only the given fields. A template without a rule needs all of them. */
  patchTemplateRule(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    maxStackSize?: AmountInput | null,
    bindingPolicy?: BindingPolicy | null,
    retired?: boolean | null,
    frozen?: boolean | null,
  ): Promise<TemplateRule>;
  setTradingPaused(
    operatorId: string,
    reason: string,
    realmId: string,
    paused: boolean,
  ): Promise<void>;
  setAuctionsPaused(
    operatorId: string,
    reason: string,
    realmId: string,
    paused: boolean,
  ): Promise<void>;
  setAccountQuarantine(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
    quarantined: boolean,
  ): Promise<void>;
  setAuctionPayoutHold(
    operatorId: string,
    reason: string,
    realmId: string,
    listingId: string,
    holdUntil: string,
  ): Promise<Record<string, unknown>>;
  /** Like `setAuctionPayoutHold`, but never shortens a hold. */
  extendAuctionPayoutHold(
    operatorId: string,
    reason: string,
    realmId: string,
    listingId: string,
    holdUntil: string,
  ): Promise<Record<string, unknown>>;
  anonymizeSubject(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
  ): Promise<Record<string, unknown>>;
  rollbackTx(
    operatorId: string,
    reason: string,
    realmId: string,
    targetTxId: string,
    mode: RollbackMode,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  executeChargebackClawback(
    operatorId: string,
    reason: string,
    realmId: string,
    providerTxId: string,
    idempotencyKey: string,
    autoQuarantine?: boolean | null,
  ): Promise<Record<string, unknown>>;
  resetMarketBaseline(
    operatorId: string,
    reason: string,
    realmId: string,
    templateIds: string[],
    discoveryHours?: AmountInput | null,
  ): Promise<number>;
  /** Count only: failing rows are not visible here, use `sweepAll`. */
  sweepExpiredTrades(batchSize?: AmountInput | null): Promise<number>;
  /** Count only: failing rows are not visible here, use `sweepAll`. */
  sweepExpiredLocks(batchSize?: AmountInput | null): Promise<number>;
  /** Count only: failing rows are not visible here, use `sweepAll`. */
  sweepExpiredAuctions(batchSize?: AmountInput | null): Promise<number>;
  /** Count only: failing rows are not visible here, use `sweepAll`. */
  sweepDueAuctionPayouts(batchSize?: AmountInput | null): Promise<number>;
  maintainSingleton(): Promise<MaintenanceReport>;
  detachExpiredPartitions(retentionDays?: AmountInput | null): Promise<string[]>;
  /** `execute: false` only reports. `executed` is `true` only if something was changed. */
  rebaseLedgerTotals(
    operatorId: string,
    reason: string,
    realmId: string,
    execute: boolean,
  ): Promise<LedgerRebaseReport>;
  /** Failures are reported in the result, not by rejecting; check `ok`. */
  sweepAll(batchSize?: AmountInput | null): Promise<SweepSummary>;
  listDetachedPartitions(): Promise<string[]>;
  detachPartitions(retentionDays?: AmountInput | null): Promise<PartitionDetachReport>;
  exportDetachedPartition(
    tableName: string,
    outputDir: string,
    compressGzip?: boolean | null,
  ): Promise<ArchivedPartitionArtifact>;
  /** Destroys the rows of a detached partition. */
  dropDetachedPartition(tableName: string): Promise<boolean>;
  archiveExpiredPartitions(options: ArchiveOptions): Promise<PartitionArchiveReport>;
  outboxRegister(consumerId: string): Promise<void>;
  outboxUnregister(consumerId: string): Promise<boolean>;
  outboxPoll(consumerId: string, limit?: AmountInput | null): Promise<OutboxDelivery[]>;
  outboxAck(consumerId: string, cursor: OutboxCursor): Promise<boolean>;
  debugTrade(
    realmId: string,
    tradeId: string,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Promise<Record<string, unknown>>;
  debugListing(
    realmId: string,
    listingId: string,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Promise<Record<string, unknown>>;
  traceItem(
    realmId: string,
    instanceId: string,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Promise<Record<string, unknown>>;
  debugPlayer(
    realmId: string,
    accountId: string,
    fromTs?: string | null,
    toTs?: string | null,
    cursor?: string | null,
    limit?: AmountInput | null,
  ): Promise<Record<string, unknown>>;
}

export interface RiskContextTags {
  same_guild?: boolean;
  friend_days?: AmountInput | null;
  min_account_age_days?: AmountInput | null;
}

/** Context tags for one pair of subject ids, in either order. */
export interface SubjectPairContext {
  subjects: [string, string];
  tags: RiskContextTags;
}

export class RiskEngine {
  constructor(economy: PgEconomy, config?: Record<string, unknown> | null);
  refreshBaselines(): Promise<number>;
  getBaseline(
    realmId: string,
    templateId: string,
    currencyId: string,
    valuationBucket?: string | null,
  ): Promise<Record<string, unknown> | null>;
  pollOutbox(
    consumerId?: string | null,
    batchSize?: AmountInput | null,
    contextTags?: SubjectPairContext[] | null,
  ): Promise<Array<Record<string, unknown>>>;
  listDeadLetters(
    includeResolved?: boolean | null,
    limit?: AmountInput | null,
  ): Promise<Array<Record<string, unknown>>>;
  countDeadLetters(consumerId?: string | null): Promise<number>;
  retryDeadLetter(
    deadLetterId: string,
    contextTags?: SubjectPairContext[] | null,
  ): Promise<Array<Record<string, unknown>>>;
  listFlags(
    realmId: string,
    status?: RiskFlagStatus | null,
    limit?: AmountInput | null,
  ): Promise<Array<Record<string, unknown>>>;
  resolveFlag(
    operatorId: string,
    reason: string,
    realmId: string,
    flagId: string,
    status: RiskFlagStatus,
  ): Promise<Record<string, unknown>>;
}
