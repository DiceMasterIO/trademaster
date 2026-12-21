export type CurrencyBucket = 'paid' | 'free' | 'promo_expiring';
export type SpendPriority = 'soonest_expiring_first' | 'free_before_paid' | 'paid_before_free';
export type BindingPolicy = 'unbound' | 'bind_on_equip' | 'account_bound' | 'character_bound';
export type MetadataPatchMode = 'merge_patch' | 'replace';
export type RollbackMode = 'dry_run' | 'strict' | 'compensating';
export type RiskFlagStatus = 'open' | 'investigating' | 'dismissed' | 'confirmed';

export interface CraftItemInput {
  template_id: string;
  instance_ids: string[];
  total_quantity: number;
}

export interface CraftCatalyst {
  instance_id: string;
  required_template_id: string;
}

export interface CraftCurrencyFee {
  currency_id: string;
  amount: number;
  priority: SpendPriority;
}

export interface CraftOutputSpec {
  template_id: string;
  container_id: string;
  quantity: number;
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
  starting_bid: number;
  min_increment: number;
  buyout_price?: number | null;
  listing_deposit: number;
  deposit_spend_priority: SpendPriority;
  tax_bps: number;
  extend_on_late_bid_secs: number;
  expires_at: string;
}

export interface AuctionSearchFilter {
  realm_id: string;
  template_id?: string | null;
  valuation_bucket?: string | null;
  currency_id?: string | null;
  max_buyout_price?: number | null;
  metadata_contains?: Record<string, unknown> | null;
  limit?: number;
}

export interface InvariantReport {
  items_checked: number;
  accounts_checked: number;
  ledger_entries_checked: number;
  trades_checked: number;
  auctions_checked: number;
  violations: Array<Record<string, unknown>>;
}

export function version(): string;

export class MemoryEngine {
  constructor(
    startTime?: string | null,
    maxOpenTradesPerAccount?: number | null,
    maxActiveListingsPerAccount?: number | null,
    preparedTokenTtlSecs?: number | null,
  );
  advanceTimeSecs(seconds: number): string;
  nowIso(): string;
  stateFingerprint(): string;
  verifyInvariants(): InvariantReport;
  spendableBalance(
    realmId: string,
    accountId: string,
    currencyId: string,
    characterId?: string | null,
  ): number;
  getItem(realmId: string, instanceId: string): Record<string, unknown> | null;
  getAuction(realmId: string, listingId: string): Record<string, unknown> | null;
  grantCurrency(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
    currencyId: string,
    amount: number,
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
    amount: number,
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
    amount: number,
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
    quantity: number,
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
    quantity: number,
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
    expectedVersion?: number | null,
  ): Record<string, unknown>;
  prepareTransferItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    toAccount: string,
    toContainer: string,
    toCharacter?: string | null,
  ): Record<string, unknown>;
  commitPreparedTransfer(
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Record<string, unknown>;
  splitItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    splitQty: number,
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
    expectedVersion: number,
    patchValue: unknown,
    idempotencyKey: string,
    mode?: MetadataPatchMode | null,
    affectQuantity?: number | null,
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
    ttlSecs: number,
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
    amount: number,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): Record<string, unknown>;
  confirmTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: number,
    idempotencyKey: string,
  ): Record<string, unknown>;
  commitTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: number,
    idempotencyKey: string,
  ): Record<string, unknown>;
  prepareTradeCommit(
    realmId: string,
    tradeId: string,
    expectedRevision: number,
  ): Record<string, unknown>;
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
  prepareCraft(request: CraftRequest): Record<string, unknown>;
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
    bidAmount: number,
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
  ): Record<string, unknown>;
  prepareAuctionBuyout(
    realmId: string,
    listingId: string,
    buyerAccount: string,
    receiveContainer: string,
    buyerCharacter?: string | null,
  ): Record<string, unknown>;
  commitPreparedAuctionBuyout(
    token: Record<string, unknown>,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): Record<string, unknown>;
  cancelAuction(
    realmId: string,
    listingId: string,
    sellerAccount: string,
    idempotencyKey: string,
  ): Record<string, unknown>;
  searchAuctions(filter: AuctionSearchFilter): Array<Record<string, unknown>>;
  setTemplateRule(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    maxStackSize?: number | null,
    bindingPolicy?: BindingPolicy | null,
    retired?: boolean | null,
    frozen?: boolean | null,
  ): void;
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
  sweepExpiredTrades(batchSize?: number | null): number;
  sweepExpiredLocks(): number;
  sweepExpiredAuctions(batchSize?: number | null): number;
  sweepDueAuctionPayouts(batchSize?: number | null): number;
  debugTrade(
    realmId: string,
    tradeId: string,
    cursor?: string | null,
    limit?: number | null,
  ): Record<string, unknown>;
  debugListing(
    realmId: string,
    listingId: string,
    cursor?: string | null,
    limit?: number | null,
  ): Record<string, unknown>;
  traceItem(
    realmId: string,
    instanceId: string,
    cursor?: string | null,
    limit?: number | null,
  ): Record<string, unknown>;
  debugPlayer(
    realmId: string,
    accountId: string,
    fromTs?: string | null,
    toTs?: string | null,
    cursor?: string | null,
    limit?: number | null,
  ): Record<string, unknown>;
}

export class PgEconomy {
  static connect(
    databaseUrl: string,
    schema?: string | null,
    maxConnections?: number | null,
    pgbouncerTransactionPooling?: boolean | null,
  ): Promise<PgEconomy>;
  schema(): string;
  migrate(): Promise<void>;
  verifyInvariants(): Promise<InvariantReport>;
  writeBalanceCheckpoints(): Promise<Array<Record<string, unknown>>>;
  spendableBalance(
    realmId: string,
    accountId: string,
    currencyId: string,
    characterId?: string | null,
  ): Promise<number>;
  getItem(realmId: string, instanceId: string): Promise<Record<string, unknown> | null>;
  getAuction(realmId: string, listingId: string): Promise<Record<string, unknown> | null>;
  grantCurrency(
    operatorId: string,
    reason: string,
    realmId: string,
    accountId: string,
    currencyId: string,
    amount: number,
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
    amount: number,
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
    amount: number,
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
    quantity: number,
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
    quantity: number,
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
    expectedVersion?: number | null,
  ): Promise<Record<string, unknown>>;
  prepareTransferItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    toAccount: string,
    toContainer: string,
    toCharacter?: string | null,
  ): Promise<Record<string, unknown>>;
  commitPreparedTransfer(
    token: Record<string, unknown>,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  splitItem(
    realmId: string,
    actorAccount: string,
    instanceId: string,
    splitQty: number,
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
    expectedVersion: number,
    patchValue: unknown,
    idempotencyKey: string,
    mode?: MetadataPatchMode | null,
    affectQuantity?: number | null,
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
    ttlSecs: number,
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
    amount: number,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): Promise<Record<string, unknown>>;
  confirmTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: number,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  commitTrade(
    realmId: string,
    actorAccount: string,
    tradeId: string,
    expectedRevision: number,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  prepareTradeCommit(
    realmId: string,
    tradeId: string,
    expectedRevision: number,
  ): Promise<Record<string, unknown>>;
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
  prepareCraft(request: CraftRequest): Promise<Record<string, unknown>>;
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
    bidAmount: number,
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
  ): Promise<Record<string, unknown>>;
  prepareAuctionBuyout(
    realmId: string,
    listingId: string,
    buyerAccount: string,
    receiveContainer: string,
    buyerCharacter?: string | null,
  ): Promise<Record<string, unknown>>;
  commitPreparedAuctionBuyout(
    token: Record<string, unknown>,
    idempotencyKey: string,
    priority?: SpendPriority | null,
  ): Promise<Record<string, unknown>>;
  cancelAuction(
    realmId: string,
    listingId: string,
    sellerAccount: string,
    idempotencyKey: string,
  ): Promise<Record<string, unknown>>;
  searchAuctions(filter: AuctionSearchFilter): Promise<Array<Record<string, unknown>>>;
  setTemplateRule(
    operatorId: string,
    reason: string,
    realmId: string,
    templateId: string,
    maxStackSize?: number | null,
    bindingPolicy?: BindingPolicy | null,
    retired?: boolean | null,
    frozen?: boolean | null,
  ): Promise<void>;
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
    discoveryHours?: number | null,
  ): Promise<number>;
  sweepExpiredTrades(batchSize?: number | null): Promise<number>;
  sweepExpiredLocks(batchSize?: number | null): Promise<number>;
  sweepExpiredAuctions(batchSize?: number | null): Promise<number>;
  sweepDueAuctionPayouts(batchSize?: number | null): Promise<number>;
  maintainSingleton(): Promise<Record<string, unknown>>;
  detachExpiredPartitions(retentionDays?: number | null): Promise<string[]>;
  debugTrade(
    realmId: string,
    tradeId: string,
    cursor?: string | null,
    limit?: number | null,
  ): Promise<Record<string, unknown>>;
  debugListing(
    realmId: string,
    listingId: string,
    cursor?: string | null,
    limit?: number | null,
  ): Promise<Record<string, unknown>>;
  traceItem(
    realmId: string,
    instanceId: string,
    cursor?: string | null,
    limit?: number | null,
  ): Promise<Record<string, unknown>>;
  debugPlayer(
    realmId: string,
    accountId: string,
    fromTs?: string | null,
    toTs?: string | null,
    cursor?: string | null,
    limit?: number | null,
  ): Promise<Record<string, unknown>>;
}

export interface RiskContextTags {
  same_guild?: boolean;
  friend_days?: number | null;
  min_account_age_days?: number | null;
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
    batchSize?: number | null,
    contextTags?: RiskContextTags | null,
  ): Promise<Array<Record<string, unknown>>>;
  listFlags(
    realmId: string,
    status?: RiskFlagStatus | null,
    limit?: number | null,
  ): Promise<Array<Record<string, unknown>>>;
  resolveFlag(
    operatorId: string,
    reason: string,
    realmId: string,
    flagId: string,
    status: RiskFlagStatus,
  ): Promise<Record<string, unknown>>;
}
