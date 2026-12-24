/* eslint-disable @typescript-eslint/no-var-requires */
'use strict';

const { existsSync } = require('node:fs');
const { join } = require('node:path');

function resolveNativeBinding() {
  const localFiles = [
    join(__dirname, 'trademaster.node'),
    join(__dirname, `trademaster.${process.platform}-${process.arch}.node`),
  ];
  for (const candidate of localFiles) {
    if (existsSync(candidate)) {
      return require(candidate);
    }
  }

  const targetPackages = {
    'linux-x64': 'trademaster-linux-x64-gnu',
    'linux-arm64': 'trademaster-linux-arm64-gnu',
    'darwin-x64': 'trademaster-darwin-x64',
    'darwin-arm64': 'trademaster-darwin-arm64',
    'win32-x64': 'trademaster-win32-x64-msvc',
  };
  const key = `${process.platform}-${process.arch}`;
  const pkg = targetPackages[key];
  if (pkg) {
    try {
      return require(pkg);
    } catch (err) {
      throw new Error(
        `Failed to load native Trademaster binding for ${key} (${pkg}). ` +
          `Build locally via \`cargo build -p trademaster-js\` or install optional dependency ${pkg}: ${err.message}`,
      );
    }
  }
  throw new Error(`Unsupported platform/architecture for Trademaster native addon: ${key}`);
}

const nativeBinding = resolveNativeBinding();

/** Marker the native side puts before the JSON payload of an engine error. */
const ERROR_MARKER = 'tm-error:';

/** The error thrown or rejected by every method. `code` is the engine error code. */
class TradeMasterError extends Error {
  constructor(code, message, details = {}, options = undefined, retryable = false) {
    super(message, options);
    this.name = 'TradeMasterError';
    this.code = code;
    this.details = details;
    /** The same call may succeed if tried again shortly (`Busy`). */
    this.retryable = retryable;
  }
}

function invalidInput(field, reason) {
  return new TradeMasterError('InvalidInput', `[InvalidInput] invalid input for \`${field}\`: ${reason}`, {
    field,
    reason,
  });
}

function reviveDetail(_key, value) {
  return value !== null && typeof value === 'object' && typeof value.$bigint === 'string'
    ? BigInt(value.$bigint)
    : value;
}

function toTradeMasterError(error) {
  if (error instanceof TradeMasterError) return error;
  const message = String(error?.message ?? error);
  const cause = { cause: error };
  if (message.startsWith(ERROR_MARKER)) {
    const payload = JSON.parse(message.slice(ERROR_MARKER.length), reviveDetail);
    return new TradeMasterError(payload.code, payload.message, payload.details, cause, payload.retryable);
  }
  // napi reports a wrongly typed argument as `InvalidArg` or `<Type>Expected`.
  const status = String(error?.code ?? '');
  const code = status === 'InvalidArg' || status.endsWith('Expected') ? 'InvalidInput' : 'Internal';
  return new TradeMasterError(code, `[${code}] ${message}`, {}, cause);
}

const MAX_DEPTH = 100;
const MAX_NODES = 1_000_000;
const MIN_BIGINT = -(2n ** 63n);
const MAX_BIGINT = 2n ** 64n - 1n;

/**
 * Copies an object argument, refusing anything the native conversion would
 * silently alter (dates, maps, unsafe integers) or could not survive (huge sparse arrays).
 */
function copyJson(value, path, depth, budget) {
  if (--budget.nodes < 0) throw invalidInput(path, 'too many values');
  switch (typeof value) {
    case 'string':
      return checkString(value, path);
    case 'boolean':
    case 'undefined':
      return value;
    case 'number':
      if (!Number.isFinite(value) || (Number.isInteger(value) && !Number.isSafeInteger(value))) {
        throw invalidInput(path, `${value} is not a finite, safe number; use a bigint for large integers`);
      }
      return value;
    case 'bigint':
      if (value < MIN_BIGINT || value > MAX_BIGINT) throw invalidInput(path, 'bigint does not fit in 64 bits');
      return value;
    case 'object':
      break;
    default:
      throw invalidInput(path, `a ${typeof value} is not allowed`);
  }
  if (value === null) return value;
  if (depth >= MAX_DEPTH) throw invalidInput(path, 'nested too deeply or cyclic');
  if (Array.isArray(value)) {
    if (value.length > budget.nodes) throw invalidInput(path, 'array is too long');
    const items = [];
    for (let i = 0; i < value.length; i += 1) {
      items.push(copyJson(value[i], `${path}[${i}]`, depth + 1, budget));
    }
    return items;
  }
  const proto = Object.getPrototypeOf(value);
  if (proto !== null && Object.getPrototypeOf(proto) !== null) {
    throw invalidInput(path, 'expected a plain object');
  }
  return Object.fromEntries(
    Object.keys(value).map((key) => {
      checkString(key, path);
      if (key === '__proto__') throw invalidInput(path, 'the key `__proto__` is not allowed');
      return [key, copyJson(value[key], `${path}.${key}`, depth + 1, budget)];
    }),
  );
}

/**
 * napi would turn a lone surrogate into U+FFFD, silently merging different ids.
 * `String.prototype.isWellFormed` is missing from Node 18.
 */
function checkString(value, path) {
  if (/\p{Surrogate}/u.test(value)) throw invalidInput(path, 'the string is not well-formed Unicode');
  return value;
}

/** Numbers passed directly are range-checked natively, where the parameter name is known. */
function checkArgument(value, index) {
  if (typeof value === 'string') return checkString(value, `argument ${index}`);
  if (typeof value === 'function' || typeof value === 'symbol') {
    throw invalidInput(`argument ${index}`, `a ${typeof value} is not allowed`);
  }
  if (value === null || typeof value !== 'object') return value;
  return copyJson(value, `argument ${index}`, 0, { nodes: MAX_NODES });
}

/**
 * Reads the caller's arguments. Their getters and proxies run here, apart from any native
 * call, so whatever they throw is never taken for an engine error or a panic.
 */
function readArguments(read) {
  try {
    return read();
  } catch (error) {
    if (error instanceof TradeMasterError) throw error;
    const reason = 'reading the arguments threw';
    throw new TradeMasterError(
      'InvalidInput',
      `[InvalidInput] invalid input for \`arguments\`: ${reason}`,
      { field: 'arguments', reason },
      { cause: error },
    );
  }
}

/** Runs `call`, reporting every failure as a `TradeMasterError` in the method's own style. */
function guard(isAsync, call) {
  let result;
  try {
    result = call();
  } catch (error) {
    const wrapped = toTradeMasterError(error);
    if (isAsync) return Promise.reject(wrapped);
    throw wrapped;
  }
  if (typeof result?.then !== 'function') return result;
  return result.then(undefined, (error) => {
    throw toTradeMasterError(error);
  });
}

function nativeMethodNames(NativeClass) {
  return Object.getOwnPropertyNames(NativeClass.prototype).filter((name) => name !== 'constructor');
}

function defineMethod(target, name, method) {
  Object.defineProperty(target, name, { value: method, writable: true, configurable: true });
}

/** Native instance behind each public engine. */
const natives = new WeakMap();
/** Engines that panicked part-way through a mutation and must not be used again. */
const poisoned = new WeakSet();

function nativeOf(engine) {
  const native = natives.get(engine);
  if (!native) throw invalidInput('this', 'method called on an object that is not an engine');
  if (poisoned.has(engine)) {
    throw new TradeMasterError('Internal', '[Internal] engine is unusable after an internal failure');
  }
  return native;
}

/**
 * Builds the public class for a native one. Every native prototype method is wrapped,
 * so a method added to the binding is covered without touching this file.
 */
function wrapClass(NativeClass, className, { syncMethods = [], allSync = false, prepare, poisonOnPanic = false }) {
  const Engine = {
    [className]: class {
      constructor(...args) {
        if (!prepare) throw invalidInput('constructor', `${className} cannot be constructed directly`);
        const prepared = readArguments(() => prepare(args));
        guard(false, () => natives.set(this, new NativeClass(...prepared)));
      }
    },
  }[className];

  for (const name of nativeMethodNames(NativeClass)) {
    const isAsync = !allSync && !syncMethods.includes(name);
    defineMethod(Engine.prototype, name, function (...args) {
      let native;
      let copies;
      try {
        native = nativeOf(this);
        copies = readArguments(() => args.map(checkArgument));
      } catch (error) {
        if (isAsync) return Promise.reject(error);
        throw error;
      }
      try {
        return guard(isAsync, () => native[name](...copies));
      } catch (error) {
        // Only a panic reaches a synchronous caller as `Internal` without details.
        if (poisonOnPanic && error.code === 'Internal' && error.cause?.code === 'GenericFailure') {
          if (!String(error.cause.message).startsWith(ERROR_MARKER)) poisoned.add(this);
        }
        throw error;
      }
    });
  }
  return Engine;
}

/** Drops `undefined` and `null` entries, so an omitted option may be spelled either way. */
function compactOptions(options, index) {
  const given = checkArgument(options, index);
  return Object.fromEntries(Object.entries(given).filter(([, v]) => v !== undefined && v !== null));
}

/**
 * `new MemoryEngine(startTime?, options?)`, or the positional `(startTime, maxOpenTrades,
 * maxActiveListings, preparedTokenTtlSecs)`.
 */
function memoryArguments([startTime, options, ...positional]) {
  if (options === null || typeof options !== 'object') {
    if (positional.length > 2) throw invalidInput('options', 'too many arguments');
    const [maxActiveListingsPerAccount, preparedTokenTtlSecs] = positional;
    options = { maxOpenTradesPerCharacter: options, maxActiveListingsPerAccount, preparedTokenTtlSecs };
  } else if (positional.some((v) => v !== undefined)) {
    throw invalidInput('options', 'do not mix an options object with positional arguments');
  }
  return [checkArgument(startTime, 0), compactOptions(options, 1)];
}

const MemoryEngine = wrapClass(nativeBinding.MemoryEngine, 'MemoryEngine', {
  allSync: true,
  poisonOnPanic: true,
  prepare: memoryArguments,
});

const PgEconomy = wrapClass(nativeBinding.PgEconomy, 'PgEconomy', { syncMethods: ['schema'] });

/**
 * `connect(url, options?)`, or the positional `connect(url, schema, maxConnections,
 * pgbouncerTransactionPooling)`.
 */
function connectOptions([options, ...positional]) {
  if (options !== null && typeof options === 'object') {
    if (positional.some((v) => v !== undefined)) {
      throw invalidInput('options', 'do not mix an options object with positional arguments');
    }
  } else {
    if (positional.length > 2) throw invalidInput('options', 'too many arguments');
    const [maxConnections, pgbouncerTransactionPooling] = positional;
    options = { schema: options, maxConnections, pgbouncerTransactionPooling };
  }
  return compactOptions(options, 1);
}

defineMethod(PgEconomy, 'connect', function connect(databaseUrl, ...rest) {
  let prepared;
  try {
    prepared = readArguments(() => [checkArgument(databaseUrl, 0), connectOptions(rest)]);
  } catch (error) {
    return Promise.reject(error);
  }
  return guard(true, () =>
    nativeBinding.PgEconomy.connect(...prepared).then((native) => {
      const engine = Object.create(PgEconomy.prototype);
      natives.set(engine, native);
      return engine;
    }),
  );
});

const RiskEngine = wrapClass(nativeBinding.RiskEngine, 'RiskEngine', {
  prepare: ([economy, config]) => {
    if (!(economy instanceof PgEconomy)) throw invalidInput('economy', 'expected a PgEconomy');
    return [nativeOf(economy), checkArgument(config, 1)];
  },
});

/**
 * Method names exposed by each restricted view, matching the Rust operation surfaces.
 * A new method appears on no view until it is listed here.
 */
const VIEWS = {
  player: [
    'spendableBalance', 'getItem', 'getAuction', 'transferCurrency', 'transferItem',
    'prepareTransferItem', 'commitPreparedTransfer', 'splitItem', 'mergeItems', 'updateMetadata',
    'lockItem', 'unlockItem', 'openTrade', 'addTradeItem', 'removeTradeItem', 'setTradeCurrency',
    'confirmTrade', 'commitTrade', 'prepareTradeCommit', 'commitPreparedTrade', 'cancelTrade',
    'craft', 'prepareCraft', 'commitPreparedCraft', 'createAuction', 'placeBid', 'buyoutAuction',
    'prepareAuctionBuyout', 'commitPreparedAuctionBuyout', 'cancelAuction', 'searchAuctions',
    'bindItem',
  ],
  admin: [
    'grantCurrency', 'grantCurrencyWithProvider', 'mintItem', 'burnItem', 'forceUnlockItem',
    'setTemplateRule', 'setTradingPaused', 'setAuctionsPaused', 'setAccountQuarantine',
    'setAuctionPayoutHold', 'anonymizeSubject', 'rollbackTx', 'executeChargebackClawback',
    'resetMarketBaseline', 'verifyInvariants', 'writeBalanceCheckpoints',
    'patchTemplateRule',
    'extendAuctionPayoutHold', 'rebaseLedgerTotals',
  ],
  sweeper: [
    'sweepExpiredTrades', 'sweepExpiredLocks', 'sweepExpiredAuctions', 'sweepDueAuctionPayouts',
    'maintainSingleton', 'detachExpiredPartitions', 'sweepAll', 'listDetachedPartitions',
    'detachPartitions', 'exportDetachedPartition', 'dropDetachedPartition',
    'archiveExpiredPartitions', 'pruneIdempotencyKeys',
  ],
  debug: ['debugTrade', 'debugListing', 'traceItem', 'debugPlayer'],
  outbox: {
    register: 'outboxRegister',
    unregister: 'outboxUnregister',
    poll: 'outboxPoll',
    ack: 'outboxAck',
  },
};

/** Adds `engine.<view>()`, returning an object with that view's methods and nothing else. */
function addView(Engine, view, surface) {
  const className = `${Engine.name}${view[0].toUpperCase()}${view.slice(1)}View`;
  const targets = new WeakMap();
  const View = { [className]: class {} }[className];
  // A list exposes methods under their own names; an object renames them.
  const entries = Array.isArray(surface) ? surface.map((n) => [n, n]) : Object.entries(surface);
  const available = entries.filter(([, flat]) => Engine.prototype[flat]);
  if (available.length === 0) return;
  for (const [name, flat] of available) {
    const method = Engine.prototype[flat];
    defineMethod(View.prototype, name, function (...args) {
      const engine = targets.get(this);
      if (!engine) throw invalidInput('this', 'method called on an object that is not a view');
      return method.apply(engine, args);
    });
  }
  Object.freeze(View.prototype);
  defineMethod(Engine.prototype, view, function (...args) {
    nativeOf(this);
    readArguments(() => args.forEach(checkArgument));
    return guard(false, () => {
      const instance = new View();
      targets.set(instance, this);
      return Object.freeze(instance);
    });
  });
}

for (const Engine of [MemoryEngine, PgEconomy]) {
  for (const [view, surface] of Object.entries(VIEWS)) {
    addView(Engine, view, surface);
  }
}

module.exports = {
  version: nativeBinding.version,
  MemoryEngine,
  PgEconomy,
  RiskEngine,
  TradeMasterError,
};
