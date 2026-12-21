<p align="center">
  <img src="https://raw.githubusercontent.com/DiceMasterIO/trademaster/main/assets/logo.svg" alt="TradeMaster" width="340">
</p>

Native `NAPI-RS` v3 bindings for **TradeMaster** — a headless, server-authoritative game economy, inventory, crafting, auction house, and anti-RMT trading engine backed by Rust and PostgreSQL.

## Quick Start

```ts
import { MemoryEngine, PgEconomy, RiskEngine } from 'trademaster';

const econ = await PgEconomy.connect(process.env.DATABASE_URL!, 'ledger');
await econ.migrate();
const report = await econ.verifyInvariants();
console.log('Invariant violations:', report.violations.length);
```
