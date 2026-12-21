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

module.exports = {
  version: nativeBinding.version,
  MemoryEngine: nativeBinding.MemoryEngine,
  PgEconomy: nativeBinding.PgEconomy,
  RiskEngine: nativeBinding.RiskEngine,
};
