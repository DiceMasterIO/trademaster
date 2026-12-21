#!/usr/bin/env node

/**
 * Stages and validates all platform-specific npm subpackages declared in
 * `crates/trademaster-js/package.json` (`optionalDependencies`) prior to
 * `npm publish`.
 *
 * Expected input directory layout (e.g. `npm-staging/`):
 *   <stagingDir>/
 *     trademaster-linux-x64-gnu/trademaster.node
 *     trademaster-linux-arm64-gnu/trademaster.node
 *     trademaster-darwin-x64/trademaster.node
 *     trademaster-darwin-arm64/trademaster.node
 *     trademaster-win32-x64-msvc/trademaster.node
 *
 * Usage:
 *   node crates/trademaster-js/scripts/stage-platform-packages.mjs <stagingDir> [--only <pkg>]
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const SCRIPT_PATH = fileURLToPath(import.meta.url);
const SCRIPT_DIR = path.dirname(SCRIPT_PATH);

export const PLATFORM_TARGETS = {
  'trademaster-linux-x64-gnu': {
    triple: 'x86_64-unknown-linux-gnu',
    os: ['linux'],
    cpu: ['x64'],
    libc: ['glibc'],
  },
  'trademaster-linux-arm64-gnu': {
    triple: 'aarch64-unknown-linux-gnu',
    os: ['linux'],
    cpu: ['arm64'],
    libc: ['glibc'],
  },
  'trademaster-darwin-x64': {
    triple: 'x86_64-apple-darwin',
    os: ['darwin'],
    cpu: ['x64'],
  },
  'trademaster-darwin-arm64': {
    triple: 'aarch64-apple-darwin',
    os: ['darwin'],
    cpu: ['arm64'],
  },
  'trademaster-win32-x64-msvc': {
    triple: 'x86_64-pc-windows-msvc',
    os: ['win32'],
    cpu: ['x64'],
  },
};

export function stagePlatformPackages(stagingDir, options = {}) {
  const pkgRoot = path.resolve(SCRIPT_DIR, '..');
  const repoRoot = path.resolve(pkgRoot, '..', '..');
  const rootPkg = JSON.parse(fs.readFileSync(path.join(pkgRoot, 'package.json'), 'utf8'));

  const optionalDeps = rootPkg.optionalDependencies || {};
  const optionalKeys = Object.keys(optionalDeps).sort();
  const knownKeys = Object.keys(PLATFORM_TARGETS).sort();

  if (JSON.stringify(optionalKeys) !== JSON.stringify(knownKeys)) {
    throw new Error(
      `optionalDependencies mismatch: package.json has [${optionalKeys.join(', ')}], ` +
        `expected [${knownKeys.join(', ')}]`,
    );
  }

  for (const [pkgName, depVersion] of Object.entries(optionalDeps)) {
    if (depVersion !== rootPkg.version) {
      throw new Error(
        `Version mismatch for ${pkgName}: optionalDependencies=${depVersion} != root version=${rootPkg.version}`,
      );
    }
  }

  const targetNames = options.only ? [options.only] : knownKeys;
  for (const name of targetNames) {
    if (!PLATFORM_TARGETS[name]) {
      throw new Error(`Unknown platform package: ${name}`);
    }
  }

  const staged = [];
  for (const pkgName of targetNames) {
    const meta = PLATFORM_TARGETS[pkgName];
    const pkgDir = path.resolve(stagingDir, pkgName);
    const binaryPath = path.join(pkgDir, 'trademaster.node');

    if (!fs.existsSync(binaryPath)) {
      throw new Error(`Missing compiled native addon for ${pkgName}: ${binaryPath}`);
    }
    const stat = fs.statSync(binaryPath);
    if (!stat.isFile() || stat.size === 0) {
      throw new Error(`Native addon for ${pkgName} is empty or not a regular file: ${binaryPath}`);
    }

    const platformManifest = {
      name: pkgName,
      version: rootPkg.version,
      description: `Prebuilt native NAPI-RS binary for trademaster (${meta.triple}).`,
      main: 'trademaster.node',
      files: ['trademaster.node', 'LICENSE-MIT', 'LICENSE-APACHE', 'README.md'],
      os: meta.os,
      cpu: meta.cpu,
      ...(meta.libc ? { libc: meta.libc } : {}),
      engines: rootPkg.engines,
      license: rootPkg.license,
      repository: rootPkg.repository,
    };

    fs.writeFileSync(
      path.join(pkgDir, 'package.json'),
      `${JSON.stringify(platformManifest, null, 2)}\n`,
      'utf8',
    );
    fs.writeFileSync(
      path.join(pkgDir, 'README.md'),
      `# ${pkgName}\n\nPrebuilt \`${meta.triple}\` native binary for [\`trademaster\`](https://www.npmjs.com/package/trademaster).\n`,
      'utf8',
    );
    for (const lic of ['LICENSE-MIT', 'LICENSE-APACHE']) {
      const src = path.join(repoRoot, lic);
      if (fs.existsSync(src)) {
        fs.copyFileSync(src, path.join(pkgDir, lic));
      }
    }

    staged.push({
      name: pkgName,
      version: rootPkg.version,
      triple: meta.triple,
      dir: pkgDir,
      binaryBytes: stat.size,
    });
  }

  return staged;
}

if (process.argv[1] && path.resolve(process.argv[1]) === SCRIPT_PATH) {
  const args = process.argv.slice(2);
  if (args.length === 0 || args.includes('--help')) {
    console.error('Usage: stage-platform-packages.mjs <stagingDir> [--only <pkg>]');
    process.exit(args.includes('--help') ? 0 : 1);
  }
  const stagingDir = args[0];
  const onlyIdx = args.indexOf('--only');
  const only = onlyIdx >= 0 ? args[onlyIdx + 1] : undefined;
  const result = stagePlatformPackages(stagingDir, { only });
  console.log(JSON.stringify(result, null, 2));
}
