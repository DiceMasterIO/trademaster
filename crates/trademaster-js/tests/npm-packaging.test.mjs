import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { createRequire } from 'node:module';
import { PLATFORM_TARGETS, stagePlatformPackages } from '../scripts/stage-platform-packages.mjs';

const require = createRequire(import.meta.url);
const rootPkg = require('../package.json');

test('stage-platform-packages generates valid manifests for all 5 targets and matches release.yml', () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-npm-stage-'));
  try {
    // Missing binary must fail loudly.
    assert.throws(() => stagePlatformPackages(tmpDir), /Missing compiled native addon/);

    // Stage all 5 platform binaries and validate generated manifests.
    for (const pkgName of Object.keys(PLATFORM_TARGETS)) {
      const dir = path.join(tmpDir, pkgName);
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(path.join(dir, 'trademaster.node'), Buffer.from('stub-binary-payload'));
    }

    const staged = stagePlatformPackages(tmpDir);
    assert.equal(staged.length, 5);

    for (const entry of staged) {
      const manifest = JSON.parse(fs.readFileSync(path.join(entry.dir, 'package.json'), 'utf8'));
      assert.equal(manifest.name, entry.name);
      assert.equal(manifest.version, rootPkg.version);
      assert.equal(manifest.main, 'trademaster.node');
      assert.ok(Array.isArray(manifest.os) && manifest.os.length === 1);
      assert.ok(Array.isArray(manifest.cpu) && manifest.cpu.length === 1);
      assert.ok(fs.existsSync(path.join(entry.dir, 'LICENSE-MIT')));
      assert.ok(fs.existsSync(path.join(entry.dir, 'LICENSE-APACHE')));
      assert.ok(fs.existsSync(path.join(entry.dir, 'README.md')));
    }

    // Verify release.yml builds and publishes every single optionalDependency target.
    const releaseYml = fs.readFileSync(
      path.resolve(path.dirname(new URL(import.meta.url).pathname), '../../../.github/workflows/release.yml'),
      'utf8',
    );
    for (const [pkgName, meta] of Object.entries(PLATFORM_TARGETS)) {
      assert.ok(releaseYml.includes(pkgName), `release.yml missing package ${pkgName}`);
      assert.ok(releaseYml.includes(meta.triple), `release.yml missing target triple ${meta.triple}`);
    }
    // Windows MSVC DLL must NOT have a `lib` prefix.
    assert.ok(releaseYml.includes('lib: trademaster_js.dll'));
    assert.ok(!releaseYml.includes('libtrademaster_js.dll'));
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('staged Linux x64 platform package loads real compiled native addon cleanly', (t) => {
  const pkgRoot = path.resolve(path.dirname(new URL(import.meta.url).pathname), '..');
  const builtSo = path.resolve(pkgRoot, '../../target/debug/libtrademaster_js.so');
  const localNode = path.join(pkgRoot, 'trademaster.node');
  const sourceBin = fs.existsSync(localNode) ? localNode : builtSo;
  if (process.platform !== 'linux' || process.arch !== 'x64' || !fs.existsSync(sourceBin)) {
    t.skip('linux-x64 compiled addon not present');
    return;
  }

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-npm-load-'));
  try {
    const linuxDir = path.join(tmpDir, 'trademaster-linux-x64-gnu');
    fs.mkdirSync(linuxDir, { recursive: true });
    fs.copyFileSync(sourceBin, path.join(linuxDir, 'trademaster.node'));

    const staged = stagePlatformPackages(tmpDir, { only: 'trademaster-linux-x64-gnu' });
    assert.equal(staged.length, 1);

    // Load directly through the generated package.json `"main": "trademaster.node"`!
    const loaded = require(linuxDir);
    assert.equal(loaded.version(), rootPkg.version);
    const eng = new loaded.MemoryEngine('2026-12-20T12:00:00Z');
    assert.equal(eng.verifyInvariants().violations.length, 0);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
