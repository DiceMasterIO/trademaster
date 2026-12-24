import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { PLATFORM_TARGETS, stagePlatformPackages } from '../scripts/stage-platform-packages.mjs';

const require = createRequire(import.meta.url);
const rootPkg = require('../package.json');
const PKG_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

/** Skips off linux-x64; in CI a missing addon there is a failure, not a skip. */
function skipWithoutLinuxAddon(t, binary) {
  if (process.platform !== 'linux' || process.arch !== 'x64') {
    t.skip('linux-x64 only');
    return true;
  }
  if (!fs.existsSync(binary)) {
    assert.ok(!process.env.CI, `compiled addon required in CI: ${binary}`);
    t.skip('linux-x64 compiled addon not present');
    return true;
  }
  return false;
}

function npm(args, cwd) {
  return execFileSync('npm', args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
}

function pack(packageDir, destination) {
  const [report] = JSON.parse(npm(['pack', '--json', '--pack-destination', destination], packageDir));
  return {
    tarball: path.join(destination, report.filename),
    files: report.files.map((file) => file.path),
  };
}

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
      assert.ok(fs.existsSync(path.join(entry.dir, 'LICENSE')));
      assert.ok(!fs.existsSync(path.join(entry.dir, 'LICENSE-MIT')));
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
  if (skipWithoutLinuxAddon(t, sourceBin)) {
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

test('packed root and platform tarballs carry LICENSE and README', () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-npm-pack-'));
  try {
    const platformDir = path.join(tmpDir, 'trademaster-linux-x64-gnu');
    fs.mkdirSync(platformDir);
    fs.writeFileSync(path.join(platformDir, 'trademaster.node'), 'stub-binary-payload');
    stagePlatformPackages(tmpDir, { only: 'trademaster-linux-x64-gnu' });

    assert.ok(rootPkg.files.includes('LICENSE'));
    for (const packageDir of [PKG_ROOT, platformDir]) {
      const { files } = pack(packageDir, tmpDir);
      assert.ok(files.includes('LICENSE'), `${packageDir} tarball lacks LICENSE`);
      assert.ok(files.includes('README.md'), `${packageDir} tarball lacks README.md`);
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

test('installed tarballs load from both CommonJS and ESM', (t) => {
  const localNode = path.join(PKG_ROOT, 'trademaster.node');
  const builtSo = path.resolve(PKG_ROOT, '../../target/debug/libtrademaster_js.so');
  const sourceBin = fs.existsSync(localNode) ? localNode : builtSo;
  if (skipWithoutLinuxAddon(t, sourceBin)) {
    return;
  }

  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-npm-install-'));
  try {
    const platformDir = path.join(tmpDir, 'trademaster-linux-x64-gnu');
    fs.mkdirSync(platformDir);
    fs.copyFileSync(sourceBin, path.join(platformDir, 'trademaster.node'));
    stagePlatformPackages(tmpDir, { only: 'trademaster-linux-x64-gnu' });

    const root = pack(PKG_ROOT, tmpDir);
    const platform = pack(platformDir, tmpDir);
    const app = path.join(tmpDir, 'app');
    fs.mkdirSync(app);
    fs.writeFileSync(path.join(app, 'package.json'), '{"private":true}');
    npm(
      ['install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund', root.tarball, platform.tarball],
      app,
    );

    const smoke = 'const e = new MemoryEngine("2026-12-20T12:00:00Z");' +
      'if (e.verifyInvariants().violations.length !== 0) process.exit(1);' +
      'process.stdout.write(version());';
    fs.writeFileSync(
      path.join(app, 'smoke.cjs'),
      `const { MemoryEngine, version } = require('trademaster');\n${smoke}\n`,
    );
    fs.writeFileSync(
      path.join(app, 'smoke.mjs'),
      `import { MemoryEngine, version } from 'trademaster';\n${smoke}\n`,
    );
    for (const script of ['smoke.cjs', 'smoke.mjs']) {
      const out = execFileSync(process.execPath, [script], { cwd: app, encoding: 'utf8' });
      assert.equal(out, rootPkg.version, script);
    }
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});

const REPO_ROOT = path.resolve(PKG_ROOT, '../..');
const PLATFORMS = Object.keys(PLATFORM_TARGETS);

/** Copies a release script into a throwaway repository holding only the given files. */
function fakeRepo(dir, script, files) {
  for (const [name, content] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(dir, name)), { recursive: true });
    fs.writeFileSync(path.join(dir, name), content);
  }
  const target = path.join(dir, '.github/scripts', script);
  fs.mkdirSync(path.dirname(target), { recursive: true });
  fs.copyFileSync(path.join(REPO_ROOT, '.github/scripts', script), target);
  return target;
}

/** Runs publish-npm.sh against a stub npm and returns the publish invocations. */
function publishWithStubNpm({ version, latest = '', published = [], args = [] }) {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-npm-publish-'));
  try {
    const script = fakeRepo(tmpDir, 'publish-npm.sh', {
      'crates/trademaster-js/package.json': JSON.stringify({ version }),
    });
    const log = path.join(tmpDir, 'publish.log');
    const registry = path.join(tmpDir, 'registry');
    fs.writeFileSync(log, '');
    fs.writeFileSync(registry, published.map((name) => `${name}\n`).join(''));
    const bin = path.join(tmpDir, 'bin');
    fs.mkdirSync(bin);
    fs.writeFileSync(
      path.join(bin, 'npm'),
      `#!/usr/bin/env bash
not_found() { echo "npm error code E404" >&2; exit 1; }
if [[ $1 == view && $3 == dist-tags.latest ]]; then
  [[ -n "${latest}" ]] || not_found
  echo "${latest}"
elif [[ $1 == view ]]; then
  grep -qx "\${2%@*}" "${registry}" || not_found
  echo "${version}"
else
  echo "$*" >> "${log}"
  name=$(basename "$2")
  [[ " $* " == *" --dry-run "* ]] || echo "\${name/trademaster-js/trademaster}" >> "${registry}"
fi
`,
      { mode: 0o755 },
    );
    const staging = path.join(tmpDir, 'staging');
    fs.mkdirSync(staging);
    execFileSync('bash', [script, staging, ...args], {
      env: { ...process.env, PATH: `${bin}${path.delimiter}${process.env.PATH}` },
      stdio: 'pipe',
    });
    return fs.readFileSync(log, 'utf8').split('\n').filter(Boolean);
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
}

test('npm dist-tag is chosen explicitly for every package', { skip: process.platform === 'win32' }, () => {
  const cases = [
    { version: '2.0.0-rc.1', latest: '1.0.0', tag: 'next' },
    { version: '2.0.0-rc.1', latest: '', tag: 'next' },
    { version: '1.0.0', latest: '', tag: 'latest' },
    { version: '2.0.0', latest: '1.0.0', tag: 'latest' },
    { version: '2.0.0', latest: '2.0.0-rc.1', tag: 'latest' },
    { version: '1.10.0', latest: '1.9.0', tag: 'latest' },
    { version: '1.0.1', latest: '2.0.0', tag: 'v1-latest' },
    { version: '1.9.0', latest: '1.10.0', tag: 'v1-latest' },
  ];
  for (const { version, latest, tag } of cases) {
    const calls = publishWithStubNpm({ version, latest });
    assert.equal(calls.length, PLATFORMS.length + 1);
    for (const call of calls) {
      assert.ok(call.includes(`--tag ${tag}`), `${version} after ${latest || 'nothing'}: ${call}`);
      assert.ok(!call.includes('--dry-run'));
    }
  }
});

test('npm dry run covers every unpublished package', { skip: process.platform === 'win32' }, () => {
  const calls = publishWithStubNpm({ version: '2.0.0-rc.1', args: ['--dry-run'] });
  assert.equal(calls.length, PLATFORMS.length + 1);
  for (const call of calls) {
    assert.ok(call.includes('--dry-run') && call.includes('--tag next'), call);
    assert.ok(!call.includes('--provenance'), call);
  }
  const rerun = publishWithStubNpm({ version: '1.0.0', published: PLATFORMS, args: ['--dry-run'] });
  assert.equal(rerun.length, 1);
});

test('release tags require a finished changelog', { skip: process.platform === 'win32' }, () => {
  const version = '2.0.0';
  const manifests = {
    'Cargo.toml': `[workspace.package]\nversion = "${version}"\n[workspace.dependencies]\n`,
    'crates/trademaster-js/package.json': JSON.stringify({ version, optionalDependencies: {} }),
    'crates/trademaster-py/pyproject.toml': `[project]\nversion = "${version}"\n`,
  };
  const check = (changelog) => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-changelog-'));
    try {
      const script = fakeRepo(tmpDir, 'check_versions.py', { ...manifests, 'CHANGELOG.md': changelog });
      execFileSync('python3', [script, `v${version}`], { stdio: 'pipe' });
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  };
  check('# Changelog\n\n## [Unreleased]\n\n## [2.0.0] - 2027-01-01\n\n- x\n\n## [1.0.0]\n');
  assert.throws(() => check('## [Unreleased]\n\n- x\n\n## [1.0.0]\n'), /Unreleased/);
  assert.throws(() => check('## [Unreleased]\n\n- x\n\n## [2.0.0]\n'), /Unreleased/);
  assert.throws(() => check('## [Unreleased]\n\n## [1.0.0]\n\n- x\n'), /newest version heading/);
});
