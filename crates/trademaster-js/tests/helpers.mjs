import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';
import { PLATFORM_TARGETS, stagePlatformPackages } from '../scripts/stage-platform-packages.mjs';

export const PKG_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

function builtAddon() {
  const targetDir = process.env.CARGO_TARGET_DIR || path.resolve(PKG_ROOT, '../../target');
  const candidates = [
    path.join(PKG_ROOT, 'trademaster.node'),
    path.join(targetDir, 'release', 'libtrademaster_js.so'),
    path.join(targetDir, 'debug', 'libtrademaster_js.so'),
  ];
  const found = candidates.find((c) => fs.existsSync(c));
  if (!found) throw new Error(`no compiled addon; run \`cargo build -p trademaster-js\` (${candidates.join(', ')})`);
  return found;
}

/**
 * `npm pack`s the package and this platform's binary package, installs both into a
 * temporary project and returns its directory, so tests load what users would.
 */
export function packedInstall() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'tm-packed-'));
  process.on('exit', () => fs.rmSync(dir, { recursive: true, force: true }));
  const platform = Object.keys(PLATFORM_TARGETS).find((name) => {
    const meta = PLATFORM_TARGETS[name];
    return meta.os[0] === process.platform && meta.cpu[0] === process.arch;
  });
  const staging = path.join(dir, 'staging');
  fs.mkdirSync(path.join(staging, platform), { recursive: true });
  fs.copyFileSync(builtAddon(), path.join(staging, platform, 'trademaster.node'));
  stagePlatformPackages(staging, { only: platform });

  const npm = (args, cwd) => execFileSync('npm', args, { cwd, encoding: 'utf8' });
  const pack = (source) => {
    const [{ filename }] = JSON.parse(npm(['pack', '--json', '--pack-destination', dir, source], dir));
    return path.join(dir, filename);
  };
  fs.writeFileSync(path.join(dir, 'package.json'), '{"name":"consumer","private":true}\n');
  npm(['install', '--offline', '--no-audit', '--no-fund', pack(PKG_ROOT), pack(path.join(staging, platform))], dir);
  return { dir, require: createRequire(path.join(dir, 'index.js')), platform };
}

/** The test database, or `null` after skipping `t`. Missing in CI is a failure. */
export function databaseUrl(t) {
  const url = (process.env.DATABASE_URL || '').trim();
  if (url) return url;
  if (process.env.CI) throw new Error('DATABASE_URL must be set in CI');
  t.skip('DATABASE_URL not set');
  return null;
}

/**
 * Waits until `count` events of `eventType` can be delivered. Delivery waits for every writing
 * transaction on the server, so other sessions can delay events this test just wrote.
 */
export async function delivered(econ, eventType, count) {
  const consumer = `probe-${eventType}`;
  for (let attempt = 0; attempt < 300; attempt += 1) {
    const events = await econ.outbox().poll(consumer, 1000);
    if (events.filter((d) => d.event.event_type === eventType).length >= count) {
      await econ.outbox().unregister(consumer);
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(`${eventType} events were not delivered in time`);
}
