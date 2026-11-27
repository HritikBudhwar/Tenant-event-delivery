// End-to-end chaos run WITHOUT Docker: starts the mock partner, the API and two
// workers as separate OS processes against a local Postgres, then:
//   setup -> mixed load (healthy / slow / flaky / rate-limited partners)
//   + graceful rolling restart of worker-1 then worker-2 (same shutdown path as SIGTERM)
//   + hard kill (TerminateProcess, the kill -9 equivalent) of worker-1 mid-run
//   -> wait for drain -> invariant check
//   then optionally a flood: acme sends N events while globex trickles (noisy neighbour)
//
// Usage: DATABASE_URL=postgres://postgres:postgres@localhost:5432/relay_e2e \
//        node harness/e2e-local.js [--flood 20000] [--keys 30]
// WARNING: drops and recreates the public schema of DATABASE_URL.
import { spawn } from 'node:child_process';
import { mkdir, open } from 'node:fs/promises';
import pg from 'pg';
import { args, http, sleep, OUT_DIR } from './lib.js';

const opts = args();
const DATABASE_URL = process.env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/relay_e2e';
const API_PORT = 18080;
const MOCK_PORT = 19090;
const env = {
  ...process.env,
  DATABASE_URL,
  ADMIN_TOKEN: 'dev-admin-token',
  API_URL: `http://localhost:${API_PORT}`,
  MOCK_URL: `http://localhost:${MOCK_PORT}`,
  MOCK_INTERNAL_URL: `http://localhost:${MOCK_PORT}`,
};
const procs = new Map();
await mkdir(OUT_DIR, { recursive: true });

async function start(name, script, extraEnv = {}) {
  const log = await open(new URL(`./out/${name}.log`, import.meta.url), 'a');
  const child = spawn(process.execPath, script, {
    env: { ...env, ...extraEnv },
    stdio: ['ignore', log.fd, log.fd, 'ipc'],
  });
  child.on('exit', () => log.close().catch(() => {}));
  procs.set(name, child);
  return child;
}

const startWorker = (name, port) => start(name, ['src/main.js', 'worker'], { WORKER_ID: `${name}-${Date.now() % 100000}`, METRICS_PORT: String(port) });
const exited = (child) => new Promise((r) => (child.exitCode !== null ? r() : child.once('exit', r)));
const stamp = () => new Date().toISOString().slice(11, 19);
const node = (script, extra = []) =>
  new Promise((resolve, reject) => {
    const c = spawn(process.execPath, [script, ...extra], { env, stdio: 'inherit' });
    c.on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`${script} exited ${code}`))));
  });

async function waitUp(url) {
  for (let i = 0; i < 60; i++) {
    const r = await http('GET', url, { token: null }).catch(() => null);
    if (r?.status === 200) return;
    await sleep(500);
  }
  throw new Error(`${url} did not come up`);
}

async function gracefulRestart(name, port) {
  const old = procs.get(name);
  const t = Date.now();
  old.send('shutdown');
  await exited(old);
  console.log(`${stamp()} ${name} drained and exited in ${Date.now() - t} ms (graceful)`);
  await startWorker(name, port);
  await waitUp(`http://localhost:${port}/readyz`);
  console.log(`${stamp()} ${name} replacement ready`);
}

try {
  const db = new pg.Client({ connectionString: DATABASE_URL });
  await db.connect();
  await db.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;');
  await db.end();
  await node('src/main.js', ['migrate']);

  await start('mock-partner', ['harness/mock-partner.js'], { PORT: String(MOCK_PORT) });
  await start('api', ['src/main.js', 'api'], { PORT: String(API_PORT) });
  await startWorker('worker-1', 19101);
  await startWorker('worker-2', 19102);
  await waitUp(`http://localhost:${MOCK_PORT}/healthz`);
  await waitUp(`http://localhost:${API_PORT}/readyz`);
  console.log(`${stamp()} stack up (logs in harness/out/*.log)`);

  await node('harness/setup.js', ['--fresh']);

  if (opts.only !== 'flood' && opts.only !== 'weights') {
    console.log(`${stamp()} mixed load + chaos`);
    const load = node('harness/load.js', ['mixed', '--keys', String(opts.keys ?? 30), '--events-per-key', '5']);
    await sleep(4000);
    await gracefulRestart('worker-1', 19101);
    await sleep(3000);
    await gracefulRestart('worker-2', 19102);
    await sleep(3000);
    console.log(`${stamp()} hard-killing worker-1 (TerminateProcess = kill -9)`);
    procs.get('worker-1').kill('SIGKILL');
    await exited(procs.get('worker-1'));
    await sleep(3000);
    await startWorker('worker-1', 19101);
    console.log(`${stamp()} worker-1 restarted; its orphaned leases expire after LEASE_MS`);
    await load;
    await node('harness/check.js', ['--timeout', '900']);
  }

  if (opts.only === 'weights') {
    console.log(`\n${stamp()} weights: acme (w3) and globex (w1) both backlogged`);
    await node('harness/load.js', ['weights', '--count', String(opts.count ?? 40000)]);
    await node('harness/check.js', ['--timeout', '900']);
  }

  if (opts.flood) {
    console.log(`\n${stamp()} flood: acme sends ${opts.flood} events while globex trickles`);
    await node('harness/load.js', ['flood', '--count', String(opts.flood)]);
    await node('harness/check.js', ['--timeout', '900']);
  }
} finally {
  for (const p of procs.values()) if (p.exitCode === null) p.kill();
}
