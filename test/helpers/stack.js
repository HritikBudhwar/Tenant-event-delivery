import http from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import { loadConfig } from '../../src/config.js';
import { createPool } from '../../src/db/pool.js';
import { migrate } from '../../src/db/migrate.js';
import { createApp } from '../../src/api/app.js';
import { Worker } from '../../src/worker/worker.js';

export const TEST_DB = process.env.TEST_DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/relay_test';
const ADMIN = 'test-admin-token';

// Timings scaled down so failure scenarios run in seconds.
const FAST = {
  POLL_INTERVAL_MS: '10',
  LEASE_MS: '2000',
  DELIVERY_TIMEOUT_MS: '800',
  DRAIN_TIMEOUT_MS: '3000',
  BACKOFF_BASE_MS: '20',
  BACKOFF_MAX_MS: '200',
  MAX_ATTEMPTS: '4',
  BREAKER_FAILURES: '5',
  BREAKER_WINDOW_MS: '2000',
  BREAKER_OPEN_MS: '1000',
  HEARTBEAT_MS: '500',
  ENDPOINT_CACHE_MS: '100',
  WORKER_CONCURRENCY: '16',
  MAX_INFLIGHT_PER_ENDPOINT: '8',
  DRR_QUANTUM: '1',
};

export async function waitFor(check, { timeout = 15_000, interval = 25, message = 'condition' } = {}) {
  const deadline = Date.now() + timeout;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${message}`);
    await sleep(interval);
  }
}

/**
 * Starts a complete in-process stack against a freshly reset test database:
 * the real API (over HTTP) plus N real workers, each with its own connection pool,
 * as if they were separate replicas.
 */
export async function startStack({ workers = 2, env = {} } = {}) {
  const pool = createPool(TEST_DB, 10);
  await pool.query('DROP SCHEMA IF EXISTS public CASCADE; CREATE SCHEMA public;');
  await migrate(pool);

  const config = loadConfig({ DATABASE_URL: TEST_DB, ADMIN_TOKEN: ADMIN, ...FAST, ...env });
  const apiPool = createPool(TEST_DB, 10);
  const server = createApp({ pool: apiPool, config }).listen(0);
  await new Promise((r) => server.once('listening', r));
  const base = `http://127.0.0.1:${server.address().port}`;

  const pools = [pool, apiPool];
  const makeWorker = (id, overrides = {}) => {
    const p = createPool(TEST_DB, 10);
    pools.push(p);
    const cfg = Object.keys(overrides).length ? loadConfig({ DATABASE_URL: TEST_DB, ...FAST, ...env, ...overrides }) : config;
    return new Worker({ pool: p, config: cfg, id });
  };
  const ws = Array.from({ length: workers }, (_, i) => makeWorker(`w${i + 1}`));

  async function api(method, path, body, token = ADMIN, headers = {}) {
    const res = await fetch(base + path, {
      method,
      headers: { 'content-type': 'application/json', authorization: `Bearer ${token}`, ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    return { status: res.status, headers: res.headers, body: text ? JSON.parse(text) : null };
  }

  const stack = {
    pool,
    config,
    base,
    workers: ws,
    api,
    makeWorker,
    async tenant(id, weight = 1) {
      const r = await api('POST', '/v1/tenants', { id, weight });
      if (r.status !== 201) throw new Error(`tenant: ${JSON.stringify(r.body)}`);
      return r.body.api_key;
    },
    async endpoint(spec) {
      const r = await api('POST', '/v1/endpoints', spec);
      if (r.status !== 201) throw new Error(`endpoint: ${JSON.stringify(r.body)}`);
      return r.body;
    },
    async publish(apiKey, events) {
      const body = Array.isArray(events) ? { events } : events;
      const r = await api('POST', '/v1/events', body, apiKey);
      if (r.status >= 300) throw new Error(`publish: ${r.status} ${JSON.stringify(r.body)}`);
      return r.body;
    },
    start() {
      for (const w of ws) w.start();
    },
    async count(sql, params = []) {
      const { rows } = await pool.query(sql, params);
      return Number(Object.values(rows[0])[0]);
    },
    async stop() {
      for (const w of ws) if (w.state === 'running') await w.stop();
      await new Promise((r) => server.close(r));
      server.closeAllConnections?.();
      for (const p of pools) await p.end().catch(() => {});
    },
  };
  return stack;
}

/**
 * Programmable partner endpoint. `handler(ctx)` returns { status, headers, delayMs }.
 * Every request is recorded with arrival time, response time and status.
 */
export async function startPartner(handler = () => ({ status: 200 })) {
  const requests = [];
  let inFlight = 0;
  let peakInFlight = 0;
  const partner = { handler, requests };
  const server = http.createServer(async (req, res) => {
    const arrivedAt = Date.now();
    inFlight++;
    peakInFlight = Math.max(peakInFlight, inFlight);
    try {
      const chunks = [];
      for await (const c of req) chunks.push(c);
      const raw = Buffer.concat(chunks).toString();
      const ctx = { path: req.url, headers: req.headers, raw, body: JSON.parse(raw), arrivedAt };
      const r = (await partner.handler(ctx)) ?? { status: 200 };
      if (r.delayMs) await sleep(r.delayMs);
      // Recorded even if the client already hung up: like a real partner, we may
      // have processed a request whose sender never saw the response.
      Object.assign(ctx, { status: r.status, respondedAt: Date.now() });
      requests.push(ctx);
      if (!res.destroyed) res.writeHead(r.status, r.headers ?? {}).end();
    } catch {
      if (!res.destroyed) res.destroy();
    } finally {
      inFlight--;
    }
  });
  server.keepAliveTimeout = 1000;
  server.listen(0);
  await new Promise((r) => server.once('listening', r));
  partner.url = (path = '/') => `http://127.0.0.1:${server.address().port}${path}`;
  partner.ok = (path) => requests.filter((r) => r.status < 300 && (!path || r.path === path));
  partner.peak = () => peakInFlight;
  partner.close = async () => {
    server.closeAllConnections?.();
    await new Promise((r) => server.close(r));
  };
  return partner;
}

/**
 * Ordering/loss check over the partner's successful receipts, per (path, key):
 * first-time sequence numbers must be exactly 1, 2, 3, ... (no gap, no reorder), and
 * any repeat must carry the same delivery id as the first copy.
 */
export function checkOrdering(receipts) {
  const lanes = new Map();
  const violations = [];
  let duplicates = 0;
  for (const r of [...receipts].sort((a, b) => a.respondedAt - b.respondedAt)) {
    const key = `${r.path}|${r.body.partition_key}`;
    const lane = lanes.get(key) ?? { next: 1, ids: new Map() };
    lanes.set(key, lane);
    const seq = r.body.sequence;
    if (lane.ids.has(seq)) {
      duplicates++;
      if (lane.ids.get(seq) !== r.body.delivery_id) violations.push(`${key} seq ${seq} duplicated with a new id`);
      if (seq !== lane.next - 1) violations.push(`${key} late duplicate of seq ${seq} after ${lane.next - 1}`);
      continue;
    }
    if (seq !== lane.next) violations.push(`${key} expected seq ${lane.next}, got ${seq}`);
    lane.ids.set(seq, r.body.delivery_id);
    lane.next = seq + 1;
  }
  return { violations, duplicates, lanes: lanes.size };
}

/** Database invariants that must hold at every quiescent point. */
export async function checkInvariants(pool) {
  const problems = [];
  const counters = await pool.query(
    `SELECT l.endpoint_id, l.partition_key, l.pending, count(d.id) FILTER (WHERE d.status = 'pending') AS actual
       FROM lanes l LEFT JOIN deliveries d USING (endpoint_id, partition_key)
      GROUP BY l.endpoint_id, l.partition_key, l.pending
     HAVING l.pending <> count(d.id) FILTER (WHERE d.status = 'pending')`,
  );
  for (const r of counters.rows) problems.push(`pending counter drift on ${r.endpoint_id}/${r.partition_key}`);
  const parked = await pool.query(
    `SELECT l.endpoint_id, l.partition_key FROM lanes l
      WHERE l.parked <> EXISTS (SELECT 1 FROM deliveries d WHERE d.endpoint_id = l.endpoint_id
                                  AND d.partition_key = l.partition_key AND d.status = 'dead')`,
  );
  for (const r of parked.rows) problems.push(`parked flag disagrees with DLQ on ${r.endpoint_id}/${r.partition_key}`);
  const seqs = await pool.query(
    `SELECT l.endpoint_id, l.partition_key FROM lanes l JOIN deliveries d USING (endpoint_id, partition_key)
      GROUP BY l.endpoint_id, l.partition_key, l.next_seq
     HAVING count(*) <> l.next_seq OR min(d.seq) <> 1 OR max(d.seq) <> l.next_seq`,
  );
  for (const r of seqs.rows) problems.push(`sequence gap on ${r.endpoint_id}/${r.partition_key}`);
  return problems;
}
