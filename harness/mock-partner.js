// Mock partner endpoints for the harness. Zero dependencies, separate from the app.
//
//   POST /hooks/<name>   behaviour chosen by the name prefix:
//     healthy-*      200 immediately
//     slow-*         200 after SLOW_MS (default 10 s)
//     flaky-*        500 with probability FLAKY_RATE (default 0.4), else 200
//     ratelimited-*  token bucket of RATE_LIMIT_PER_SEC; over it -> 429 Retry-After
//   POST /_control {name, mode: "down"|"normal"}   force 503s to simulate an outage
//   POST /_secrets {name: [secret, ...]}           secrets used to verify X-Signature
//   GET  /_report                                  per-endpoint verdicts and latency
//   GET  /_received?endpoint=<name>                event ids received (first copies)
//   POST /_reset
//
// The mock checks the platform's guarantees itself, from what arrives on the wire:
// per (endpoint, key) X-Sequence must go 1, 2, 3, ... with no gap or reordering; a
// repeat must carry the same X-Delivery-Id (the at-least-once contract); and every
// signature must verify with a registered secret.
import http from 'node:http';
import crypto from 'node:crypto';

const PORT = Number(process.env.PORT ?? 9090);
const SLOW_MS = Number(process.env.SLOW_MS ?? 10_000);
const FLAKY_RATE = Number(process.env.FLAKY_RATE ?? 0.4);
const RATE_LIMIT_PER_SEC = Number(process.env.RATE_LIMIT_PER_SEC ?? 5);
const RETRY_AFTER_SEC = Number(process.env.RETRY_AFTER_SEC ?? 2);

let state;
function reset() {
  state = { endpoints: new Map(), secrets: new Map(), modes: new Map(), buckets: new Map(), startedAt: Date.now() };
}
reset();

function endpointState(name) {
  if (!state.endpoints.has(name)) {
    state.endpoints.set(name, {
      requests: 0,
      statuses: {},
      delivered: 0,
      duplicates: 0,
      violations: [],
      badSignatures: 0,
      unverified: 0,
      lanes: new Map(), // partition key -> { next, ids: Map(seq -> deliveryId), lastHarnessSeq }
      received: [], // event ids (first copies)
      latencies: [], // accept -> receive ms (first copies)
      timeline: [], // receive timestamps (first copies)
      tenant: null,
    });
  }
  return state.endpoints.get(name);
}

function behaviour(name) {
  if (state.modes.get(name) === 'down') return { status: 503 };
  if (name.startsWith('slow')) return { status: 200, delayMs: SLOW_MS };
  if (name.startsWith('flaky')) return { status: Math.random() < FLAKY_RATE ? 500 : 200 };
  if (name.startsWith('ratelimited')) {
    const now = Date.now();
    const b = state.buckets.get(name) ?? { tokens: RATE_LIMIT_PER_SEC, at: now };
    b.tokens = Math.min(RATE_LIMIT_PER_SEC, b.tokens + ((now - b.at) / 1000) * RATE_LIMIT_PER_SEC);
    b.at = now;
    state.buckets.set(name, b);
    if (b.tokens < 1) return { status: 429, headers: { 'retry-after': String(RETRY_AFTER_SEC) } };
    b.tokens -= 1;
    return { status: 200 };
  }
  return { status: 200 };
}

function verify(name, headers, raw) {
  const secrets = state.secrets.get(name);
  if (!secrets?.length) return null;
  const sigs = String(headers['x-signature'] ?? '')
    .split(',')
    .map((p) => p.trim().split('=')[1])
    .filter(Boolean);
  return secrets.some((secret) => {
    const expected = crypto.createHmac('sha256', secret).update(`${headers['x-timestamp']}.${raw}`).digest('hex');
    return sigs.includes(expected);
  });
}

/** Called only for requests we answer 2xx: those count as delivered. */
function record(name, headers, body) {
  const ep = endpointState(name);
  ep.tenant = body.tenant_id;
  const key = body.partition_key;
  const lane = ep.lanes.get(key) ?? { next: 1, ids: new Map(), lastHarnessSeq: 0 };
  ep.lanes.set(key, lane);
  const seq = Number(headers['x-sequence']);
  const id = headers['x-delivery-id'];

  if (lane.ids.has(seq)) {
    ep.duplicates++;
    if (lane.ids.get(seq) !== id) ep.violations.push(`${key}: seq ${seq} re-sent with a different delivery id`);
    if (seq !== lane.next - 1) ep.violations.push(`${key}: stale duplicate of seq ${seq} after ${lane.next - 1}`);
    return;
  }
  if (seq !== lane.next) ep.violations.push(`${key}: expected seq ${lane.next}, got ${seq}`);
  const harnessSeq = body.payload?.harness_seq;
  if (harnessSeq != null) {
    if (harnessSeq <= lane.lastHarnessSeq) ep.violations.push(`${key}: business order ${harnessSeq} after ${lane.lastHarnessSeq}`);
    lane.lastHarnessSeq = harnessSeq;
  }
  lane.ids.set(seq, id);
  lane.next = seq + 1;
  ep.delivered++;
  ep.received.push(body.event_id);
  const now = Date.now();
  ep.latencies.push(now - Date.parse(body.accepted_at));
  ep.timeline.push(now);
}

const percentile = (sorted, p) => (sorted.length ? sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * p) - 1)] : null);

function report() {
  const endpoints = {};
  const tenants = {};
  for (const [name, ep] of state.endpoints) {
    endpoints[name] = {
      tenant: ep.tenant,
      requests: ep.requests,
      statuses: ep.statuses,
      delivered: ep.delivered,
      duplicates: ep.duplicates,
      violations: ep.violations.length,
      violation_samples: ep.violations.slice(0, 10),
      bad_signatures: ep.badSignatures,
      unverified: ep.unverified,
      keys: ep.lanes.size,
    };
    if (ep.tenant) {
      const t = (tenants[ep.tenant] ??= { latencies: [], timeline: [] });
      t.latencies.push(...ep.latencies);
      t.timeline.push(...ep.timeline);
    }
  }
  const tenantStats = {};
  for (const [id, t] of Object.entries(tenants)) {
    const sorted = [...t.latencies].sort((a, b) => a - b);
    const tl = [...t.timeline].sort((a, b) => a - b);
    tenantStats[id] = {
      delivered: sorted.length,
      latency_ms: { p50: percentile(sorted, 0.5), p95: percentile(sorted, 0.95), p99: percentile(sorted, 0.99), max: sorted.at(-1) ?? null },
      first_at: tl[0] ?? null,
      last_at: tl.at(-1) ?? null,
      timeline: tl,
    };
  }
  return { endpoints, tenants: tenantStats };
}

const json = (res, status, body) => res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));

http
  .createServer(async (req, res) => {
    const url = new URL(req.url, 'http://x');
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const raw = Buffer.concat(chunks).toString();
    try {
      if (req.method === 'POST' && url.pathname.startsWith('/hooks/')) {
        const name = url.pathname.slice('/hooks/'.length);
        const ep = endpointState(name);
        ep.requests++;
        const body = JSON.parse(raw);
        const sig = verify(name, req.headers, raw);
        if (sig === false) ep.badSignatures++;
        if (sig === null) ep.unverified++;
        const r = behaviour(name);
        if (r.delayMs) await new Promise((resolve) => setTimeout(resolve, r.delayMs));
        ep.statuses[r.status] = (ep.statuses[r.status] ?? 0) + 1;
        if (r.status < 300) record(name, req.headers, body);
        return res.writeHead(r.status, r.headers ?? {}).end();
      }
      if (req.method === 'POST' && url.pathname === '/_secrets') {
        for (const [name, secrets] of Object.entries(JSON.parse(raw))) state.secrets.set(name, secrets);
        return json(res, 200, { ok: true });
      }
      if (req.method === 'POST' && url.pathname === '/_control') {
        const { name, mode } = JSON.parse(raw);
        state.modes.set(name, mode);
        return json(res, 200, { name, mode });
      }
      if (req.method === 'POST' && url.pathname === '/_reset') {
        reset();
        return json(res, 200, { ok: true });
      }
      if (req.method === 'GET' && url.pathname === '/_report') return json(res, 200, report());
      if (req.method === 'GET' && url.pathname === '/_received') {
        return json(res, 200, state.endpoints.get(url.searchParams.get('endpoint'))?.received ?? []);
      }
      if (url.pathname === '/healthz') return json(res, 200, { ok: true });
      json(res, 404, { error: 'not found' });
    } catch (err) {
      json(res, 400, { error: err.message });
    }
  })
  .listen(PORT, () => console.log(`mock partner listening on :${PORT}`));
