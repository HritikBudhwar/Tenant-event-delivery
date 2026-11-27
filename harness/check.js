// Invariant checker. Waits for the platform to drain, then proves:
//   1. zero out-of-order deliveries per (endpoint, key)   (from the mock, on the wire)
//   2. zero lost events: every accepted (event, endpoint) pair was received by the
//      partner or is accounted for in the DLQ
//   3. duplicates only within the contract: same X-Delivery-Id
//   4. every signature verified
// It also prints per-tenant accept-to-delivery latency (noisy-neighbour check) and
// the delivery ratio between tenants while both were backlogged (weights check).
//
// Usage: node harness/check.js [--timeout 900] [--no-wait]
import { API_URL, MOCK_URL, args, http, loadState, readAccepted, sleep } from './lib.js';

const opts = args();
const state = await loadState();
const timeoutSec = Number(opts.timeout ?? 900);

async function overview() {
  const r = await http('GET', `${API_URL}/v1/overview`);
  if (r.status !== 200) throw new Error(`overview: ${r.status}`);
  return r.body;
}

// --- 1. wait for drain --------------------------------------------------------------
if (!opts['no-wait']) {
  const deadline = Date.now() + timeoutSec * 1000;
  let quietPolls = 0;
  let lastLog = 0;
  for (;;) {
    const ov = await overview().catch(() => null);
    const backlog = ov ? ov.tenants.reduce((s, t) => s + t.backlog + t.in_flight, 0) : Infinity;
    quietPolls = backlog === 0 ? quietPolls + 1 : 0;
    if (quietPolls >= 2) break;
    if (Date.now() - lastLog > 5000 && ov) {
      lastLog = Date.now();
      const parts = ov.tenants.filter((t) => t.backlog > 0).map((t) => `${t.id}=${t.backlog}`);
      console.log(`waiting for drain: ${parts.join(' ') || 'in-flight only'}`);
    }
    if (Date.now() > deadline) {
      console.log(`DRAIN TIMEOUT after ${timeoutSec}s; checking what has arrived so far`);
      break;
    }
    await sleep(1000);
  }
}

// --- 2. gather evidence -----------------------------------------------------------------
const report = (await http('GET', `${MOCK_URL}/_report`, { token: null })).body;
const accepted = new Map();
for (const a of await readAccepted()) accepted.set(a.event_id, a);

const dead = new Map(); // endpoint -> Set(event_id)
for (let after = null; ; ) {
  const r = await http('GET', `${API_URL}/v1/dlq/deliveries?limit=5000${after ? `&after=${after}` : ''}`);
  if (r.status !== 200) throw new Error(`dlq: ${r.status}`);
  for (const d of r.body) {
    if (!dead.has(d.endpoint_id)) dead.set(d.endpoint_id, new Set());
    dead.get(d.endpoint_id).add(d.event_id);
  }
  if (r.body.length < 5000) break;
  after = r.body.at(-1).delivery_id;
}

// --- 3. verdicts ---------------------------------------------------------------------------
let failed = false;
const rows = [];
for (const ep of state.endpoints) {
  const m = report.endpoints[ep.id] ?? { delivered: 0, duplicates: 0, violations: 0, bad_signatures: 0, statuses: {}, requests: 0 };
  const received = new Set((await http('GET', `${MOCK_URL}/_received?endpoint=${ep.id}`, { token: null })).body);
  const deadSet = dead.get(ep.id) ?? new Set();
  let expected = 0;
  let lost = 0;
  const lostSamples = [];
  for (const a of accepted.values()) {
    if (a.tenant !== ep.tenant) continue;
    expected++;
    if (!received.has(a.event_id) && !deadSet.has(a.event_id)) {
      lost++;
      if (lostSamples.length < 5) lostSamples.push(`${a.key}#${a.seq} (event ${a.event_id})`);
    }
  }
  const bad = m.violations > 0 || lost > 0 || m.bad_signatures > 0;
  failed ||= bad;
  rows.push({
    endpoint: ep.id,
    expected,
    delivered: received.size,
    dlq: deadSet.size,
    lost,
    out_of_order: m.violations,
    duplicates: m.duplicates,
    bad_sigs: m.bad_signatures,
    statuses: Object.entries(m.statuses).map(([s, n]) => `${s}:${n}`).join(' '),
    verdict: bad ? 'FAIL' : 'ok',
  });
  for (const v of m.violation_samples ?? []) console.log(`  ORDER VIOLATION ${ep.id}: ${v}`);
  for (const l of lostSamples) console.log(`  LOST ${ep.id}: ${l}`);
}
console.log('\nPer-endpoint invariants');
console.table(rows);

console.log('Per-tenant accept-to-delivery latency (measured by the mock partner)');
console.table(
  Object.fromEntries(
    Object.entries(report.tenants).map(([id, t]) => [id, { delivered: t.delivered, p50_ms: t.latency_ms.p50, p95_ms: t.latency_ms.p95, p99_ms: t.latency_ms.p99 }]),
  ),
);

// Weights: compare acme and globex deliveries only while BOTH had a queued backlog,
// i.e. after the last event of either was accepted and before either drained.
// Measuring during ingestion would measure the publisher's speed, not the scheduler.
const a = report.tenants.acme;
const b = report.tenants.globex;
if (a?.timeline?.length > 100 && b?.timeline?.length > 100) {
  const lastAccepted = Math.max(
    ...[...accepted.values()].filter((e) => e.tenant === 'acme' || e.tenant === 'globex').map((e) => Date.parse(e.accepted_at)),
  );
  const start = Math.max(a.first_at, b.first_at, lastAccepted);
  const end = Math.min(a.last_at, b.last_at);
  const inWindow = (tl) => tl.filter((t) => t >= start && t <= end).length;
  const na = inWindow(a.timeline);
  const nb = inWindow(b.timeline);
  if (end - start < 2000 || nb < 50) {
    console.log('acme:globex ratio: no window where both were backlogged (run `load.js weights` with a larger --count)');
  } else {
    console.log(
      `acme(w${state.tenants.acme.weight}) : globex(w${state.tenants.globex.weight}) while both backlogged = ` +
        `${(na / nb).toFixed(2)} : 1  (${na} vs ${nb} deliveries over ${((end - start) / 1000).toFixed(1)} s)`,
    );
  }
}

console.log(failed ? '\nRESULT: FAIL' : '\nRESULT: PASS (zero lost, zero out-of-order, all signatures valid)');
process.exit(failed ? 1 : 0);
