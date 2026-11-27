// Data generator + load script. Every accepted event is appended to
// harness/out/accepted.jsonl so the checker can prove nothing was lost.
//
// Each key's events are published strictly in order (the next is sent only after the
// previous is accepted), and payload.harness_seq numbers them, so the mock can also
// check business order end to end.
//
//   node harness/load.js mixed  [--keys 40] [--events-per-key 5] [--concurrency 32]
//        every tenant, every partner type (healthy, slow, flaky, rate-limited)
//   node harness/load.js flood  [--count 100000] [--batch 500] [--senders 4]
//        tenant acme floods; meanwhile tenant globex trickles 5 events/s (the probe)
//   node harness/load.js weights [--count 20000]
//        acme (w3) and globex (w1) both build large backlogs at once
import { API_URL, args, http, loadState, appendAccepted, sleep } from './lib.js';

const opts = args();
const mode = opts._?.[0] ?? 'mixed';
const state = await loadState();
const TYPES = ['order.created', 'order.paid', 'order.shipped', 'order.delivered'];
const runId = Date.now().toString(36);
let accepted = 0;

async function publish(tenant, events) {
  const apiKey = state.tenants[tenant].api_key;
  for (let attempt = 1; ; attempt++) {
    const r = await http('POST', `${API_URL}/v1/events`, { body: { events }, token: apiKey }).catch((err) => ({ status: 0, body: err.message }));
    if (r.status === 202) {
      const lines = r.body.results.map((res, i) => ({
        tenant,
        event_id: res.event_id,
        key: events[i].partition_key,
        seq: events[i].payload.harness_seq,
        accepted_at: res.accepted_at,
      }));
      await appendAccepted(lines);
      accepted += lines.length;
      return;
    }
    // Retrying with the same idempotency keys is safe: replays return the original ids.
    if (attempt >= 20) throw new Error(`publish failed after ${attempt} attempts: ${r.status} ${JSON.stringify(r.body)}`);
    await sleep(Math.min(5000, 200 * attempt));
  }
}

const event = (key, seq) => ({
  partition_key: key,
  event_type: TYPES[(seq - 1) % TYPES.length],
  idempotency_key: `${key}:${seq}`,
  payload: { harness_seq: seq, order: key, amount_cents: 100 * seq },
});

async function pool(items, concurrency, fn) {
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(concurrency, items.length) }, async () => {
      while (next < items.length) await fn(items[next++]);
    }),
  );
}

async function mixed() {
  const keys = Number(opts.keys ?? 40);
  const perKey = Number(opts['events-per-key'] ?? 5);
  const jobs = [];
  for (const tenant of Object.keys(state.tenants)) {
    // Slow partner: fewer keys so the run finishes in about a minute (10 s per event per key).
    const n = tenant === 'initech' ? Math.min(keys, 20) : keys;
    for (let k = 0; k < n; k++) jobs.push({ tenant, key: `${tenant}-${runId}-o${k}` });
  }
  await pool(jobs, Number(opts.concurrency ?? 32), async ({ tenant, key }) => {
    for (let s = 1; s <= perKey; s++) await publish(tenant, [event(key, s)]);
  });
}

/** Many keys, a few events each, sent as batches; senders own disjoint key sets. */
async function backlog(tenant, count, batchSize, senders) {
  const keysPerSender = Math.ceil(count / 5 / senders);
  await Promise.all(
    Array.from({ length: senders }, async (_, s) => {
      const keys = Array.from({ length: keysPerSender }, (_, k) => `${tenant}-${runId}-s${s}-o${k}`);
      const total = Math.ceil(count / senders);
      let sent = 0;
      let round = 1;
      while (sent < total) {
        // Round r carries event r of every key, so per-key order follows batch order.
        for (let i = 0; i < keys.length && sent < total; i += batchSize) {
          const slice = keys.slice(i, i + batchSize).slice(0, total - sent);
          await publish(tenant, slice.map((key) => event(key, round)));
          sent += slice.length;
        }
        round++;
      }
    }),
  );
}

async function flood() {
  const count = Number(opts.count ?? 100_000);
  let done = false;
  const probe = (async () => {
    let i = 0;
    while (!done) {
      await publish('globex', [event(`globex-${runId}-probe${i++}`, 1)]);
      await sleep(200);
    }
  })();
  const started = Date.now();
  await backlog('acme', count, Number(opts.batch ?? 500), Number(opts.senders ?? 4));
  console.log(`flood: ${count} acme events accepted in ${((Date.now() - started) / 1000).toFixed(1)} s`);
  // Keep probing until acme's backlog is gone, so B is measured across the whole backlog.
  for (;;) {
    const ov = await http('GET', `${API_URL}/v1/overview`);
    const acme = ov.body?.tenants?.find((t) => t.id === 'acme');
    if (acme && acme.backlog === 0) break;
    await sleep(1000);
  }
  done = true;
  await probe;
  console.log(`flood: acme backlog drained ${((Date.now() - started) / 1000).toFixed(1)} s after the flood started`);
}

async function weights() {
  // Large enough that both tenants still have a backlog after publishing ends.
  const count = Number(opts.count ?? 40_000);
  await Promise.all([backlog('acme', count, 500, 2), backlog('globex', count, 500, 2)]);
}

const t0 = Date.now();
const progress = setInterval(() => console.log(`  accepted ${accepted} events...`), 5000);
if (mode === 'mixed') await mixed();
else if (mode === 'flood') await flood();
else if (mode === 'weights') await weights();
else throw new Error(`unknown mode ${mode}`);
clearInterval(progress);
console.log(`${mode}: ${accepted} events accepted in ${((Date.now() - t0) / 1000).toFixed(1)} s (${Math.round(accepted / ((Date.now() - t0) / 1000))}/s)`);
