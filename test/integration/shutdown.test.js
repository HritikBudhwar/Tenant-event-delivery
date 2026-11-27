import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { startStack, startPartner, checkOrdering, checkInvariants, waitFor } from '../helpers/stack.js';
import { claimLanes, completeSuccess } from '../../src/worker/lanes.js';

let stack;
let partner;
afterEach(async () => {
  await stack?.stop();
  await partner?.close();
});

const KEYS = 20;
const PER_KEY = 5;
async function publishWork(apiKey) {
  // One batch per round so each key's events are accepted in order.
  for (let s = 1; s <= PER_KEY; s++) {
    await stack.publish(
      apiKey,
      Array.from({ length: KEYS }, (_, k) => ({ partition_key: `order-${k}`, event_type: 'step', payload: { s } })),
    );
  }
}
const allDelivered = () =>
  waitFor(() => stack.count(`SELECT count(*) = ${KEYS * PER_KEY} FROM deliveries WHERE status = 'delivered'`).then(Boolean), {
    timeout: 30_000,
    message: 'all deliveries',
  });

test('SIGTERM-style drain: in-flight deliveries finish and are acked, the other worker continues', async () => {
  stack = await startStack({ workers: 2 });
  partner = await startPartner(() => ({ status: 200, delayMs: 200 }));
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep', tenant_id: 'acme', url: partner.url('/ep') });
  await publishWork(key);
  stack.start();

  const [w1, w2] = stack.workers;
  await waitFor(() => w1.inFlight.size > 0, { message: 'w1 busy' });
  const inFlightAtStop = w1.inFlight.size;
  await w1.stop();
  assert.equal(w1.state, 'stopped');
  assert.equal(w1.stats.released, 0, 'nothing aborted: every in-flight delivery completed');
  assert.ok(w1.stats.delivered >= inFlightAtStop);

  await allDelivered();
  assert.ok(w2.stats.delivered > 0);
  const { violations, duplicates } = checkOrdering(partner.ok());
  assert.deepEqual(violations, []);
  assert.equal(duplicates, 0, 'a graceful drain produces no duplicates');
  assert.deepEqual(await checkInvariants(stack.pool), []);
});

test('drain deadline: unfinished deliveries are released unacked and resumed by the other worker', async () => {
  stack = await startStack({
    workers: 2,
    env: { DELIVERY_TIMEOUT_MS: '3000', LEASE_MS: '6000', DRAIN_TIMEOUT_MS: '150' },
  });
  partner = await startPartner(() => ({ status: 200, delayMs: 600 }));
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep', tenant_id: 'acme', url: partner.url('/ep') });
  await publishWork(key);
  stack.start();

  const [w1] = stack.workers;
  await waitFor(() => w1.inFlight.size > 0, { message: 'w1 busy' });
  await w1.stop();
  assert.ok(w1.stats.released > 0, 'some deliveries were cut off by the drain deadline');
  const releasedLeases = await stack.count(`SELECT count(*) FROM lanes WHERE lease_owner = 'w1'`);
  assert.equal(releasedLeases, 0, 'w1 holds no leases after stopping: handover is immediate');

  await allDelivered();
  const { violations, duplicates } = checkOrdering(partner.ok());
  assert.deepEqual(violations, []);
  // The partner may have processed a cut-off request: that's an allowed
  // at-least-once duplicate, and it carries the same delivery id (checked above).
  assert.ok(duplicates <= w1.stats.released);
});

test('kill -9 mid-delivery: leases expire, the other worker resumes; no loss, order kept', async () => {
  stack = await startStack({ workers: 2 });
  partner = await startPartner(() => ({ status: 200, delayMs: 100 }));
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep', tenant_id: 'acme', url: partner.url('/ep') });
  await publishWork(key);
  stack.start();

  const [w1, w2] = stack.workers;
  await waitFor(() => w1.inFlight.size > 0, { message: 'w1 busy' });
  w1.crash(); // no acks, no releases: its leases simply stay until they expire
  const orphaned = await stack.count(`SELECT count(*) FROM lanes WHERE lease_owner = 'w1' AND ready_at > now()`);
  assert.ok(orphaned > 0, 'crashed worker left leased lanes behind');

  await allDelivered();
  assert.ok(w2.stats.delivered > 0);
  const { violations } = checkOrdering(partner.ok());
  assert.deepEqual(violations, [], 'duplicates (if any) keep their delivery id and order');
  const pending = await stack.count(`SELECT coalesce(sum(pending), 0) FROM lanes`);
  assert.equal(pending, 0);
  assert.deepEqual(await checkInvariants(stack.pool), []);
});

test('fencing: a worker whose lease expired cannot acknowledge after another worker took over', async () => {
  stack = await startStack({ workers: 0 });
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep', tenant_id: 'acme', url: 'http://127.0.0.1:9/never' });
  await stack.publish(key, { partition_key: 'k', event_type: 'a', payload: {} });

  const [stale] = await claimLanes(stack.pool, { endpointId: 'ep', limit: 1, workerId: 'old', leaseMs: 50 });
  await sleep(100); // "old" stalls (GC pause, network partition) past its lease
  const [fresh] = await claimLanes(stack.pool, { endpointId: 'ep', limit: 1, workerId: 'new', leaseMs: 5000 });
  assert.equal(fresh.delivery_id, stale.delivery_id, 'same head event re-claimed');
  assert.notEqual(fresh.lease_token, stale.lease_token);

  assert.equal(await completeSuccess(stack.pool, stale, { status: 200, durationMs: 1 }), false, 'stale ack rejected');
  assert.equal(await stack.count(`SELECT count(*) FROM deliveries WHERE status = 'delivered'`), 0);
  assert.equal(await completeSuccess(stack.pool, fresh, { status: 200, durationMs: 1 }), true);
  assert.deepEqual(await checkInvariants(stack.pool), []);
});

test('lease budget: a worker stalled before sending releases the lane instead of sending late', async () => {
  stack = await startStack({ workers: 1 }); // LEASE_MS 2000, DELIVERY_TIMEOUT_MS 800 in tests
  partner = await startPartner(() => ({ status: 200 }));
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep', tenant_id: 'acme', url: partner.url('/ep') });
  const [w] = stack.workers;
  const original = w.endpointInfo.bind(w);
  let stalled = 0;
  w.endpointInfo = async (id) => {
    if (stalled++ === 0) await sleep(1500); // e.g. a very slow database round trip
    return original(id);
  };
  await stack.publish(key, { partition_key: 'k', event_type: 'a', payload: {} });
  stack.start();
  await waitFor(() => partner.ok().length === 1, { message: 'delivered on a later claim' });
  assert.equal(w.stats.delivered, 1);
  assert.equal(partner.requests.length, 1, 'the stalled attempt never went on the wire');
});

test('a leased lane is never claimed twice, even by many concurrent claimers', async () => {
  stack = await startStack({ workers: 0 });
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep', tenant_id: 'acme', url: 'http://127.0.0.1:9/never' });
  await stack.publish(key, Array.from({ length: 50 }, (_, i) => ({ partition_key: `k${i % 10}`, event_type: 'a', payload: {} })));
  const results = await Promise.all(
    Array.from({ length: 20 }, (_, i) => claimLanes(stack.pool, { endpointId: 'ep', limit: 5, workerId: `c${i}`, leaseMs: 5000 })),
  );
  const claimed = results.flat().map((r) => r.partition_key);
  assert.equal(claimed.length, 10, 'each of the 10 lanes claimed exactly once');
  assert.equal(new Set(claimed).size, 10);
  assert.ok(results.flat().every((r) => r.seq === 1), 'only the head event of each lane is handed out');
});
