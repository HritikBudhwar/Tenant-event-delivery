import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { startStack, startPartner, checkOrdering, checkInvariants, waitFor } from '../helpers/stack.js';

let stack;
let partner;

before(async () => {
  // Breaker effectively off and plenty of attempts: this test is about ordering under
  // random failures, not about dead-lettering.
  stack = await startStack({ workers: 2, env: { MAX_ATTEMPTS: '50', BREAKER_FAILURES: '100000' } });
  partner = await startPartner();
});
after(async () => {
  await stack.stop();
  await partner.close();
});

test('per-key order holds on two workers while the partner fails 40% of requests', async () => {
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'flaky', tenant_id: 'acme', url: partner.url('/flaky') });
  partner.handler = () => ({ status: Math.random() < 0.4 ? 500 : 200, delayMs: Math.random() * 5 });

  const KEYS = 40;
  const PER_KEY = 12;
  stack.start();
  // Publish each key's events in order (one request at a time per key), keys in parallel.
  await Promise.all(
    Array.from({ length: KEYS }, async (_, k) => {
      for (let s = 1; s <= PER_KEY; s++) {
        await stack.publish(key, { partition_key: `order-${k}`, event_type: 'order.updated', payload: { s } });
      }
    }),
  );
  await waitFor(() => stack.count(`SELECT count(*) = ${KEYS * PER_KEY} FROM deliveries WHERE status = 'delivered'`).then(Boolean), {
    timeout: 60_000,
    message: 'all deliveries',
  });

  const ok = partner.ok('/flaky');
  const { violations, lanes } = checkOrdering(ok);
  assert.deepEqual(violations, []);
  assert.equal(lanes, KEYS);
  assert.ok(partner.requests.some((r) => r.status === 500), 'failures were injected');
  // Both workers shared the work.
  for (const w of stack.workers) assert.ok(w.stats.delivered > 0, `${w.id} delivered nothing`);
  assert.deepEqual(await checkInvariants(stack.pool), []);
});

test('a failing key blocks only itself: order-42 waits, order-43 flows', async () => {
  const key = await stack.tenant('globex');
  await stack.endpoint({ id: 'hol', tenant_id: 'globex', url: partner.url('/hol') });
  let paidFails = true;
  partner.handler = (ctx) =>
    ctx.path === '/hol' && ctx.body.partition_key === 'order-42' && ctx.body.event_type === 'paid' && paidFails
      ? { status: 500 }
      : { status: 200 };

  await stack.publish(key, { partition_key: 'order-42', event_type: 'paid', payload: {} });
  await stack.publish(key, { partition_key: 'order-42', event_type: 'shipped', payload: {} });
  await stack.publish(key, { partition_key: 'order-43', event_type: 'paid', payload: {} });
  await stack.publish(key, { partition_key: 'order-43', event_type: 'shipped', payload: {} });

  await waitFor(() => partner.ok('/hol').filter((r) => r.body.partition_key === 'order-43').length === 2, {
    message: 'order-43 delivered',
  });
  // Several failed attempts for paid have happened, and shipped was never sent.
  await waitFor(() => partner.requests.filter((r) => r.path === '/hol' && r.status === 500).length >= 2);
  assert.equal(
    partner.requests.filter((r) => r.path === '/hol' && r.body.partition_key === 'order-42' && r.body.event_type === 'shipped').length,
    0,
    'shipped must not overtake paid',
  );

  paidFails = false;
  await waitFor(() => partner.ok('/hol').filter((r) => r.body.partition_key === 'order-42').length === 2, {
    message: 'order-42 delivered after recovery',
  });
  const order42 = partner.ok('/hol').filter((r) => r.body.partition_key === 'order-42').map((r) => r.body.event_type);
  assert.deepEqual(order42, ['paid', 'shipped']);
});
