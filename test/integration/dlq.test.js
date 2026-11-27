import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { startStack, startPartner, checkInvariants, waitFor } from '../helpers/stack.js';

let stack;
let partner;
let key;
let paidFails = true;

before(async () => {
  stack = await startStack({ workers: 2, env: { MAX_ATTEMPTS: '3', BREAKER_FAILURES: '100000' } });
  partner = await startPartner((ctx) =>
    ctx.body.partition_key === 'order-42' && ctx.body.event_type === 'paid' && paidFails ? { status: 500 } : { status: 200 },
  );
  key = await stack.tenant('acme');
  await stack.endpoint({ id: 'shop', tenant_id: 'acme', url: partner.url('/shop') });
  stack.start();
});
after(async () => {
  await stack.stop();
  await partner.close();
});

const dead = () =>
  stack.pool
    .query(`SELECT e.event_type, d.seq, d.dead_reason FROM deliveries d JOIN events e ON e.id = d.event_id
             WHERE d.status = 'dead' ORDER BY d.seq`)
    .then((r) => r.rows);

test('after N failed attempts the event and every later event for the key go to the DLQ in order', async () => {
  await stack.publish(key, { partition_key: 'order-42', event_type: 'paid', payload: {} });
  await stack.publish(key, { partition_key: 'order-42', event_type: 'shipped', payload: {} });
  await stack.publish(key, { partition_key: 'order-43', event_type: 'paid', payload: {} });

  await waitFor(async () => (await dead()).length === 2, { message: 'dead-lettering' });
  assert.deepEqual(await dead(), [
    { event_type: 'paid', seq: 1, dead_reason: 'max_attempts' },
    { event_type: 'shipped', seq: 2, dead_reason: 'blocked_by_earlier_event' },
  ]);
  assert.equal(partner.requests.filter((r) => r.body.partition_key === 'order-42' && r.body.event_type === 'paid').length, 3);
  assert.equal(partner.ok().filter((r) => r.body.partition_key === 'order-42').length, 0, 'shipped never sent');
  await waitFor(() => partner.ok().some((r) => r.body.partition_key === 'order-43'), { message: 'other key unaffected' });

  const parked = await stack.api('GET', '/v1/dlq?tenant_id=acme');
  assert.equal(parked.body.length, 1);
  assert.equal(parked.body[0].partition_key, 'order-42');
  assert.equal(parked.body[0].dead_events, 2);
  assert.equal(parked.body[0].head_error, 'HTTP 500');
});

test('new events for a parked key join it in the DLQ instead of overtaking it', async () => {
  await stack.publish(key, { partition_key: 'order-42', event_type: 'delivered', payload: {} });
  const rows = await dead();
  assert.deepEqual(rows.at(-1), { event_type: 'delivered', seq: 3, dead_reason: 'key_parked_in_dlq' });
  assert.equal(partner.ok().filter((r) => r.body.partition_key === 'order-42').length, 0);
  assert.deepEqual(await checkInvariants(stack.pool), []);
});

test('DLQ replay re-delivers the parked key in its original order', async () => {
  paidFails = false;
  const r = await stack.api('POST', '/v1/dlq/replay', { endpoint_id: 'shop', partition_key: 'order-42' });
  assert.deepEqual(r.body, { lanes: 1, events: 3 });

  await waitFor(() => partner.ok().filter((x) => x.body.partition_key === 'order-42').length === 3, { message: 'replay' });
  const order = partner.ok().filter((x) => x.body.partition_key === 'order-42');
  assert.deepEqual(order.map((x) => x.body.event_type), ['paid', 'shipped', 'delivered']);
  assert.deepEqual(order.map((x) => x.body.sequence), [1, 2, 3]);

  // After replay the key is live again: a new event flows straight through.
  await stack.publish(key, { partition_key: 'order-42', event_type: 'returned', payload: {} });
  await waitFor(() => partner.ok().filter((x) => x.body.partition_key === 'order-42').length === 4);
  assert.equal((await dead()).length, 0);
  assert.deepEqual(await checkInvariants(stack.pool), []);
});
