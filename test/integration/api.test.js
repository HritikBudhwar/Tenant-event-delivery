import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { startStack, startPartner, checkInvariants, waitFor } from '../helpers/stack.js';
import { verifySignature } from '../../src/signing.js';

let stack;
let partner;
let key;

before(async () => {
  stack = await startStack({ workers: 1 });
  partner = await startPartner();
  key = await stack.tenant('acme');
});
after(async () => {
  await stack.stop();
  await partner.close();
});

test('idempotent ingest: a retried publish returns the original event and creates nothing new', async () => {
  await stack.endpoint({ id: 'idem', tenant_id: 'acme', url: partner.url('/idem') });
  const event = { partition_key: 'order-1', event_type: 'paid', payload: { amount: 10 } };
  const first = await stack.api('POST', '/v1/events', event, key, { 'idempotency-key': 'k-77' });
  const replay = await stack.api('POST', '/v1/events', event, key, { 'idempotency-key': 'k-77' });
  assert.equal(first.status, 202);
  assert.equal(replay.status, 200);
  assert.equal(replay.headers.get('idempotent-replay'), 'true');
  assert.equal(replay.body.event_id, first.body.event_id);
  assert.equal(await stack.count(`SELECT count(*) FROM events WHERE idempotency_key = 'k-77'`), 1);
  assert.equal(await stack.count(`SELECT count(*) FROM deliveries WHERE event_id = $1`, [first.body.event_id]), 1);

  // Concurrent retries of the same key also collapse to one event.
  const many = await Promise.all(
    Array.from({ length: 10 }, () => stack.api('POST', '/v1/events', event, key, { 'idempotency-key': 'k-88' })),
  );
  assert.equal(new Set(many.map((r) => r.body.event_id)).size, 1);
  assert.equal(await stack.count(`SELECT count(*) FROM events WHERE idempotency_key = 'k-88'`), 1);
});

test('concurrent batches on overlapping keys: no deadlocks, gap-free sequences per key', async () => {
  await stack.endpoint({ id: 'seq-a', tenant_id: 'acme', url: partner.url('/seq-a') });
  await stack.endpoint({ id: 'seq-b', tenant_id: 'acme', url: partner.url('/seq-b') });
  const batches = Array.from({ length: 12 }, (_, b) =>
    Array.from({ length: 40 }, (_, i) => ({
      partition_key: `hot-${(i * 7 + b) % 10}`, // every batch touches every key, in a different order
      event_type: 'x',
      payload: { b, i },
    })),
  );
  const results = await Promise.all(batches.map((events) => stack.api('POST', '/v1/events', { events }, key)));
  assert.ok(results.every((r) => r.status === 202), results.map((r) => r.status).join(','));
  assert.deepEqual(await checkInvariants(stack.pool), []);

  // Within one batch, a key's events keep their relative order in the sequence.
  const { rows } = await stack.pool.query(
    `SELECT e.payload->>'b' AS b, (e.payload->>'i')::int AS i, d.seq FROM deliveries d JOIN events e ON e.id = d.event_id
      WHERE d.endpoint_id = 'seq-a' AND d.partition_key = 'hot-3' ORDER BY d.seq`,
  );
  const byBatch = new Map();
  for (const r of rows) byBatch.set(r.b, [...(byBatch.get(r.b) ?? []), r.i]);
  for (const list of byBatch.values()) assert.deepEqual(list, [...list].sort((x, y) => x - y));
});

test('fan-out respects event_type subscriptions', async () => {
  await stack.endpoint({ id: 'only-paid', tenant_id: 'acme', url: partner.url('/p'), event_types: ['order.paid'] });
  const r = await stack.publish(key, { partition_key: 'fan', event_type: 'order.paid', payload: {} });
  const ids = await stack.pool.query('SELECT endpoint_id FROM deliveries WHERE event_id = $1 ORDER BY 1', [r.event_id]);
  assert.ok(ids.rows.some((x) => x.endpoint_id === 'only-paid'));
  const r2 = await stack.publish(key, { partition_key: 'fan', event_type: 'order.shipped', payload: {} });
  const ids2 = await stack.pool.query('SELECT endpoint_id FROM deliveries WHERE event_id = $1', [r2.event_id]);
  assert.ok(!ids2.rows.some((x) => x.endpoint_id === 'only-paid'));
});

test('rejects invalid input and missing credentials', async () => {
  const bad = [
    {},
    { partition_key: '', event_type: 'x', payload: {} },
    { partition_key: 'k', event_type: 'has space', payload: {} },
    { partition_key: 'k', event_type: 'x', payload: [1, 2] },
    { events: [] },
  ];
  for (const body of bad) assert.equal((await stack.api('POST', '/v1/events', body, key)).status, 400, JSON.stringify(body));
  assert.equal((await stack.api('POST', '/v1/events', { partition_key: 'k', event_type: 'x', payload: {} }, 'nope')).status, 401);
  assert.equal((await stack.api('GET', '/v1/tenants', undefined, key)).status, 401, 'tenant key is not an admin key');
  assert.equal((await stack.api('POST', '/v1/endpoints', { id: 'x', tenant_id: 'acme', url: 'ftp://x' })).status, 400);
  assert.equal((await stack.api('POST', '/v1/tenants', { id: 'acme' })).status, 409);
  const raw = await fetch(`${stack.base}/v1/events`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: `Bearer ${key}` },
    body: '{not json',
  });
  assert.equal(raw.status, 400);
});

test('key rotation: both signatures during overlap, partners can verify with either key', async () => {
  const ep = await stack.endpoint({ id: 'rot', tenant_id: 'acme', url: partner.url('/rot'), event_types: ['rot'] });
  const v1 = ep.signing_key.secret;
  stack.workers[0].state === 'idle' && stack.start();
  const deliveredCount = () => partner.ok('/rot').length;
  const send = async (n) => {
    await stack.publish(key, { partition_key: `rot-${n}`, event_type: 'rot', payload: { n } });
    await waitFor(() => deliveredCount() === n, { message: `rotation delivery ${n}` });
    return partner.ok('/rot').at(-1);
  };
  const verify = (r, secret) => verifySignature(r.headers['x-signature'], secret, r.headers['x-timestamp'], r.raw);

  const before = await send(1);
  assert.match(before.headers['x-signature'], /^v1=[0-9a-f]{64}$/);
  assert.ok(verify(before, v1));

  const rotated = await stack.api('POST', '/v1/endpoints/rot/keys/rotate', { overlap_seconds: 3600 });
  assert.equal(rotated.status, 201);
  const v2 = rotated.body.secret;
  await new Promise((r) => setTimeout(r, 150)); // worker endpoint cache TTL in tests
  const during = await send(2);
  assert.match(during.headers['x-signature'], /^v1=[0-9a-f]{64}, v2=[0-9a-f]{64}$/);
  assert.ok(verify(during, v1), 'old key still verifies');
  assert.ok(verify(during, v2), 'new key verifies');

  assert.equal((await stack.api('DELETE', '/v1/endpoints/rot/keys/v1')).status, 200);
  await new Promise((r) => setTimeout(r, 150));
  const after = await send(3);
  assert.match(after.headers['x-signature'], /^v2=[0-9a-f]{64}$/);
  assert.ok(!verify(after, v1));
  assert.ok(verify(after, v2));
  assert.equal((await stack.api('DELETE', '/v1/endpoints/rot/keys/v2')).status, 409, 'last key cannot be expired');
});

test('diagnostics explain an open circuit for the affected tenant', async () => {
  await stack.tenant('beta');
  await stack.endpoint({ id: 'beta-down', tenant_id: 'beta', url: partner.url('/down') });
  await stack.pool.query(
    `UPDATE endpoints SET circuit_state = 'open', circuit_open_until = now() + interval '20 seconds',
            last_error = 'HTTP 503' WHERE id = 'beta-down'`,
  );
  const r = await stack.api('GET', '/v1/tenants/beta/diagnostics');
  assert.equal(r.status, 200);
  assert.equal(r.body.diagnosis.status, 'critical');
  assert.equal(r.body.diagnosis.findings[0].code, 'circuit_open');
  assert.match(r.body.diagnosis.headline, /beta-down/);
  assert.equal((await stack.api('GET', '/v1/overview')).status, 200);
});
