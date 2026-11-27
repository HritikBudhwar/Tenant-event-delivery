import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { startStack, startPartner, waitFor } from '../helpers/stack.js';

let stack;
let partner;
afterEach(async () => {
  await stack?.stop();
  await partner?.close();
});

const batch = (prefix, keys, perKey, offset = 0) =>
  Array.from({ length: keys * perKey }, (_, i) => ({
    partition_key: `${prefix}-${(i % keys) + offset}`,
    event_type: 'order.updated',
    payload: { i },
  }));

async function flood(apiKey, prefix, total, keys) {
  for (let sent = 0; sent < total; sent += 500) {
    await stack.publish(apiKey, batch(prefix, keys, Math.min(500, total - sent) / keys, 0));
  }
}

test('noisy neighbour: tenant B is delivered promptly while tenant A has a large backlog', async () => {
  stack = await startStack({ workers: 2, env: { WORKER_CONCURRENCY: '8', MAX_INFLIGHT_PER_ENDPOINT: '8' } });
  partner = await startPartner(() => ({ status: 200, delayMs: 15 }));
  const a = await stack.tenant('a-noisy');
  const b = await stack.tenant('b-quiet');
  await stack.endpoint({ id: 'a-ep', tenant_id: 'a-noisy', url: partner.url('/a') });
  await stack.endpoint({ id: 'b-ep', tenant_id: 'b-quiet', url: partner.url('/b') });

  await flood(a, 'a', 6000, 500);
  stack.start();
  await waitFor(() => partner.ok('/a').length > 200, { message: 'A draining' });

  for (let i = 0; i < 10; i++) await stack.publish(b, { partition_key: `b-${i}`, event_type: 'order.updated', payload: {} });
  await waitFor(() => partner.ok('/b').length === 10, { message: 'B delivered' });

  const { rows } = await stack.pool.query(
    `SELECT extract(epoch FROM delivered_at - accepted_at) * 1000 AS ms FROM deliveries
      WHERE tenant_id = 'b-quiet' ORDER BY ms`,
  );
  const p95 = rows[Math.ceil(rows.length * 0.95) - 1].ms;
  const aBacklog = await stack.count(`SELECT count(*) FROM deliveries WHERE tenant_id = 'a-noisy' AND status = 'pending'`);
  assert.ok(p95 < 2000, `B p95 ${p95} ms`);
  assert.ok(aBacklog > 3000, `B was served while A still had ${aBacklog} pending (not after A's backlog)`);
});

test('weights 3:1 deliver about three A events per B event while both are backlogged', async () => {
  stack = await startStack({ workers: 2, env: { WORKER_CONCURRENCY: '8', MAX_INFLIGHT_PER_ENDPOINT: '8' } });
  partner = await startPartner(() => ({ status: 200, delayMs: 20 }));
  const a = await stack.tenant('heavy', 3);
  const b = await stack.tenant('light', 1);
  await stack.endpoint({ id: 'heavy-ep', tenant_id: 'heavy', url: partner.url('/heavy') });
  await stack.endpoint({ id: 'light-ep', tenant_id: 'light', url: partner.url('/light') });
  await flood(a, 'h', 3000, 500);
  await flood(b, 'l', 3000, 500);

  stack.start();
  await waitFor(() => partner.ok().length >= 1200, { timeout: 30_000, message: '1200 deliveries' });
  // Skip the warm-up, then measure a window where both tenants are still backlogged.
  const window = partner.ok().sort((x, y) => x.respondedAt - y.respondedAt).slice(200, 1200);
  const heavy = window.filter((r) => r.path === '/heavy').length;
  const light = window.filter((r) => r.path === '/light').length;
  const ratio = heavy / light;
  assert.ok(ratio > 2.4 && ratio < 3.6, `A:B = ${heavy}:${light} = ${ratio.toFixed(2)}`);
});
