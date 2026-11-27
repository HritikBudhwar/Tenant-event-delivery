import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { startStack, startPartner, checkOrdering, waitFor } from '../helpers/stack.js';

let stack;
let partner;
afterEach(async () => {
  await stack?.stop();
  await partner?.close();
});

const events = (n, type, prefix = 'k') =>
  Array.from({ length: n }, (_, i) => ({ partition_key: `${prefix}-${i}`, event_type: type, payload: {} }));

test('429 Retry-After pauses only that endpoint; other endpoints of the same tenant keep flowing', async () => {
  stack = await startStack({ workers: 2 });
  let limited = true;
  partner = await startPartner((ctx) => {
    if (ctx.path === '/e' && limited) {
      limited = false;
      return { status: 429, headers: { 'retry-after': '2' } };
    }
    return { status: 200 };
  });
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep-e', tenant_id: 'acme', url: partner.url('/e'), event_types: ['to.e'] });
  await stack.endpoint({ id: 'ep-g', tenant_id: 'acme', url: partner.url('/g'), event_types: ['to.g'] });
  stack.start();

  // Trigger the 429, then wait until the pause is recorded.
  await stack.publish(key, events(1, 'to.e', 'e'));
  const pausedUntil = await waitFor(async () => {
    const { rows } = await stack.pool.query(`SELECT paused_until FROM endpoints WHERE id = 'ep-e'`);
    return rows[0].paused_until?.getTime();
  }, { message: 'pause recorded' });

  // New work for both endpoints arrives during the pause.
  const publishedAt = Date.now();
  await stack.publish(key, events(9, 'to.e', 'e2'));
  await stack.publish(key, events(10, 'to.g', 'g'));
  await waitFor(() => partner.ok('/g').length === 10, { message: 'G delivered' });
  assert.ok(Date.now() < pausedUntil, 'G was delivered while E was still paused');
  await waitFor(() => partner.ok('/e').length === 10, { message: 'E delivered after pause' });

  const sentDuringPause = partner.requests.filter((r) => r.path === '/e' && r.arrivedAt > publishedAt && r.arrivedAt < pausedUntil);
  assert.equal(sentDuringPause.length, 0, 'no request to E before Retry-After expired');
  const attempts = await stack.count(`SELECT max(attempts) FROM deliveries WHERE endpoint_id = 'ep-e'`);
  assert.equal(attempts, 1, '429 is not counted as a failed attempt');
});

test('circuit opens after 5 failures, sends nothing while open, one half-open probe, then closes', async () => {
  stack = await startStack({
    workers: 2,
    env: { BREAKER_FAILURES: '5', BREAKER_WINDOW_MS: '2000', BREAKER_OPEN_MS: '1000', MAX_ATTEMPTS: '100' },
  });
  let healthy = false;
  partner = await startPartner((ctx) => (ctx.path === '/f' && !healthy ? { status: 500 } : { status: 200, delayMs: 30 }));
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep-f', tenant_id: 'acme', url: partner.url('/f'), event_types: ['to.f'] });
  await stack.endpoint({ id: 'ep-ok', tenant_id: 'acme', url: partner.url('/ok'), event_types: ['to.ok'] });
  await stack.publish(key, events(20, 'to.f', 'f'));
  stack.start();

  const opened = await waitFor(async () => {
    const { rows } = await stack.pool.query(`SELECT circuit_state, circuit_open_until FROM endpoints WHERE id = 'ep-f'`);
    return rows[0].circuit_state === 'open' ? rows[0].circuit_open_until.getTime() : null;
  }, { message: 'circuit open' });
  const failuresAtOpen = partner.requests.filter((r) => r.path === '/f').length;

  // While open, the healthy endpoint of the same tenant is unaffected.
  await stack.publish(key, events(5, 'to.ok', 'ok'));
  await waitFor(() => partner.ok('/ok').length === 5, { message: 'other endpoint delivered while circuit open' });

  healthy = true;
  await waitFor(() => partner.ok('/f').length === 20, { message: 'delivery resumes after probe' });
  const fRequests = partner.requests.filter((r) => r.path === '/f').sort((a, b) => a.arrivedAt - b.arrivedAt);
  // Requests whose permits were granted before the circuit opened may still land
  // shortly after (they were already in progress). No new permit is granted while open.
  const inProgressGraceMs = 300;
  const sentWhileOpen = fRequests.filter((r) => r.arrivedAt > opened - 1000 + inProgressGraceMs && r.arrivedAt < opened);
  assert.equal(sentWhileOpen.length, 0, 'no new requests while the circuit is open');
  assert.ok(failuresAtOpen >= 5 && failuresAtOpen <= 5 + 16, `failures before open: ${failuresAtOpen}`);

  const afterOpen = fRequests.filter((r) => r.arrivedAt >= opened);
  const probe = afterOpen[0];
  const concurrentWithProbe = afterOpen.filter((r) => r !== probe && r.arrivedAt < probe.respondedAt);
  assert.equal(concurrentWithProbe.length, 0, 'exactly one half-open probe');
  const { rows } = await stack.pool.query(`SELECT circuit_state FROM endpoints WHERE id = 'ep-f'`);
  assert.equal(rows[0].circuit_state, 'closed');
  assert.deepEqual(checkOrdering(partner.ok('/f')).violations, []);
});

test('token-bucket rate limit is shared by both workers', async () => {
  stack = await startStack({ workers: 2 });
  partner = await startPartner(() => ({ status: 200 }));
  const key = await stack.tenant('acme');
  await stack.endpoint({ id: 'ep-r', tenant_id: 'acme', url: partner.url('/r'), rate_per_sec: 10, burst: 2 });
  await stack.publish(key, events(30, 'any'));
  stack.start();
  await waitFor(() => partner.ok('/r').length === 30, { message: 'rate-limited deliveries' });

  const times = partner.requests.map((r) => r.arrivedAt).sort((a, b) => a - b);
  let worst = 0;
  for (let i = 0; i < times.length; i++) {
    const inWindow = times.filter((t) => t >= times[i] && t < times[i] + 1000).length;
    worst = Math.max(worst, inWindow);
  }
  assert.ok(worst <= 12, `max requests in any 1 s window: ${worst} (limit 10/s + burst 2)`);
  assert.ok(times.at(-1) - times[0] >= 2500, 'took at least ~2.8 s for 30 requests at 10/s');
});
