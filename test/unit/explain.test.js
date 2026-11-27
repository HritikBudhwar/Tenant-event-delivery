import { test } from 'node:test';
import assert from 'node:assert/strict';
import { explain } from '../../src/diagnostics/explain.js';

const now = 1_000_000;
const endpoint = (over = {}) => ({
  id: 'ep-1',
  rate_per_sec: null,
  circuit_state: 'closed',
  circuit_open_until: null,
  paused_until: null,
  last_error: null,
  backlog: 0,
  in_flight: 0,
  backing_off_keys: 0,
  parked_keys: 0,
  p95_response_ms: 40,
  ...over,
});
const snap = (over = {}) => ({
  now,
  workers_alive: 2,
  fair_share: 0.25,
  other_backlog: 0,
  tenant: { id: 'b', weight: 1, backlog: 0, share_last_60s: 0, latency_ms: { p95: 120 } },
  endpoints: [endpoint()],
  ...over,
});

test('healthy tenant gets an ok status and its p95 in the headline', () => {
  const d = explain(snap());
  assert.equal(d.status, 'ok');
  assert.match(d.headline, /Healthy.*120 ms/);
});

test('open circuit is the top finding and names the endpoint and wait time', () => {
  const d = explain(
    snap({
      tenant: { id: 'b', weight: 1, backlog: 900, share_last_60s: 0.01 },
      other_backlog: 50_000,
      endpoints: [
        endpoint({ id: 'ep-slow', backlog: 100, p95_response_ms: 9000 }),
        endpoint({
          id: 'ep-down',
          circuit_state: 'open',
          circuit_open_until: now + 21_000,
          backlog: 800,
          last_error: 'HTTP 500',
        }),
      ],
    }),
  );
  assert.equal(d.status, 'critical');
  assert.equal(d.findings[0].code, 'circuit_open');
  assert.match(d.headline, /ep-down.*21s.*HTTP 500.*800 deliveries/);
  assert.ok(d.findings.some((f) => f.code === 'slow_endpoint' && f.endpoint === 'ep-slow'));
  assert.ok(d.findings.some((f) => f.code === 'below_fair_share'));
});

test('Retry-After pause, DLQ-parked keys and retries are all reported', () => {
  const d = explain(
    snap({
      tenant: { id: 'b', weight: 1, backlog: 30, share_last_60s: 0.3 },
      endpoints: [
        endpoint({ id: 'ep-429', paused_until: now + 30_000, backlog: 20 }),
        endpoint({ id: 'ep-flaky', backing_off_keys: 3, parked_keys: 1, backlog: 10, last_error: 'timeout after 15000ms' }),
      ],
    }),
  );
  const codes = d.findings.map((f) => f.code);
  assert.ok(codes.includes('retry_after'));
  assert.ok(codes.includes('retrying'));
  assert.ok(codes.includes('dlq_parked'));
});

test('a backlog with no endpoint problem is attributed to the tenant\'s own volume', () => {
  const d = explain(
    snap({
      tenant: { id: 'a', weight: 3, backlog: 90_000, share_last_60s: 0.74 },
      fair_share: 0.75,
      other_backlog: 10,
      endpoints: [endpoint({ backlog: 90_000 })],
    }),
  );
  assert.equal(d.findings[0].code, 'own_volume');
});

test('no live workers is critical', () => {
  const d = explain(snap({ workers_alive: 0, tenant: { id: 'b', weight: 1, backlog: 5, share_last_60s: 0 } }));
  assert.equal(d.findings[0].code, 'no_workers');
});
