import { test } from 'node:test';
import assert from 'node:assert/strict';
import { acquire, release, recordResult, blockedUntil } from '../../src/worker/endpointGate.js';

const cfg = { failureThreshold: 5, windowMs: 10_000, openMs: 30_000, probeTimeoutMs: 20_000 };
const base = (over = {}) => ({
  ratePerSec: null,
  burst: 10,
  tokens: 10,
  tokensAt: 0,
  pausedUntil: null,
  circuit: 'closed',
  openUntil: null,
  probeDeadline: null,
  recentFailures: [],
  ...over,
});
const fail = (s, at, probe = false) => recordResult(s, at, { kind: 'failure' }, probe, cfg);

test('circuit opens on the 5th failure within 10 seconds', () => {
  let s = base();
  for (let i = 0; i < 4; i++) s = fail(s, 1000 + i * 1000);
  assert.equal(s.circuit, 'closed');
  s = fail(s, 5000);
  assert.equal(s.circuit, 'open');
  assert.equal(s.openUntil, 35_000);
  assert.equal(acquire(s, 6000, 5, cfg).granted, 0, 'no requests while open');
});

test('5 failures spread over more than 10 seconds do not open the circuit', () => {
  let s = base();
  for (let i = 0; i < 10; i++) s = fail(s, i * 2600);
  assert.equal(s.circuit, 'closed');
});

test('after the open period exactly one half-open probe is admitted', () => {
  let s = base();
  for (let i = 0; i < 5; i++) s = fail(s, i);
  const first = acquire(s, 30_010, 8, cfg);
  assert.equal(first.granted, 1);
  assert.equal(first.probe, true);
  assert.equal(first.state.circuit, 'half_open');
  const second = acquire(first.state, 30_020, 8, cfg);
  assert.equal(second.granted, 0, 'second caller must wait for the probe');
  assert.equal(blockedUntil(first.state, 30_020).reason, 'probe_in_flight');
});

test('successful probe closes the circuit; failed probe re-opens it for another 30s', () => {
  let s = base();
  for (let i = 0; i < 5; i++) s = fail(s, i);
  const probe = acquire(s, 31_000, 1, cfg).state;
  const ok = recordResult(probe, 31_500, { kind: 'success' }, true, cfg);
  assert.equal(ok.circuit, 'closed');
  assert.equal(acquire(ok, 31_600, 4, cfg).granted, 4);

  const bad = fail(probe, 31_500, true);
  assert.equal(bad.circuit, 'open');
  assert.equal(bad.openUntil, 61_500);
});

test('late results from requests started before the circuit opened do not move it', () => {
  let s = base();
  for (let i = 0; i < 5; i++) s = fail(s, i);
  const probe = acquire(s, 31_000, 1, cfg).state;
  // A non-probe success arriving while half-open must not close the circuit.
  assert.equal(recordResult(probe, 31_100, { kind: 'success' }, false, cfg).circuit, 'half_open');
  // A non-probe failure while open must not extend the open period.
  assert.equal(fail(s, 10).openUntil, s.openUntil);
});

test('a probe whose worker died is replaced after the probe deadline', () => {
  let s = base();
  for (let i = 0; i < 5; i++) s = fail(s, i);
  const probe = acquire(s, 31_000, 1, cfg).state; // worker crashes, never reports
  assert.equal(acquire(probe, 40_000, 1, cfg).granted, 0);
  const retry = acquire(probe, 51_001, 1, cfg);
  assert.equal(retry.granted, 1);
  assert.equal(retry.probe, true);
});

test('releasing an unused probe lets the next caller probe immediately', () => {
  let s = base();
  for (let i = 0; i < 5; i++) s = fail(s, i);
  const probe = acquire(s, 31_000, 1, cfg).state;
  const released = release(probe, 31_001, 1, true);
  assert.equal(acquire(released, 31_002, 1, cfg).granted, 1);
});

test('429 Retry-After pauses the endpoint without counting as a failure', () => {
  const s = recordResult(base(), 1000, { kind: 'rate_limited', retryAfterMs: 30_000 }, false, cfg);
  assert.equal(s.pausedUntil, 31_000);
  assert.deepEqual(s.recentFailures, []);
  assert.equal(acquire(s, 30_999, 1, cfg).granted, 0);
  assert.equal(blockedUntil(s, 2000).reason, 'retry_after');
  assert.equal(acquire(s, 31_000, 1, cfg).granted, 1);
});

test('token bucket: burst then steady rate, never more than allowed', () => {
  let s = base({ ratePerSec: 5, burst: 5, tokens: 5, tokensAt: 0 });
  const a = acquire(s, 0, 100, cfg);
  assert.equal(a.granted, 5, 'full burst available');
  s = a.state;
  assert.equal(acquire(s, 100, 10, cfg).granted, 0, '0.5 tokens after 100ms');
  const b = acquire(s, 1000, 10, cfg);
  assert.equal(b.granted, 5, '5 tokens refilled after 1s');
  // Over 10 seconds of constant demand, grants are capped at burst + rate * t.
  let granted = 0;
  s = base({ ratePerSec: 5, burst: 5, tokens: 5, tokensAt: 0 });
  for (let t = 0; t <= 10_000; t += 50) {
    const r = acquire(s, t, 100, cfg);
    granted += r.granted;
    s = r.state;
  }
  assert.ok(granted <= 5 + 5 * 10, `granted ${granted}`);
  assert.ok(granted >= 54, `granted ${granted}`);
});

test('released tokens are returned but never exceed burst', () => {
  const s = acquire(base({ ratePerSec: 1, burst: 3, tokens: 3, tokensAt: 0 }), 0, 3, cfg).state;
  assert.equal(release(s, 0, 2, false).tokens, 2);
  assert.equal(release(base({ ratePerSec: 1, burst: 3, tokens: 3 }), 0, 5, false).tokens, 3);
});
