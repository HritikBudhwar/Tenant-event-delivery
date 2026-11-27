import { test } from 'node:test';
import assert from 'node:assert/strict';
import { backoffDelay, parseRetryAfter } from '../../src/backoff.js';
import { signatureHeader, verifySignature, parseSignatureHeader } from '../../src/signing.js';

const retry = { baseMs: 500, maxMs: 60_000 };

test('backoff grows exponentially with jitter inside [step/2, step]', () => {
  for (let attempt = 1; attempt <= 12; attempt++) {
    const step = Math.min(60_000, 500 * 2 ** (attempt - 1));
    assert.equal(backoffDelay(attempt, retry, () => 0), step / 2);
    assert.equal(backoffDelay(attempt, retry, () => 1), step);
  }
});

test('backoff is capped', () => {
  assert.ok(backoffDelay(40, retry) <= 60_000);
});

test('Retry-After: delta seconds, HTTP date, garbage, and clamping', () => {
  const opts = { defaultMs: 5000, maxMs: 3_600_000 };
  const now = Date.parse('2026-11-27T10:00:00Z');
  assert.equal(parseRetryAfter('30', now, opts), 30_000);
  assert.equal(parseRetryAfter('Fri, 27 Nov 2026 10:00:45 GMT', now, opts), 45_000);
  assert.equal(parseRetryAfter('soon', now, opts), 5000);
  assert.equal(parseRetryAfter(null, now, opts), 5000);
  assert.equal(parseRetryAfter('999999', now, opts), 3_600_000);
  assert.equal(parseRetryAfter('Fri, 27 Nov 2026 09:00:00 GMT', now, opts), 0);
});

test('during rotation both signatures are sent and either key verifies', () => {
  const keys = [
    { version: 1, secret: 'old-secret' },
    { version: 2, secret: 'new-secret' },
  ];
  const body = '{"hello":"world"}';
  const header = signatureHeader(keys, 1700000000, body);
  assert.deepEqual([...parseSignatureHeader(header).keys()], ['v1', 'v2']);
  assert.ok(verifySignature(header, 'old-secret', 1700000000, body));
  assert.ok(verifySignature(header, 'new-secret', 1700000000, body));
  assert.ok(!verifySignature(header, 'other-secret', 1700000000, body));
  assert.ok(!verifySignature(header, 'new-secret', 1700000001, body), 'timestamp is signed');
  assert.ok(!verifySignature(header, 'new-secret', 1700000000, `${body} `), 'body is signed');
});
