import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DeficitRoundRobin } from '../../src/worker/scheduler.js';

/** Simulate a worker that frees `slotsPerRound` slots per round and always uses them. */
function run(drr, tenants, rounds, slotsPerRound = 1) {
  const served = new Map(tenants.map((t) => [t.id, 0]));
  for (let i = 0; i < rounds; i++) {
    for (const [id, n] of drr.plan(tenants, slotsPerRound)) {
      served.set(id, served.get(id) + n);
      drr.settle(id, n, n);
    }
  }
  return served;
}

test('weights 3:1 give exactly 3:1 slots when both tenants are backlogged', () => {
  const served = run(new DeficitRoundRobin(1), [{ id: 'a', weight: 3 }, { id: 'b', weight: 1 }], 400);
  assert.equal(served.get('a'), 300);
  assert.equal(served.get('b'), 100);
});

test('ratio holds with larger quantum and bursty slot availability', () => {
  const drr = new DeficitRoundRobin(4);
  const served = run(drr, [{ id: 'a', weight: 3 }, { id: 'b', weight: 1 }], 1000, 7);
  const ratio = served.get('a') / served.get('b');
  assert.ok(Math.abs(ratio - 3) < 0.05, `ratio ${ratio}`);
});

test('noisy neighbour: a newly active tenant is served within one ring cycle', () => {
  const drr = new DeficitRoundRobin(2);
  // Tenant A has been hogging the scheduler alone for a long time.
  run(drr, [{ id: 'a', weight: 1 }], 10_000);
  // B arrives with a handful of events. Count slots handed out before B's first one.
  const both = [{ id: 'a', weight: 1 }, { id: 'b', weight: 1 }];
  let before = 0;
  for (;;) {
    const grants = drr.plan(both, 1);
    if (grants.has('b')) break;
    before += 1;
    for (const [id, n] of grants) drr.settle(id, n, n);
  }
  assert.ok(before <= 2, `B waited ${before} slots`); // at most A's quantum
});

test('an idle tenant does not bank credit and burst later', () => {
  const drr = new DeficitRoundRobin(1);
  const tenants = [{ id: 'a', weight: 1 }, { id: 'b', weight: 5 }];
  // B is granted slots but has no work (uses 0): its credit is dropped every time.
  for (let i = 0; i < 100; i++) {
    for (const [id, n] of drr.plan(tenants, 1)) drr.settle(id, n, id === 'b' ? 0 : n);
  }
  assert.ok((drr.deficit.get('b') ?? 0) < 1);
  // When B becomes busy, it gets its weighted share, not 100 rounds of saved credit.
  const served = run(drr, tenants, 60);
  assert.equal(served.get('b'), 50);
  assert.equal(served.get('a'), 10);
});

test('tenants that go inactive are dropped from the ring', () => {
  const drr = new DeficitRoundRobin(1);
  run(drr, [{ id: 'a', weight: 1 }, { id: 'b', weight: 1 }], 10);
  const grants = drr.plan([{ id: 'b', weight: 1 }], 5);
  assert.deepEqual([...grants.keys()], ['b']);
  assert.equal(grants.get('b'), 5);
  assert.equal(drr.deficit.has('a'), false);
});

test('plan never grants more slots than available', () => {
  const drr = new DeficitRoundRobin(3);
  const tenants = [{ id: 'a', weight: 7 }, { id: 'b', weight: 2 }, { id: 'c', weight: 1 }];
  for (let slots = 0; slots < 50; slots++) {
    const grants = drr.plan(tenants, slots);
    const total = [...grants.values()].reduce((s, n) => s + n, 0);
    assert.equal(total, slots);
    for (const [id, n] of grants) drr.settle(id, n, n);
  }
});
