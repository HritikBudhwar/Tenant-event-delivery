import { withTx } from '../db/pool.js';
import * as gate from './endpointGate.js';

export const STATE_COLUMNS = `rate_per_sec, burst, tokens, tokens_at, paused_until, circuit_state,
  circuit_open_until, probe_deadline, recent_failures`;

const ms = (d) => (d == null ? null : d.getTime());
const date = (n) => (n == null ? null : new Date(n));

export function rowToState(row) {
  return {
    ratePerSec: row.rate_per_sec,
    burst: row.burst,
    tokens: row.tokens,
    tokensAt: ms(row.tokens_at),
    pausedUntil: ms(row.paused_until),
    circuit: row.circuit_state,
    openUntil: ms(row.circuit_open_until),
    probeDeadline: ms(row.probe_deadline),
    recentFailures: (row.recent_failures ?? []).map(ms),
  };
}

/**
 * Lock the endpoint row, let `decide(state, nowMs)` compute the next state, and
 * write it back. Uses the database clock so every replica agrees on time.
 *
 * FOR NO KEY UPDATE, not FOR UPDATE: every ingest that inserts a lane takes a
 * FOR KEY SHARE lock on this row (the foreign key check). FOR UPDATE conflicts with
 * that, so during a flood the scheduler would queue behind the flooding tenant's
 * ingest transactions and stall every tenant. We never change the key, so the
 * weaker lock is enough and doesn't conflict.
 */
async function withEndpointState(pool, endpointId, decide) {
  return withTx(pool, async (client) => {
    const { rows } = await client.query(
      `SELECT ${STATE_COLUMNS}, clock_timestamp() AS now FROM endpoints WHERE id = $1 FOR NO KEY UPDATE`,
      [endpointId],
    );
    if (rows.length === 0) return { missing: true };
    const now = rows[0].now.getTime();
    const before = rowToState(rows[0]);
    const { state, ...out } = decide(before, now);
    await client.query(
      `UPDATE endpoints SET tokens = $2, tokens_at = $3, paused_until = $4, circuit_state = $5,
         circuit_open_until = $6, probe_deadline = $7, recent_failures = $8::timestamptz[]
       WHERE id = $1`,
      [
        endpointId,
        state.tokens,
        date(state.tokensAt),
        date(state.pausedUntil),
        state.circuit,
        date(state.openUntil),
        date(state.probeDeadline),
        state.recentFailures.map(date),
      ],
    );
    return { ...out, now, before: before.circuit, after: state.circuit, state };
  });
}

export function acquirePermits(pool, endpointId, want, breakerCfg) {
  return withEndpointState(pool, endpointId, (state, now) => {
    const r = gate.acquire(state, now, want, breakerCfg);
    return { state: r.state, granted: r.granted, probe: r.probe };
  });
}

export function releasePermits(pool, endpointId, unused, wasProbe) {
  return withEndpointState(pool, endpointId, (state, now) => ({
    state: gate.release(state, now, unused, wasProbe),
  }));
}

export function recordEndpointResult(pool, endpointId, result, wasProbe, breakerCfg, info = {}) {
  return withEndpointState(pool, endpointId, (state, now) => ({
    state: gate.recordResult(state, now, result, wasProbe, breakerCfg),
  })).then(async (r) => {
    if (info.status !== undefined || info.error !== undefined) {
      await pool.query('UPDATE endpoints SET last_status = $2, last_error = $3 WHERE id = $1', [
        endpointId,
        info.status ?? null,
        info.error ?? null,
      ]);
    }
    return r;
  });
}
