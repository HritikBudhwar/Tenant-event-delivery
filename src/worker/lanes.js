import { withTx } from '../db/pool.js';
import { backoffDelay } from '../backoff.js';

/**
 * Endpoints that have at least one claimable lane, plus their protection state so
 * the worker can skip blocked endpoints without a write.
 */
export async function readyEndpoints(pool) {
  const { rows } = await pool.query(
    `SELECT e.*, t.weight, clock_timestamp() AS now
       FROM endpoints e
       JOIN tenants t ON t.id = e.tenant_id
      WHERE e.enabled
        AND EXISTS (SELECT 1 FROM lanes l
                     WHERE l.endpoint_id = e.id AND l.pending > 0 AND NOT l.parked
                       AND l.ready_at <= now())`,
  );
  return rows;
}

/**
 * Lease up to `limit` lanes of one endpoint and return each lane's head delivery.
 *
 * - FOR UPDATE SKIP LOCKED: two workers never lease the same lane, and neither
 *   blocks waiting for the other.
 * - ready_at is pushed to the lease expiry, so a leased lane is not claimable
 *   again until the lease ends. If the worker dies, the lane becomes claimable
 *   once that time passes.
 * - lease_token is a fresh fencing token. Completion writes require it, so a
 *   worker whose lease expired can't acknowledge after another worker took over.
 */
export async function claimLanes(pool, { endpointId, limit, workerId, leaseMs }) {
  const { rows } = await pool.query(
    `WITH cand AS (
       SELECT endpoint_id, partition_key FROM lanes
        WHERE endpoint_id = $1 AND pending > 0 AND NOT parked AND ready_at <= now()
        ORDER BY ready_at
        LIMIT $2
        FOR UPDATE SKIP LOCKED
     ), claimed AS (
       UPDATE lanes l
          SET ready_at = now() + $4::float8 * interval '1 millisecond',
              lease_owner = $3,
              lease_token = nextval('lease_token_seq')
         FROM cand
        WHERE l.endpoint_id = cand.endpoint_id AND l.partition_key = cand.partition_key
        RETURNING l.endpoint_id, l.partition_key, l.tenant_id, l.lease_token
     )
     SELECT c.endpoint_id, c.partition_key, c.tenant_id, c.lease_token,
            d.id AS delivery_id, d.seq, d.attempts, d.accepted_at,
            ev.id AS event_id, ev.event_type, ev.payload
       FROM claimed c
       LEFT JOIN LATERAL (
         SELECT * FROM deliveries d
          WHERE d.endpoint_id = c.endpoint_id AND d.partition_key = c.partition_key
            AND d.status = 'pending'
          ORDER BY d.seq
          LIMIT 1
       ) d ON true
       LEFT JOIN events ev ON ev.id = d.event_id`,
    [endpointId, limit, workerId, leaseMs],
  );
  return rows;
}

const LANE_KEY = 'endpoint_id = $1 AND partition_key = $2 AND lease_token = $3';

/**
 * Ack after a 2xx. One statement does both writes atomically. Returns false if the
 * lease was lost (another worker took over); the partner may then see the same
 * delivery id twice, which the at-least-once contract allows.
 */
export async function completeSuccess(pool, lane, { status, durationMs }) {
  const { rowCount } = await pool.query(
    `WITH lane AS (
       UPDATE lanes SET pending = pending - 1, ready_at = now(), lease_owner = NULL
        WHERE ${LANE_KEY}
        RETURNING 1
     )
     UPDATE deliveries
        SET status = 'delivered', delivered_at = now(), attempts = attempts + 1,
            last_attempt_at = now(), last_status = $5, last_duration_ms = $6, last_error = NULL
      WHERE id = $4 AND status = 'pending' AND EXISTS (SELECT 1 FROM lane)`,
    [lane.endpoint_id, lane.partition_key, lane.lease_token, lane.delivery_id, status, Math.round(durationMs)],
  );
  return rowCount === 1;
}

/**
 * Record a failed attempt. Below maxAttempts: back off this lane only. At
 * maxAttempts: move the head and every later pending event of the lane to the DLQ
 * and park the lane, so later events for this key cannot overtake the dead one.
 */
export async function completeFailure(pool, lane, { status, error, durationMs }, retryCfg) {
  return withTx(pool, async (client) => {
    const held = await client.query(`SELECT 1 FROM lanes WHERE ${LANE_KEY} FOR UPDATE`, [
      lane.endpoint_id,
      lane.partition_key,
      lane.lease_token,
    ]);
    if (held.rowCount === 0) return { leaseLost: true };

    const {
      rows: [d],
    } = await client.query(
      `UPDATE deliveries SET attempts = attempts + 1, last_attempt_at = now(), last_status = $2,
              last_error = $3, last_duration_ms = $4
        WHERE id = $1 RETURNING attempts`,
      [lane.delivery_id, status ?? null, String(error).slice(0, 500), Math.round(durationMs)],
    );

    if (d.attempts >= retryCfg.maxAttempts) {
      const dead = await client.query(
        `UPDATE deliveries
            SET status = 'dead', dead_at = now(),
                dead_reason = CASE WHEN id = $3 THEN 'max_attempts' ELSE 'blocked_by_earlier_event' END
          WHERE endpoint_id = $1 AND partition_key = $2 AND status = 'pending'`,
        [lane.endpoint_id, lane.partition_key, lane.delivery_id],
      );
      await client.query(
        `UPDATE lanes SET pending = 0, parked = true, lease_owner = NULL, ready_at = now()
          WHERE endpoint_id = $1 AND partition_key = $2`,
        [lane.endpoint_id, lane.partition_key],
      );
      return { deadLettered: dead.rowCount, attempts: d.attempts };
    }

    const delayMs = backoffDelay(d.attempts, retryCfg);
    await client.query(
      `UPDATE lanes SET lease_owner = NULL, ready_at = now() + $4::float8 * interval '1 millisecond'
        WHERE ${LANE_KEY}`,
      [lane.endpoint_id, lane.partition_key, lane.lease_token, delayMs],
    );
    return { retryInMs: delayMs, attempts: d.attempts };
  });
}

/** Give a lane back without counting an attempt (429, shutdown, endpoint blocked). */
export async function releaseLane(pool, lane, delayMs = 0) {
  const { rowCount } = await pool.query(
    `UPDATE lanes SET lease_owner = NULL, ready_at = now() + $4::float8 * interval '1 millisecond'
      WHERE ${LANE_KEY}`,
    [lane.endpoint_id, lane.partition_key, lane.lease_token, Math.max(0, delayMs)],
  );
  return rowCount === 1;
}

/** Defensive: recount a lane whose pending counter drifted (should never happen). */
export async function repairLane(pool, lane) {
  await pool.query(
    `UPDATE lanes SET lease_owner = NULL, ready_at = now(),
            pending = (SELECT count(*) FROM deliveries
                        WHERE endpoint_id = $1 AND partition_key = $2 AND status = 'pending')
      WHERE ${LANE_KEY}`,
    [lane.endpoint_id, lane.partition_key, lane.lease_token],
  );
}
