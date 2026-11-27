import { withTx } from './db/pool.js';

/** Parked lanes (keys whose events are in the DLQ), with the reason the head died. */
export async function listParkedLanes(pool, { tenantId = null, endpointId = null, limit = 100 } = {}) {
  const { rows } = await pool.query(
    `SELECT l.tenant_id, l.endpoint_id, l.partition_key,
            count(d.id)::int AS dead_events, min(d.seq) AS first_seq,
            (array_agg(d.last_error ORDER BY d.seq))[1] AS head_error,
            (array_agg(d.attempts ORDER BY d.seq))[1] AS head_attempts,
            min(d.dead_at) AS parked_at
       FROM lanes l
       JOIN deliveries d ON d.endpoint_id = l.endpoint_id AND d.partition_key = l.partition_key
                        AND d.status = 'dead'
      WHERE l.parked
        AND ($1::text IS NULL OR l.tenant_id = $1)
        AND ($2::text IS NULL OR l.endpoint_id = $2)
      GROUP BY l.tenant_id, l.endpoint_id, l.partition_key
      ORDER BY parked_at
      LIMIT $3`,
    [tenantId, endpointId, limit],
  );
  return rows;
}

/** Dead deliveries, keyset-paginated by (endpoint, key, seq). Used by the harness checker. */
export async function listDeadDeliveries(pool, { tenantId = null, after = null, limit = 1000 } = {}) {
  const { rows } = await pool.query(
    `SELECT id AS delivery_id, event_id, tenant_id, endpoint_id, partition_key, seq, attempts,
            dead_reason, last_error, dead_at
       FROM deliveries
      WHERE status = 'dead'
        AND ($1::text IS NULL OR tenant_id = $1)
        AND ($2::uuid IS NULL OR id > $2)
      ORDER BY id
      LIMIT $3`,
    [tenantId, after, limit],
  );
  return rows;
}

/**
 * Replay parked lanes of an endpoint (one key, or all keys). Dead deliveries go
 * back to pending with their original sequence numbers, so they are re-delivered
 * in the original order, head first.
 *
 * The lane rows are locked first. A concurrent ingest for the same key either
 * committed before the lock (and its dead row is revived below) or waits and then
 * sees an unparked lane and inserts a pending row. No event is left dead in an
 * active lane.
 */
export async function replay(pool, { endpointId, partitionKey = null }) {
  return withTx(pool, async (client) => {
    const { rows: lanes } = await client.query(
      `SELECT partition_key FROM lanes
        WHERE endpoint_id = $1 AND parked AND ($2::text IS NULL OR partition_key = $2)
        ORDER BY partition_key
        FOR UPDATE`,
      [endpointId, partitionKey],
    );
    if (lanes.length === 0) return { lanes: 0, events: 0 };
    const keys = lanes.map((l) => l.partition_key);
    const revived = await client.query(
      `UPDATE deliveries
          SET status = 'pending', attempts = 0, dead_at = NULL, dead_reason = NULL
        WHERE endpoint_id = $1 AND partition_key = ANY($2) AND status = 'dead'
        RETURNING partition_key`,
      [endpointId, keys],
    );
    const counts = new Map();
    for (const r of revived.rows) counts.set(r.partition_key, (counts.get(r.partition_key) ?? 0) + 1);
    for (const key of keys) {
      await client.query(
        `UPDATE lanes SET parked = false, pending = pending + $3, ready_at = now()
          WHERE endpoint_id = $1 AND partition_key = $2`,
        [endpointId, key, counts.get(key) ?? 0],
      );
    }
    return { lanes: keys.length, events: revived.rowCount };
  });
}
