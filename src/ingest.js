import crypto from 'node:crypto';
import { withTx } from './db/pool.js';

/**
 * Accept a batch of events for one tenant and fan each out to the tenant's
 * subscribed endpoints, all in one transaction: an event is either fully
 * accepted (event row + one delivery per endpoint) or not at all. The 202 is sent
 * only after COMMIT, so a crash can't lose an event that was acknowledged.
 *
 * Ordering: the lane upsert takes a row lock on (endpoint, key) until commit, so
 * concurrent ingests of the same key get strictly increasing sequence numbers in
 * commit order. Accept order is the order a partner sees.
 *
 * Deadlocks: lanes are locked in a fixed global order (partition_key, endpoint_id).
 * Events are processed sorted by key, and by original position within a key, so
 * a key's events keep their relative order.
 */
export async function ingestEvents(pool, tenantId, events) {
  return withTx(pool, async (client) => {
    const { rows: endpoints } = await client.query(
      'SELECT id, event_types FROM endpoints WHERE tenant_id = $1 AND enabled ORDER BY id',
      [tenantId],
    );
    const order = events
      .map((event, index) => ({ event, index }))
      .sort((a, b) => compare(a.event.partition_key, b.event.partition_key) || a.index - b.index);

    const results = new Array(events.length);
    for (const { event, index } of order) {
      const idempotencyKey = event.idempotency_key ?? crypto.randomUUID();
      const inserted = await client.query(
        `INSERT INTO events (tenant_id, idempotency_key, partition_key, event_type, payload)
         VALUES ($1, $2, $3, $4, $5::jsonb)
         ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
         RETURNING id, accepted_at`,
        [tenantId, idempotencyKey, event.partition_key, event.event_type, JSON.stringify(event.payload)],
      );

      if (inserted.rowCount === 0) {
        // Replay of an already-accepted event: return the original result.
        const { rows } = await client.query(
          'SELECT id, accepted_at FROM events WHERE tenant_id = $1 AND idempotency_key = $2',
          [tenantId, idempotencyKey],
        );
        results[index] = { event_id: rows[0].id, accepted_at: rows[0].accepted_at, duplicate: true };
        continue;
      }

      const { id: eventId, accepted_at: acceptedAt } = inserted.rows[0];
      const targets = endpoints.filter((e) => !e.event_types || e.event_types.includes(event.event_type));
      for (const endpoint of targets) {
        const {
          rows: [lane],
        } = await client.query(
          `INSERT INTO lanes AS l (endpoint_id, partition_key, tenant_id, next_seq, pending)
           VALUES ($1, $2, $3, 1, 1)
           ON CONFLICT (endpoint_id, partition_key) DO UPDATE
             SET next_seq = l.next_seq + 1,
                 pending = l.pending + CASE WHEN l.parked THEN 0 ELSE 1 END
           RETURNING next_seq, parked`,
          [endpoint.id, event.partition_key, tenantId],
        );
        // A parked lane has an earlier event in the DLQ. Later events join it there,
        // so they can't overtake it; DLQ replay re-delivers them all in order.
        const status = lane.parked ? 'dead' : 'pending';
        await client.query(
          `INSERT INTO deliveries
             (event_id, endpoint_id, partition_key, tenant_id, seq, status, accepted_at, dead_at, dead_reason)
           VALUES ($1, $2, $3, $4, $5, $6::text, $7,
                   CASE WHEN $6::text = 'dead' THEN now() END,
                   CASE WHEN $6::text = 'dead' THEN 'key_parked_in_dlq' END)`,
          [eventId, endpoint.id, event.partition_key, tenantId, lane.next_seq, status, acceptedAt],
        );
      }
      results[index] = { event_id: eventId, accepted_at: acceptedAt, duplicate: false, deliveries: targets.length };
    }
    return results;
  });
}

function compare(a, b) {
  return a < b ? -1 : a > b ? 1 : 0;
}
