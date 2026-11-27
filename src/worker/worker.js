import { setTimeout as sleep } from 'node:timers/promises';
import { log } from '../log.js';
import { metrics } from '../metrics.js';
import { parseRetryAfter } from '../backoff.js';
import { signatureHeader } from '../signing.js';
import { DeficitRoundRobin } from './scheduler.js';
import { blockedUntil } from './endpointGate.js';
import { rowToState, acquirePermits, releasePermits, recordEndpointResult } from './endpointStore.js';
import { readyEndpoints, claimLanes, completeSuccess, completeFailure, releaseLane, repairLane } from './lanes.js';
import { attemptDelivery } from './http.js';

/**
 * A delivery worker. Any number can run against the same database.
 *
 * Loop: find endpoints with ready lanes -> group by tenant -> DRR decides how many
 * slots each tenant gets -> per tenant, take permits from each endpoint's shared
 * limiter and lease that many lanes -> deliver each lane's head event concurrently.
 *
 * Lifecycle: running -> draining (stop) -> stopped. crash() simulates kill -9.
 */
export class Worker {
  constructor({ pool, config, id = config.workerId, fetchImpl = fetch }) {
    this.pool = pool;
    this.cfg = config;
    this.id = id;
    this.fetch = fetchImpl;
    this.drr = new DeficitRoundRobin(config.worker.drrQuantum);
    this.inFlight = new Map(); // deliveryId -> promise
    this.perTenant = new Map();
    this.perEndpoint = new Map();
    this.endpointCursor = new Map();
    this.endpointCache = new Map();
    this.abort = new AbortController(); // aborts in-flight HTTP (drain timeout / crash)
    this.wake = new AbortController(); // interrupts idle sleeps
    this.state = 'idle';
    this.crashed = false;
    this.lastTickAt = 0;
    this.stats = { delivered: 0, failed: 0, released: 0 };
    this.maxPerTenant = Math.max(1, Math.floor(config.worker.concurrency * config.worker.tenantMaxShare));
  }

  start() {
    this.state = 'running';
    this.loopDone = this.loop();
    this.heartbeat().catch(() => {});
    this.heartbeatTimer = setInterval(() => this.heartbeat().catch(() => {}), this.cfg.worker.heartbeatMs);
    log.info('worker started', { worker: this.id });
    return this;
  }

  async loop() {
    while (this.state === 'running') {
      this.lastTickAt = Date.now();
      try {
        const claimed = await this.tick();
        if (claimed === 0) await this.idle(this.cfg.worker.pollIntervalMs);
      } catch (err) {
        if (this.state !== 'running') break;
        log.error('worker tick failed', { worker: this.id, err: err.message });
        await this.idle(1000);
      }
    }
  }

  /** One scheduling round. Returns the number of lanes claimed. */
  async tick() {
    const free = this.cfg.worker.concurrency - this.inFlight.size;
    if (free <= 0) {
      await this.idle(this.cfg.worker.pollIntervalMs); // woken early when a slot frees
      return -1;
    }
    const rows = await readyEndpoints(this.pool);
    const tenants = new Map(); // tenantId -> { weight, endpoints: [id] }
    for (const row of rows) {
      const now = row.now.getTime();
      if (blockedUntil(rowToState(row), now)) continue; // paused, open circuit, or no tokens
      if (this.count(this.perEndpoint, row.id) >= this.cfg.worker.maxInFlightPerEndpoint) continue;
      if (this.count(this.perTenant, row.tenant_id) >= this.maxPerTenant) continue;
      if (!tenants.has(row.tenant_id)) tenants.set(row.tenant_id, { weight: row.weight, endpoints: [] });
      tenants.get(row.tenant_id).endpoints.push(row.id);
    }

    const grants = this.drr.plan(
      [...tenants].map(([id, t]) => ({ id, weight: t.weight })),
      free,
    );
    let claimed = 0;
    for (const [tenantId, granted] of grants) {
      if (this.state !== 'running') break;
      const used = await this.claimForTenant(tenantId, tenants.get(tenantId).endpoints, granted);
      this.drr.settle(tenantId, granted, used);
      claimed += used;
    }
    return claimed;
  }

  /** Spread a tenant's slots across its endpoints, rotating the starting endpoint. */
  async claimForTenant(tenantId, endpointIds, slots) {
    const start = (this.endpointCursor.get(tenantId) ?? 0) % endpointIds.length;
    this.endpointCursor.set(tenantId, start + 1);
    let remaining = slots;
    let used = 0;
    for (let k = 0; k < endpointIds.length && remaining > 0; k++) {
      const endpointId = endpointIds[(start + k) % endpointIds.length];
      const want = Math.min(
        Math.ceil(remaining / (endpointIds.length - k)),
        this.cfg.worker.maxInFlightPerEndpoint - this.count(this.perEndpoint, endpointId),
        this.maxPerTenant - this.count(this.perTenant, tenantId),
      );
      if (want <= 0) continue;

      const permit = await acquirePermits(this.pool, endpointId, want, this.cfg.breaker);
      if (!permit.granted) continue;
      if (permit.probe) this.noteTransition(endpointId, permit.before, permit.after);

      const claimStartedAt = performance.now(); // conservative: the lease starts inside this query
      const lanes = await claimLanes(this.pool, {
        endpointId,
        limit: permit.granted,
        workerId: this.id,
        leaseMs: this.cfg.worker.leaseMs,
      });
      for (const lane of lanes) lane.claimedAt = claimStartedAt;
      if (lanes.length < permit.granted) {
        await releasePermits(this.pool, endpointId, permit.granted - lanes.length, permit.probe && lanes.length === 0);
      }
      for (const lane of lanes) this.dispatch(lane, permit.probe);
      used += lanes.length;
      remaining -= lanes.length;
    }
    return used;
  }

  dispatch(lane, probe) {
    if (!lane.delivery_id) {
      log.warn('lane had no pending delivery; repairing counter', { lane: lane.partition_key });
      repairLane(this.pool, lane).catch(() => {});
      return;
    }
    this.track(lane, +1);
    const task = this.deliver(lane, probe)
      .catch((err) => {
        log.error('delivery handling failed', { delivery: lane.delivery_id, err: err.message });
        if (!this.crashed) return releaseLane(this.pool, lane, 1000).catch(() => {});
      })
      .finally(() => {
        this.track(lane, -1);
        this.inFlight.delete(lane.delivery_id);
        this.wake.abort(); // a slot is free: end the current idle wait
      });
    this.inFlight.set(lane.delivery_id, task);
  }

  async deliver(lane, probe) {
    const claimedAt = lane.claimedAt ?? performance.now();
    const endpoint = await this.endpointInfo(lane.endpoint_id);
    if (!endpoint || !endpoint.enabled || endpoint.keys.length === 0) {
      await releaseLane(this.pool, lane, 5000);
      return;
    }
    // Lease budget: only start the request if it can finish (timeout included)
    // well before the lease expires. Otherwise another worker could take the lane
    // over while this request is still on the wire.
    const remainingLease = this.cfg.worker.leaseMs - (performance.now() - claimedAt);
    if (remainingLease < this.cfg.worker.deliveryTimeoutMs + 1000) {
      log.warn('lease budget too small to send; releasing lane', { delivery: lane.delivery_id });
      await releaseLane(this.pool, lane, 0);
      if (probe) await releasePermits(this.pool, lane.endpoint_id, 0, true);
      return;
    }
    const body = JSON.stringify({
      delivery_id: lane.delivery_id,
      event_id: lane.event_id,
      tenant_id: lane.tenant_id,
      event_type: lane.event_type,
      partition_key: lane.partition_key,
      sequence: lane.seq,
      accepted_at: lane.accepted_at.toISOString(),
      payload: lane.payload,
    });
    const timestamp = Math.floor(Date.now() / 1000);
    const result = await attemptDelivery(this.fetch, endpoint.url, {
      body,
      timeoutMs: this.cfg.worker.deliveryTimeoutMs,
      signal: this.abort.signal,
      headers: {
        'content-type': 'application/json',
        'user-agent': 'event-delivery-platform/1.0',
        'x-delivery-id': lane.delivery_id,
        'x-event-id': String(lane.event_id),
        'x-partition-key': encodeURIComponent(lane.partition_key),
        'x-sequence': String(lane.seq),
        'x-attempt': String(lane.attempts + 1),
        'x-timestamp': String(timestamp),
        'x-signature': signatureHeader(endpoint.keys, timestamp, body),
      },
    });
    if (this.crashed) return; // simulated kill -9: the process would be gone, write nothing
    await this.settle(lane, probe, result);
  }

  async settle(lane, probe, r) {
    const tenant = lane.tenant_id;
    const endpointId = lane.endpoint_id;
    if (r.kind !== 'aborted') metrics.attemptSeconds.observe({ tenant }, r.durationMs / 1000);

    if (r.kind === 'success') {
      const acked = await completeSuccess(this.pool, lane, r);
      if (probe) await this.recordEndpoint(endpointId, r, probe);
      metrics.deliveries.inc({ tenant, outcome: acked ? 'delivered' : 'lease_lost' });
      if (acked) {
        this.stats.delivered++;
        metrics.acceptToDelivery.observe({ tenant }, (Date.now() - lane.accepted_at.getTime()) / 1000);
      }
      return;
    }

    if (r.kind === 'rate_limited') {
      const retryAfterMs = parseRetryAfter(r.retryAfter, Date.now(), this.cfg.retryAfter);
      await this.recordEndpoint(endpointId, { kind: 'rate_limited', retryAfterMs, status: 429, error: 'HTTP 429' }, probe);
      await releaseLane(this.pool, lane, retryAfterMs);
      metrics.deliveries.inc({ tenant, outcome: 'rate_limited' });
      return;
    }

    if (r.kind === 'failure') {
      await this.recordEndpoint(endpointId, r, probe);
      const out = await completeFailure(this.pool, lane, r, this.cfg.retry);
      this.stats.failed++;
      if (out.deadLettered) {
        metrics.deliveries.inc({ tenant, outcome: 'dead_lettered' });
        log.warn('lane moved to DLQ', {
          endpoint: endpointId,
          partition_key: lane.partition_key,
          events: out.deadLettered,
          last_error: r.error,
        });
      } else {
        metrics.deliveries.inc({ tenant, outcome: out.leaseLost ? 'lease_lost' : 'failed' });
      }
      return;
    }

    // aborted: we stopped before learning the outcome. Hand the lane back at the
    // same position; the next worker resends with the same delivery id.
    await releaseLane(this.pool, lane, 0);
    this.stats.released++;
    if (probe) await releasePermits(this.pool, endpointId, 0, true);
    metrics.deliveries.inc({ tenant, outcome: 'released' });
  }

  async recordEndpoint(endpointId, result, probe) {
    const r = await recordEndpointResult(
      this.pool,
      endpointId,
      { kind: result.kind, retryAfterMs: result.retryAfterMs },
      probe,
      this.cfg.breaker,
      { status: result.status ?? null, error: result.kind === 'success' ? null : result.error },
    );
    this.noteTransition(endpointId, r.before, r.after);
  }

  noteTransition(endpointId, before, after) {
    if (before === after) return;
    metrics.circuitTransitions.inc({ endpoint: endpointId, to: after });
    log.info('circuit transition', { endpoint: endpointId, from: before, to: after });
  }

  /** Endpoint URL + currently valid signing keys, cached briefly. */
  async endpointInfo(endpointId) {
    const cached = this.endpointCache.get(endpointId);
    if (cached && cached.expires > Date.now()) return cached.value;
    const { rows } = await this.pool.query(
      `SELECT e.url, e.enabled,
              coalesce(json_agg(json_build_object('version', k.version, 'secret', k.secret)
                         ORDER BY k.version) FILTER (WHERE k.version IS NOT NULL), '[]') AS keys
         FROM endpoints e
         LEFT JOIN signing_keys k
           ON k.endpoint_id = e.id AND (k.expires_at IS NULL OR k.expires_at > now())
        WHERE e.id = $1
        GROUP BY e.id`,
      [endpointId],
    );
    const value = rows[0] ?? null;
    this.endpointCache.set(endpointId, { value, expires: Date.now() + this.cfg.worker.endpointCacheMs });
    return value;
  }

  /**
   * Graceful shutdown (SIGTERM): stop claiming, let in-flight deliveries finish and
   * ack, then exit. Anything still running at the drain deadline is aborted and its
   * lane released unacknowledged, so another worker resumes at the same event.
   */
  async stop() {
    if (this.state !== 'running') return;
    this.state = 'draining';
    log.info('worker draining', { worker: this.id, in_flight: this.inFlight.size });
    this.wake.abort();
    await this.heartbeat().catch(() => {});
    await this.loopDone;
    const deadline = setTimeout(() => this.abort.abort(), this.cfg.worker.drainTimeoutMs);
    await Promise.allSettled([...this.inFlight.values()]);
    clearTimeout(deadline);
    clearInterval(this.heartbeatTimer);
    await this.pool.query('DELETE FROM workers WHERE id = $1', [this.id]).catch(() => {});
    this.state = 'stopped';
    log.info('worker stopped', { worker: this.id });
  }

  /** Test hook simulating kill -9: drop everything, write nothing, keep leases. */
  crash() {
    this.crashed = true;
    this.state = 'stopped';
    clearInterval(this.heartbeatTimer);
    this.wake.abort();
    this.abort.abort();
  }

  async heartbeat() {
    if (this.crashed) return;
    await this.pool.query(
      `INSERT INTO workers (id, state, in_flight) VALUES ($1, $2, $3)
       ON CONFLICT (id) DO UPDATE SET state = $2, in_flight = $3, last_seen = now()`,
      [this.id, this.state, this.inFlight.size],
    );
  }

  async idle(ms) {
    if (this.wake.signal.aborted) this.wake = new AbortController();
    if (this.state !== 'running') return;
    await sleep(ms, undefined, { signal: this.wake.signal }).catch(() => {});
  }

  count(map, key) {
    return map.get(key) ?? 0;
  }

  track(lane, delta) {
    this.perTenant.set(lane.tenant_id, this.count(this.perTenant, lane.tenant_id) + delta);
    this.perEndpoint.set(lane.endpoint_id, this.count(this.perEndpoint, lane.endpoint_id) + delta);
    metrics.inFlight.inc({ tenant: lane.tenant_id }, delta);
  }
}
