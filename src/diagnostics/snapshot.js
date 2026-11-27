/**
 * Read-only queries that collect cross-replica state from Postgres. Prometheus
 * metrics are per process; this is the single shared view behind the dashboard
 * and the "why is tenant X slow?" endpoint.
 */

const LATENCY_WINDOW_SEC = 300;
const SHARE_WINDOW_SEC = 60;

const num = (v) => (v == null ? null : Number(v));

export async function overview(pool) {
  const [tenants, lanes, latency, recent, dead, oldest, workers, endpoints] = await Promise.all([
    pool.query('SELECT id, name, weight FROM tenants ORDER BY id'),
    pool.query(
      `SELECT tenant_id,
              coalesce(sum(pending), 0)::int AS backlog,
              count(*) FILTER (WHERE parked)::int AS parked_keys,
              count(*) FILTER (WHERE pending > 0 AND NOT parked AND lease_owner IS NOT NULL
                                 AND ready_at > now())::int AS in_flight,
              count(*) FILTER (WHERE pending > 0 AND NOT parked AND lease_owner IS NULL
                                 AND ready_at > now())::int AS backing_off
         FROM lanes WHERE pending > 0 OR parked GROUP BY tenant_id`,
    ),
    pool.query(
      `SELECT tenant_id, count(*)::int AS delivered,
              percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP
                (ORDER BY extract(epoch FROM delivered_at - accepted_at) * 1000) AS p
         FROM deliveries WHERE delivered_at > now() - $1::int * interval '1 second'
        GROUP BY tenant_id`,
      [LATENCY_WINDOW_SEC],
    ),
    pool.query(
      `SELECT tenant_id, count(*)::int AS delivered FROM deliveries
        WHERE delivered_at > now() - $1::int * interval '1 second' GROUP BY tenant_id`,
      [SHARE_WINDOW_SEC],
    ),
    pool.query(`SELECT tenant_id, count(*)::int AS dead FROM deliveries WHERE status = 'dead' GROUP BY tenant_id`),
    pool.query(
      `SELECT tenant_id, extract(epoch FROM now() - min(accepted_at)) * 1000 AS oldest_ms
         FROM deliveries WHERE status = 'pending' GROUP BY tenant_id`,
    ),
    pool.query(
      `SELECT id, state, in_flight, started_at, last_seen,
              extract(epoch FROM now() - last_seen) * 1000 AS age_ms
         FROM workers WHERE last_seen > now() - interval '15 minutes' ORDER BY id`,
    ),
    pool.query(`SELECT tenant_id, circuit_state, paused_until > now() AS paused FROM endpoints`),
  ]);

  const by = (res) => new Map(res.rows.map((r) => [r.tenant_id, r]));
  const L = by(lanes);
  const P = by(latency);
  const R = by(recent);
  const D = by(dead);
  const O = by(oldest);
  const totalRecent = recent.rows.reduce((s, r) => s + r.delivered, 0);

  return {
    generated_at: new Date().toISOString(),
    latency_window_sec: LATENCY_WINDOW_SEC,
    tenants: tenants.rows.map((t) => {
      const eps = endpoints.rows.filter((e) => e.tenant_id === t.id);
      return {
        id: t.id,
        name: t.name,
        weight: t.weight,
        backlog: L.get(t.id)?.backlog ?? 0,
        in_flight: L.get(t.id)?.in_flight ?? 0,
        backing_off_keys: L.get(t.id)?.backing_off ?? 0,
        parked_keys: L.get(t.id)?.parked_keys ?? 0,
        dead_events: D.get(t.id)?.dead ?? 0,
        oldest_pending_ms: num(O.get(t.id)?.oldest_ms),
        delivered_last_60s: R.get(t.id)?.delivered ?? 0,
        share_last_60s: totalRecent ? (R.get(t.id)?.delivered ?? 0) / totalRecent : 0,
        delivered_5m: P.get(t.id)?.delivered ?? 0,
        latency_ms: P.get(t.id) ? { p50: P.get(t.id).p[0], p95: P.get(t.id).p[1], p99: P.get(t.id).p[2] } : null,
        endpoints: {
          total: eps.length,
          circuit_open: eps.filter((e) => e.circuit_state === 'open').length,
          paused: eps.filter((e) => e.paused).length,
        },
      };
    }),
    workers: workers.rows.map((w) => ({ ...w, age_ms: num(w.age_ms), alive: num(w.age_ms) < 10_000 })),
  };
}

export async function tenantSnapshot(pool, tenantId) {
  const { rows: tenantRows } = await pool.query('SELECT id, name, weight FROM tenants WHERE id = $1', [tenantId]);
  if (!tenantRows[0]) return null;

  const [ov, endpoints, laneStats, attempt] = await Promise.all([
    overview(pool),
    pool.query(
      `SELECT id, url, enabled, rate_per_sec, burst, circuit_state, circuit_open_until, paused_until,
              recent_failures, last_status, last_error, clock_timestamp() AS now
         FROM endpoints WHERE tenant_id = $1 ORDER BY id`,
      [tenantId],
    ),
    pool.query(
      `SELECT endpoint_id,
              coalesce(sum(pending), 0)::int AS backlog,
              count(*) FILTER (WHERE parked)::int AS parked_keys,
              count(*) FILTER (WHERE pending > 0 AND NOT parked AND lease_owner IS NOT NULL
                                 AND ready_at > now())::int AS in_flight,
              count(*) FILTER (WHERE pending > 0 AND NOT parked AND lease_owner IS NULL
                                 AND ready_at > now())::int AS backing_off
         FROM lanes WHERE tenant_id = $1 AND (pending > 0 OR parked) GROUP BY endpoint_id`,
      [tenantId],
    ),
    pool.query(
      `SELECT endpoint_id, count(*)::int AS delivered,
              percentile_cont(0.95) WITHIN GROUP (ORDER BY last_duration_ms) AS p95_response_ms
         FROM deliveries
        WHERE tenant_id = $1 AND delivered_at > now() - interval '5 minutes'
        GROUP BY endpoint_id`,
      [tenantId],
    ),
  ]);

  const L = new Map(laneStats.rows.map((r) => [r.endpoint_id, r]));
  const A = new Map(attempt.rows.map((r) => [r.endpoint_id, r]));
  const tenant = ov.tenants.find((t) => t.id === tenantId);
  const activeWeight = ov.tenants.filter((t) => t.backlog > 0 || t.id === tenantId).reduce((s, t) => s + t.weight, 0);

  return {
    now: endpoints.rows[0]?.now?.getTime() ?? Date.now(),
    tenant,
    fair_share: activeWeight ? tenant.weight / activeWeight : 1,
    other_backlog: ov.tenants.filter((t) => t.id !== tenantId).reduce((s, t) => s + t.backlog, 0),
    workers_alive: ov.workers.filter((w) => w.alive).length,
    endpoints: endpoints.rows.map((e) => ({
      id: e.id,
      url: e.url,
      enabled: e.enabled,
      rate_per_sec: e.rate_per_sec,
      circuit_state: e.circuit_state,
      circuit_open_until: e.circuit_open_until?.getTime() ?? null,
      paused_until: e.paused_until?.getTime() ?? null,
      recent_failures: e.recent_failures.length,
      last_status: e.last_status,
      last_error: e.last_error,
      backlog: L.get(e.id)?.backlog ?? 0,
      in_flight: L.get(e.id)?.in_flight ?? 0,
      backing_off_keys: L.get(e.id)?.backing_off ?? 0,
      parked_keys: L.get(e.id)?.parked_keys ?? 0,
      delivered_5m: A.get(e.id)?.delivered ?? 0,
      p95_response_ms: num(A.get(e.id)?.p95_response_ms),
    })),
  };
}
