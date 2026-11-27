import os from 'node:os';

function num(env, name, fallback) {
  const raw = env[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isFinite(n)) throw new Error(`Config ${name} must be a number, got "${raw}"`);
  return n;
}

/**
 * All tunables come from environment variables so the same image runs as api,
 * worker, or migrate. Tests pass a plain object instead of process.env.
 */
export function loadConfig(env = process.env) {
  const deliveryTimeoutMs = num(env, 'DELIVERY_TIMEOUT_MS', 15_000);
  const concurrency = num(env, 'WORKER_CONCURRENCY', 64);
  const config = {
    role: env.ROLE ?? 'api',
    databaseUrl: env.DATABASE_URL ?? 'postgres://postgres:postgres@localhost:5432/relay',
    dbPoolSize: num(env, 'DB_POOL_SIZE', 20),
    port: num(env, 'PORT', 8080),
    metricsPort: num(env, 'METRICS_PORT', 9100),
    adminToken: env.ADMIN_TOKEN ?? '',
    workerId: env.WORKER_ID || `${os.hostname()}-${process.pid}`,
    worker: {
      concurrency,
      // Optional per-endpoint concurrency cap, off by default (= concurrency). Partner
      // rate protection is the token bucket's job. A low cap here would bind before
      // the shared slot pool does and quietly override the DRR tenant weights.
      maxInFlightPerEndpoint: num(env, 'MAX_INFLIGHT_PER_ENDPOINT', concurrency),
      // A tenant may hold at most this share of a worker's slots. DRR divides slots as
      // they free up, but can't take back a slot held by a slow (10 s) request. This
      // cap keeps headroom so newly active tenants never wait for a slot. It must stay
      // above any weighted share (e.g. 0.75 for 3:1), or it would override the weights.
      tenantMaxShare: num(env, 'TENANT_MAX_SHARE', 0.9),
      drrQuantum: num(env, 'DRR_QUANTUM', 2),
      pollIntervalMs: num(env, 'POLL_INTERVAL_MS', 100),
      leaseMs: num(env, 'LEASE_MS', 45_000),
      deliveryTimeoutMs,
      drainTimeoutMs: num(env, 'DRAIN_TIMEOUT_MS', 25_000),
      endpointCacheMs: num(env, 'ENDPOINT_CACHE_MS', 2_000),
      heartbeatMs: num(env, 'HEARTBEAT_MS', 2_000),
    },
    retry: {
      maxAttempts: num(env, 'MAX_ATTEMPTS', 8),
      baseMs: num(env, 'BACKOFF_BASE_MS', 500),
      maxMs: num(env, 'BACKOFF_MAX_MS', 60_000),
    },
    breaker: {
      failureThreshold: num(env, 'BREAKER_FAILURES', 5),
      windowMs: num(env, 'BREAKER_WINDOW_MS', 10_000),
      openMs: num(env, 'BREAKER_OPEN_MS', 30_000),
      // If the half-open probe's worker dies, another probe is allowed after this.
      probeTimeoutMs: deliveryTimeoutMs + 5_000,
    },
    retryAfter: {
      defaultMs: num(env, 'RETRY_AFTER_DEFAULT_MS', 5_000),
      maxMs: num(env, 'RETRY_AFTER_MAX_MS', 3_600_000),
    },
    keyRotationOverlapSec: num(env, 'KEY_ROTATION_OVERLAP_SEC', 86_400),
  };

  // Ordering safety: a delivery must finish (or be aborted) well before its lane
  // lease can expire, otherwise a second worker could start the next event while
  // the first request is still on the wire.
  if (config.worker.leaseMs < 2 * deliveryTimeoutMs) {
    throw new Error('LEASE_MS must be at least 2 x DELIVERY_TIMEOUT_MS');
  }
  if (config.worker.tenantMaxShare <= 0 || config.worker.tenantMaxShare > 1) {
    throw new Error('TENANT_MAX_SHARE must be in (0, 1]');
  }
  return config;
}
