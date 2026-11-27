import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import express from 'express';
import { log } from '../log.js';
import { registry, metrics } from '../metrics.js';
import { ingestEvents } from '../ingest.js';
import * as admin from '../admin.js';
import * as dlq from '../dlq.js';
import { overview, tenantSnapshot } from '../diagnostics/snapshot.js';
import { explain } from '../diagnostics/explain.js';
import * as validate from './validate.js';

const PUBLIC_DIR = new URL('../public/', import.meta.url);

function bearer(req) {
  const h = req.get('authorization') ?? '';
  return h.startsWith('Bearer ') ? h.slice(7).trim() : null;
}

function safeEqual(a, b) {
  const x = Buffer.from(String(a));
  const y = Buffer.from(String(b));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
}

export function createApp({ pool, config }) {
  const app = express();
  app.disable('x-powered-by');
  app.use(express.json({ limit: '1mb' }));

  // --- auth -------------------------------------------------------------------
  const requireAdmin = (req, res, next) => {
    const token = bearer(req);
    if (!config.adminToken || !token || !safeEqual(token, config.adminToken)) {
      return res.status(401).json({ error: { code: 'unauthorized', message: 'admin token required' } });
    }
    next();
  };

  const tenantCache = new Map(); // api key -> { tenant, expires }
  const requireTenant = async (req, res, next) => {
    const key = bearer(req);
    if (!key) return res.status(401).json({ error: { code: 'unauthorized', message: 'tenant API key required' } });
    let entry = tenantCache.get(key);
    if (!entry || entry.expires < Date.now()) {
      entry = { tenant: await admin.findTenantByApiKey(pool, key), expires: Date.now() + 30_000 };
      tenantCache.set(key, entry);
    }
    if (!entry.tenant) return res.status(401).json({ error: { code: 'unauthorized', message: 'unknown API key' } });
    req.tenant = entry.tenant;
    next();
  };

  // --- health & metrics ---------------------------------------------------------
  app.get('/healthz', (req, res) => res.json({ ok: true }));
  app.get('/readyz', async (req, res) => {
    try {
      await pool.query('SELECT 1');
      res.json({ ok: true });
    } catch (err) {
      res.status(503).json({ ok: false, error: err.message });
    }
  });
  app.get('/metrics', async (req, res) => {
    res.type(registry.contentType).send(await registry.metrics());
  });

  // --- ingest (tenant-authenticated) ----------------------------------------------
  app.post('/v1/events', requireTenant, async (req, res) => {
    const { batch, events } = validate.eventBatch(req.body, req.get('idempotency-key'));
    const results = await ingestEvents(pool, req.tenant.id, events);
    const fresh = results.filter((r) => !r.duplicate).length;
    metrics.eventsAccepted.inc({ tenant: req.tenant.id }, fresh);
    if (batch) return res.status(202).json({ results });
    const [r] = results;
    if (r.duplicate) res.set('Idempotent-Replay', 'true');
    res.status(r.duplicate ? 200 : 202).json(r);
  });

  app.get('/v1/events/:id', requireTenant, async (req, res) => {
    const { rows } = await pool.query(
      `SELECT e.id, e.partition_key, e.event_type, e.accepted_at,
              coalesce(json_agg(json_build_object('delivery_id', d.id, 'endpoint_id', d.endpoint_id,
                'sequence', d.seq, 'status', d.status, 'attempts', d.attempts, 'last_status', d.last_status,
                'last_error', d.last_error, 'delivered_at', d.delivered_at) ORDER BY d.endpoint_id)
                FILTER (WHERE d.id IS NOT NULL), '[]') AS deliveries
         FROM events e LEFT JOIN deliveries d ON d.event_id = e.id
        WHERE e.id = $1 AND e.tenant_id = $2
        GROUP BY e.id`,
      [Number(req.params.id) || 0, req.tenant.id],
    );
    if (!rows[0]) return res.status(404).json({ error: { code: 'not_found', message: 'event not found' } });
    res.json(rows[0]);
  });

  // --- administration --------------------------------------------------------------
  app.post('/v1/tenants', requireAdmin, async (req, res) => {
    res.status(201).json(await admin.createTenant(pool, validate.tenant(req.body)));
  });
  app.get('/v1/tenants', requireAdmin, async (req, res) => res.json(await admin.listTenants(pool)));
  app.patch('/v1/tenants/:id', requireAdmin, async (req, res) => {
    res.json(await admin.updateTenant(pool, req.params.id, { weight: validate.weight(req.body?.weight) }));
  });

  app.post('/v1/endpoints', requireAdmin, async (req, res) => {
    res.status(201).json(await admin.createEndpoint(pool, validate.endpoint(req.body)));
  });
  app.get('/v1/endpoints', requireAdmin, async (req, res) => {
    res.json(await admin.listEndpoints(pool, req.query.tenant_id));
  });
  app.get('/v1/endpoints/:id', requireAdmin, async (req, res) => res.json(await admin.getEndpoint(pool, req.params.id)));
  app.patch('/v1/endpoints/:id', requireAdmin, async (req, res) => {
    const patch = validate.endpoint(req.body, { partial: true });
    delete patch.id;
    delete patch.tenant_id;
    res.json(await admin.updateEndpoint(pool, req.params.id, patch));
  });
  app.post('/v1/endpoints/:id/keys/rotate', requireAdmin, async (req, res) => {
    const overlap = req.body?.overlap_seconds ?? config.keyRotationOverlapSec;
    if (!(Number.isFinite(overlap) && overlap >= 0)) throw new validate.ValidationError('overlap_seconds must be >= 0');
    res.status(201).json(await admin.rotateKey(pool, req.params.id, overlap));
  });
  app.delete('/v1/endpoints/:id/keys/:kid', requireAdmin, async (req, res) => {
    res.json(await admin.expireKey(pool, req.params.id, req.params.kid));
  });

  // --- dead-letter queue ---------------------------------------------------------------
  app.get('/v1/dlq', requireAdmin, async (req, res) => {
    res.json(
      await dlq.listParkedLanes(pool, {
        tenantId: req.query.tenant_id ?? null,
        endpointId: req.query.endpoint_id ?? null,
        limit: Math.min(Number(req.query.limit) || 100, 1000),
      }),
    );
  });
  app.get('/v1/dlq/deliveries', requireAdmin, async (req, res) => {
    res.json(
      await dlq.listDeadDeliveries(pool, {
        tenantId: req.query.tenant_id ?? null,
        after: req.query.after ?? null,
        limit: Math.min(Number(req.query.limit) || 1000, 5000),
      }),
    );
  });
  app.post('/v1/dlq/replay', requireAdmin, async (req, res) => {
    const { endpoint_id, partition_key = null } = req.body ?? {};
    if (typeof endpoint_id !== 'string') throw new validate.ValidationError('endpoint_id is required');
    res.json(await dlq.replay(pool, { endpointId: endpoint_id, partitionKey: partition_key }));
  });

  // --- observability --------------------------------------------------------------------
  app.get('/v1/overview', requireAdmin, async (req, res) => res.json(await overview(pool)));
  app.get('/v1/tenants/:id/diagnostics', requireAdmin, async (req, res) => {
    const snap = await tenantSnapshot(pool, req.params.id);
    if (!snap) return res.status(404).json({ error: { code: 'not_found', message: 'tenant not found' } });
    res.json({ tenant: snap.tenant, fair_share: snap.fair_share, endpoints: snap.endpoints, diagnosis: explain(snap) });
  });

  // Dashboard (static, no build step). Data comes from the admin API above.
  app.use(express.static(fileURLToPath(PUBLIC_DIR), { index: 'index.html' }));

  // --- errors ------------------------------------------------------------------------------
  app.use((req, res) => res.status(404).json({ error: { code: 'not_found', message: 'no such route' } }));
  // eslint-disable-next-line no-unused-vars
  app.use((err, req, res, next) => {
    if (err.type === 'entity.parse.failed') return res.status(400).json({ error: { code: 'bad_json', message: 'invalid JSON body' } });
    if (err.type === 'entity.too.large') return res.status(413).json({ error: { code: 'too_large', message: 'body exceeds 1mb' } });
    if (err instanceof validate.ValidationError) return res.status(400).json({ error: { code: 'invalid', message: err.message } });
    if (err instanceof admin.NotFoundError) return res.status(404).json({ error: { code: 'not_found', message: err.message } });
    if (err instanceof admin.ConflictError) return res.status(409).json({ error: { code: 'conflict', message: err.message } });
    if (err.code === '22P02') return res.status(400).json({ error: { code: 'invalid', message: 'malformed identifier' } });
    log.error('request failed', { path: req.path, err: err.message });
    res.status(500).json({ error: { code: 'internal', message: 'internal error' } });
  });

  return app;
}
