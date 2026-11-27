import crypto from 'node:crypto';
import { withTx } from './db/pool.js';
import { generateSecret } from './signing.js';

export class ConflictError extends Error {}
export class NotFoundError extends Error {}

export const hashApiKey = (key) => crypto.createHash('sha256').update(key).digest('hex');

/** Creates a tenant. The API key is returned once; only its hash is stored. */
export async function createTenant(pool, { id, name, weight = 1 }) {
  const apiKey = `tk_${crypto.randomBytes(24).toString('base64url')}`;
  try {
    const { rows } = await pool.query(
      `INSERT INTO tenants (id, name, weight, api_key_hash) VALUES ($1, $2, $3, $4)
       RETURNING id, name, weight, created_at`,
      [id, name ?? id, weight, hashApiKey(apiKey)],
    );
    return { ...rows[0], api_key: apiKey };
  } catch (err) {
    if (err.code === '23505') throw new ConflictError(`tenant ${id} already exists`);
    throw err;
  }
}

export async function updateTenant(pool, id, { weight }) {
  const { rows } = await pool.query(
    'UPDATE tenants SET weight = $2 WHERE id = $1 RETURNING id, name, weight, created_at',
    [id, weight],
  );
  if (!rows[0]) throw new NotFoundError(`tenant ${id} not found`);
  return rows[0];
}

export async function listTenants(pool) {
  const { rows } = await pool.query('SELECT id, name, weight, created_at FROM tenants ORDER BY id');
  return rows;
}

export async function findTenantByApiKey(pool, apiKey) {
  const { rows } = await pool.query('SELECT id, weight FROM tenants WHERE api_key_hash = $1', [hashApiKey(apiKey)]);
  return rows[0] ?? null;
}

/** Creates an endpoint plus its first signing key (v1). The secret is returned once. */
export async function createEndpoint(pool, { id, tenant_id, url, event_types = null, rate_per_sec = null, burst = 10 }) {
  return withTx(pool, async (client) => {
    const tenant = await client.query('SELECT 1 FROM tenants WHERE id = $1', [tenant_id]);
    if (!tenant.rowCount) throw new NotFoundError(`tenant ${tenant_id} not found`);
    try {
      const { rows } = await client.query(
        `INSERT INTO endpoints (id, tenant_id, url, event_types, rate_per_sec, burst, tokens)
         VALUES ($1, $2, $3, $4, $5, $6::int, $6::float8)
         RETURNING id, tenant_id, url, event_types, rate_per_sec, burst, enabled, created_at`,
        [id, tenant_id, url, event_types, rate_per_sec, burst],
      );
      const secret = generateSecret();
      await client.query('INSERT INTO signing_keys (endpoint_id, version, secret) VALUES ($1, 1, $2)', [id, secret]);
      return { ...rows[0], signing_key: { kid: 'v1', secret } };
    } catch (err) {
      if (err.code === '23505') throw new ConflictError(`endpoint ${id} already exists`);
      throw err;
    }
  });
}

export async function updateEndpoint(pool, id, patch) {
  const fields = ['url', 'event_types', 'enabled', 'rate_per_sec', 'burst'].filter((f) => f in patch);
  if (fields.length === 0) return getEndpoint(pool, id);
  const sets = fields.map((f, i) => `${f} = $${i + 2}`).join(', ');
  const { rows } = await pool.query(
    `UPDATE endpoints SET ${sets} WHERE id = $1
     RETURNING id, tenant_id, url, event_types, rate_per_sec, burst, enabled, created_at`,
    [id, ...fields.map((f) => patch[f])],
  );
  if (!rows[0]) throw new NotFoundError(`endpoint ${id} not found`);
  return rows[0];
}

export async function getEndpoint(pool, id) {
  const { rows } = await pool.query(
    `SELECT e.id, e.tenant_id, e.url, e.event_types, e.rate_per_sec, e.burst, e.enabled, e.created_at,
            e.circuit_state, e.circuit_open_until, e.paused_until, e.last_status, e.last_error,
            coalesce(json_agg(json_build_object('kid', 'v' || k.version, 'created_at', k.created_at,
                     'expires_at', k.expires_at) ORDER BY k.version)
                     FILTER (WHERE k.version IS NOT NULL), '[]') AS keys
       FROM endpoints e
       LEFT JOIN signing_keys k ON k.endpoint_id = e.id AND (k.expires_at IS NULL OR k.expires_at > now())
      WHERE e.id = $1
      GROUP BY e.id`,
    [id],
  );
  if (!rows[0]) throw new NotFoundError(`endpoint ${id} not found`);
  return rows[0];
}

export async function listEndpoints(pool, tenantId) {
  const { rows } = await pool.query(
    `SELECT id, tenant_id, url, event_types, rate_per_sec, burst, enabled, circuit_state
       FROM endpoints WHERE ($1::text IS NULL OR tenant_id = $1) ORDER BY id`,
    [tenantId ?? null],
  );
  return rows;
}

/**
 * Zero-downtime rotation: add key v(n+1) and let every currently valid key expire
 * after `overlapSec`. Until then deliveries carry both signatures, so partners can
 * switch to the new secret whenever they like during the overlap.
 */
export async function rotateKey(pool, endpointId, overlapSec) {
  return withTx(pool, async (client) => {
    const ep = await client.query('SELECT 1 FROM endpoints WHERE id = $1 FOR NO KEY UPDATE', [endpointId]);
    if (!ep.rowCount) throw new NotFoundError(`endpoint ${endpointId} not found`);
    const { rows } = await client.query(
      'SELECT coalesce(max(version), 0) AS v FROM signing_keys WHERE endpoint_id = $1',
      [endpointId],
    );
    const version = rows[0].v + 1;
    const { rows: retiring } = await client.query(
      `UPDATE signing_keys
          SET expires_at = LEAST(coalesce(expires_at, 'infinity'), now() + $2::float8 * interval '1 second')
        WHERE endpoint_id = $1 AND (expires_at IS NULL OR expires_at > now())
        RETURNING 'v' || version AS kid, expires_at`,
      [endpointId, overlapSec],
    );
    const secret = generateSecret();
    await client.query('INSERT INTO signing_keys (endpoint_id, version, secret) VALUES ($1, $2, $3)', [
      endpointId,
      version,
      secret,
    ]);
    return { kid: `v${version}`, secret, retiring };
  });
}

/** End a rotation early by expiring an old key now. The last valid key can't be expired. */
export async function expireKey(pool, endpointId, kid) {
  const version = Number(String(kid).replace(/^v/, ''));
  return withTx(pool, async (client) => {
    await client.query('SELECT 1 FROM endpoints WHERE id = $1 FOR NO KEY UPDATE', [endpointId]);
    const { rows } = await client.query(
      `SELECT version FROM signing_keys
        WHERE endpoint_id = $1 AND (expires_at IS NULL OR expires_at > now())`,
      [endpointId],
    );
    if (!rows.some((r) => r.version === version)) throw new NotFoundError(`no valid key ${kid}`);
    if (rows.length === 1) throw new ConflictError('cannot expire the only valid signing key');
    await client.query('UPDATE signing_keys SET expires_at = now() WHERE endpoint_id = $1 AND version = $2', [
      endpointId,
      version,
    ]);
    return { kid: `v${version}`, expired: true };
  });
}
