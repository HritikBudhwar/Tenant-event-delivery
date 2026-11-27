export class ValidationError extends Error {}

const ID = /^[a-z0-9][a-z0-9_-]{0,62}$/;
const EVENT_TYPE = /^[A-Za-z0-9_.:-]{1,128}$/;
export const MAX_BATCH = 500;

const fail = (msg) => {
  throw new ValidationError(msg);
};
const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);

export function event(raw, where = 'event') {
  if (!isObject(raw)) fail(`${where} must be an object`);
  const { partition_key, event_type, payload, idempotency_key } = raw;
  if (typeof partition_key !== 'string' || partition_key.length < 1 || partition_key.length > 256) {
    fail(`${where}.partition_key must be a string of 1-256 characters`);
  }
  if (typeof event_type !== 'string' || !EVENT_TYPE.test(event_type)) {
    fail(`${where}.event_type must match ${EVENT_TYPE}`);
  }
  if (!isObject(payload)) fail(`${where}.payload must be a JSON object`);
  if (idempotency_key !== undefined && (typeof idempotency_key !== 'string' || !idempotency_key || idempotency_key.length > 200)) {
    fail(`${where}.idempotency_key must be a string of 1-200 characters`);
  }
  return { partition_key, event_type, payload, idempotency_key };
}

export function eventBatch(body, headerKey) {
  if (isObject(body) && Array.isArray(body.events)) {
    if (body.events.length === 0 || body.events.length > MAX_BATCH) fail(`events must contain 1-${MAX_BATCH} items`);
    return { batch: true, events: body.events.map((e, i) => event(e, `events[${i}]`)) };
  }
  const single = event(body);
  if (headerKey) single.idempotency_key = headerKey;
  return { batch: false, events: [single] };
}

export function tenant(body) {
  if (!isObject(body)) fail('body must be an object');
  if (typeof body.id !== 'string' || !ID.test(body.id)) fail(`id must match ${ID}`);
  if (body.name !== undefined && typeof body.name !== 'string') fail('name must be a string');
  return { id: body.id, name: body.name, weight: weight(body.weight ?? 1) };
}

export function weight(w) {
  if (!Number.isInteger(w) || w < 1 || w > 100) fail('weight must be an integer 1-100');
  return w;
}

export function endpoint(body, { partial = false } = {}) {
  if (!isObject(body)) fail('body must be an object');
  const out = {};
  if (!partial || 'id' in body) {
    if (typeof body.id !== 'string' || !ID.test(body.id)) fail(`id must match ${ID}`);
    out.id = body.id;
  }
  if (!partial || 'tenant_id' in body) {
    if (typeof body.tenant_id !== 'string' || !ID.test(body.tenant_id)) fail('tenant_id is required');
    out.tenant_id = body.tenant_id;
  }
  if (!partial || 'url' in body) {
    let url;
    try {
      url = new URL(body.url);
    } catch {
      fail('url must be an absolute http(s) URL');
    }
    if (!['http:', 'https:'].includes(url.protocol)) fail('url must use http or https');
    out.url = url.toString();
  }
  if ('event_types' in body) {
    const t = body.event_types;
    if (t !== null && (!Array.isArray(t) || t.length === 0 || !t.every((x) => typeof x === 'string' && EVENT_TYPE.test(x)))) {
      fail('event_types must be null or a non-empty array of event type strings');
    }
    out.event_types = t;
  }
  if ('rate_per_sec' in body) {
    const r = body.rate_per_sec;
    if (r !== null && !(typeof r === 'number' && r > 0 && r <= 10_000)) fail('rate_per_sec must be null or 0 < n <= 10000');
    out.rate_per_sec = r;
  }
  if ('burst' in body) {
    if (!Number.isInteger(body.burst) || body.burst < 1 || body.burst > 10_000) fail('burst must be an integer 1-10000');
    out.burst = body.burst;
  }
  if ('enabled' in body) {
    if (typeof body.enabled !== 'boolean') fail('enabled must be boolean');
    out.enabled = body.enabled;
  }
  return out;
}
