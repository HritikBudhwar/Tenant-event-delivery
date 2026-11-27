// Creates the harness topology through the admin API and registers every signing
// secret with the mock partner so it can verify signatures.
//
//   tenant    weight  endpoints (behaviour from the mock-partner name prefix)
//   acme      3       healthy-acme                       <- the noisy flooder
//   globex    1       healthy-globex                     <- the quiet tenant "B"
//   initech   1       slow-initech (10 s responses)
//   umbrella  1       flaky-umbrella (40% HTTP 500)
//   hooli     1       ratelimited-hooli (429 + Retry-After), healthy-hooli
//
// Usage: node harness/setup.js [--fresh]
import { API_URL, MOCK_URL, MOCK_INTERNAL_URL, http, loadState, saveState, retrying } from './lib.js';
import { args } from './lib.js';
import { rm } from 'node:fs/promises';
import { ACCEPTED_FILE } from './lib.js';

const TOPOLOGY = [
  { tenant: 'acme', weight: 3, endpoints: ['healthy-acme'] },
  { tenant: 'globex', weight: 1, endpoints: ['healthy-globex'] },
  { tenant: 'initech', weight: 1, endpoints: ['slow-initech'] },
  { tenant: 'umbrella', weight: 1, endpoints: ['flaky-umbrella'] },
  // Our limit (20/s) is set above what the partner really accepts (5/s), so 429s happen.
  { tenant: 'hooli', weight: 1, endpoints: ['ratelimited-hooli', 'healthy-hooli'], rate: { 'ratelimited-hooli': 20 } },
];

const opts = args();
const existing = await loadState().catch(() => null);
if (existing && !opts.fresh) {
  console.log('harness/out/state.json exists; reusing it (pass --fresh after `docker compose down -v` to recreate).');
  await registerSecrets(existing);
  process.exit(0);
}

await retrying(async () => {
  const r = await http('GET', `${API_URL}/readyz`, { token: null });
  if (r.status !== 200) throw new Error(`api not ready: ${r.status}`);
}, { attempts: 30, delayMs: 1000 });

const state = { api: API_URL, created_at: new Date().toISOString(), tenants: {}, endpoints: [] };
for (const t of TOPOLOGY) {
  const created = await http('POST', `${API_URL}/v1/tenants`, { body: { id: t.tenant, name: t.tenant, weight: t.weight } });
  if (created.status !== 201) {
    throw new Error(`creating tenant ${t.tenant}: ${created.status} ${JSON.stringify(created.body)}\n` +
      'If the database already has harness data, run `docker compose down -v` (or reset the DB) and try again.');
  }
  state.tenants[t.tenant] = { api_key: created.body.api_key, weight: t.weight };
  for (const name of t.endpoints) {
    const ep = await http('POST', `${API_URL}/v1/endpoints`, {
      body: {
        id: name,
        tenant_id: t.tenant,
        url: `${MOCK_INTERNAL_URL}/hooks/${name}`,
        rate_per_sec: t.rate?.[name] ?? null,
        burst: 10,
      },
    });
    if (ep.status !== 201) throw new Error(`creating endpoint ${name}: ${JSON.stringify(ep.body)}`);
    state.endpoints.push({ id: name, tenant: t.tenant, secrets: [ep.body.signing_key.secret] });
  }
  console.log(`tenant ${t.tenant} (weight ${t.weight}): ${t.endpoints.join(', ')}`);
}
await saveState(state);
await rm(ACCEPTED_FILE, { force: true });
await registerSecrets(state);
console.log('setup complete -> harness/out/state.json');

async function registerSecrets(s) {
  const secrets = Object.fromEntries(s.endpoints.map((e) => [e.id, e.secrets]));
  const r = await http('POST', `${MOCK_URL}/_secrets`, { body: secrets, token: null });
  if (r.status !== 200) throw new Error(`registering secrets with mock: ${r.status}`);
}
