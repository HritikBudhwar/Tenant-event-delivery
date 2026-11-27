// Shared helpers for harness scripts. The harness talks to the platform only via its
// public HTTP API, the same way a real tenant or operator would.
import { mkdir, readFile, writeFile, appendFile } from 'node:fs/promises';

export const API_URL = process.env.API_URL ?? 'http://localhost:8080';
export const MOCK_URL = process.env.MOCK_URL ?? 'http://localhost:9090';
// The URL workers use to reach the mock: the compose service name by default.
export const MOCK_INTERNAL_URL = process.env.MOCK_INTERNAL_URL ?? 'http://mock-partner:9090';
export const ADMIN_TOKEN = process.env.ADMIN_TOKEN ?? 'dev-admin-token';

export const OUT_DIR = new URL('./out/', import.meta.url);
export const STATE_FILE = new URL('./out/state.json', import.meta.url);
export const ACCEPTED_FILE = new URL('./out/accepted.jsonl', import.meta.url);

export function args() {
  const out = {};
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i++) {
    if (!argv[i].startsWith('--')) {
      out._ = [...(out._ ?? []), argv[i]];
      continue;
    }
    const key = argv[i].slice(2);
    const next = argv[i + 1];
    if (next === undefined || next.startsWith('--')) out[key] = true;
    else {
      out[key] = next;
      i++;
    }
  }
  return out;
}

export async function http(method, url, { body, token = ADMIN_TOKEN, headers = {} } = {}) {
  const res = await fetch(url, {
    method,
    headers: { 'content-type': 'application/json', ...(token ? { authorization: `Bearer ${token}` } : {}), ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = text;
  }
  return { status: res.status, body: data };
}

export async function retrying(fn, { attempts = 5, delayMs = 500 } = {}) {
  for (let i = 1; ; i++) {
    try {
      return await fn();
    } catch (err) {
      if (i >= attempts) throw err;
      await new Promise((r) => setTimeout(r, delayMs * i));
    }
  }
}

export async function loadState() {
  return JSON.parse(await readFile(STATE_FILE, 'utf8'));
}

export async function saveState(state) {
  await mkdir(OUT_DIR, { recursive: true });
  await writeFile(STATE_FILE, JSON.stringify(state, null, 2));
}

export async function appendAccepted(lines) {
  await mkdir(OUT_DIR, { recursive: true });
  await appendFile(ACCEPTED_FILE, lines.map((l) => JSON.stringify(l)).join('\n') + '\n');
}

export async function readAccepted() {
  try {
    const text = await readFile(ACCEPTED_FILE, 'utf8');
    return text.split('\n').filter(Boolean).map((l) => JSON.parse(l));
  } catch {
    return [];
  }
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function pct(sorted, p) {
  return sorted.length ? sorted[Math.min(sorted.length - 1, Math.ceil(sorted.length * p) - 1)] : null;
}
