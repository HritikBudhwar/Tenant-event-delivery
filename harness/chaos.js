// Chaos actions against the docker compose deployment.
//
//   node harness/chaos.js rolling [--build]   rolling deploy of worker-1 then worker-2
//   node harness/chaos.js kill worker-1       kill -9 (SIGKILL), restart after 5 s
//   node harness/chaos.js outage flaky-umbrella 20   force the mock to 503 for 20 s
//
// Rolling deploy = for each worker: `docker compose up -d --force-recreate` sends the
// old container SIGTERM (it drains), waits up to stop_grace_period, starts the new one,
// and we wait for it to report healthy before touching the next worker.
import { execFileSync } from 'node:child_process';
import { MOCK_URL, args, http, sleep } from './lib.js';

const opts = args();
const [action, target, extra] = opts._ ?? [];
const WORKERS = ['worker-1', 'worker-2'];

const compose = (...a) => execFileSync('docker', ['compose', ...a], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] }).trim();

async function waitHealthy(service, timeoutMs = 120_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const id = compose('ps', '-q', service);
    const status = id ? execFileSync('docker', ['inspect', '-f', '{{.State.Health.Status}}', id], { encoding: 'utf8' }).trim() : 'missing';
    if (status === 'healthy') return;
    if (Date.now() > deadline) throw new Error(`${service} not healthy (${status})`);
    await sleep(1000);
  }
}

const stamp = () => new Date().toISOString().slice(11, 19);

if (action === 'rolling') {
  if (opts.build) {
    console.log(`${stamp()} building new image`);
    compose('build', 'worker-1', 'worker-2');
  }
  for (const w of WORKERS) {
    console.log(`${stamp()} replacing ${w} (SIGTERM -> drain -> new container)`);
    const t = Date.now();
    compose('up', '-d', '--no-deps', '--force-recreate', w);
    await waitHealthy(w);
    console.log(`${stamp()} ${w} replaced and healthy in ${((Date.now() - t) / 1000).toFixed(1)} s`);
  }
  console.log(`${stamp()} rolling deploy complete`);
} else if (action === 'kill') {
  const service = target ?? 'worker-1';
  console.log(`${stamp()} kill -9 ${service}`);
  compose('kill', '-s', 'SIGKILL', service);
  await sleep(Number(extra ?? 5) * 1000);
  console.log(`${stamp()} restarting ${service}`);
  compose('up', '-d', '--no-deps', service);
  await waitHealthy(service);
  console.log(`${stamp()} ${service} back`);
} else if (action === 'outage') {
  const name = target ?? 'flaky-umbrella';
  const seconds = Number(extra ?? 20);
  await http('POST', `${MOCK_URL}/_control`, { body: { name, mode: 'down' }, token: null });
  console.log(`${stamp()} ${name} is down (503) for ${seconds}s; watch its circuit open on the dashboard`);
  await sleep(seconds * 1000);
  await http('POST', `${MOCK_URL}/_control`, { body: { name, mode: 'normal' }, token: null });
  console.log(`${stamp()} ${name} recovered; the half-open probe should close the circuit`);
} else {
  console.log('usage: node harness/chaos.js rolling [--build] | kill <service> [delaySec] | outage <endpoint> [seconds]');
  process.exit(1);
}
