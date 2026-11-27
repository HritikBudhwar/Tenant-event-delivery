import http from 'node:http';
import { loadConfig } from './config.js';
import { createPool } from './db/pool.js';
import { migrate } from './db/migrate.js';
import { log } from './log.js';
import { registry } from './metrics.js';
import { createApp } from './api/app.js';
import { Worker } from './worker/worker.js';

// One image, three roles: `api`, `worker`, or `migrate` (first CLI arg or ROLE env).
const config = loadConfig();
const role = process.argv[2] ?? config.role;
const pool = createPool(config.databaseUrl, config.dbPoolSize);

function onTerminate(handler) {
  let called = false;
  const run = async (signal) => {
    if (called) return;
    called = true;
    log.info('shutdown requested', { signal, role });
    try {
      await handler();
      process.exit(0);
    } catch (err) {
      log.error('shutdown failed', { err: err.message });
      process.exit(1);
    }
  };
  process.on('SIGTERM', () => run('SIGTERM'));
  process.on('SIGINT', () => run('SIGINT'));
  // Windows can't deliver SIGTERM to a child process; the local harness sends this
  // IPC message instead, which runs exactly the same shutdown path.
  process.on('message', (msg) => msg === 'shutdown' && run('ipc-shutdown'));
}

async function runApi() {
  if (!config.adminToken) throw new Error('ADMIN_TOKEN must be set for the api role');
  const server = createApp({ pool, config }).listen(config.port, () => log.info('api listening', { port: config.port }));
  onTerminate(async () => {
    // Stop accepting connections; in-flight requests finish (each ingest commits
    // before its 202 is sent, so nothing acknowledged is lost).
    await new Promise((resolve) => server.close(resolve));
    await pool.end();
  });
}

async function runWorker() {
  const worker = new Worker({ pool, config }).start();
  const health = http.createServer(async (req, res) => {
    if (req.url === '/healthz') {
      const alive = Date.now() - worker.lastTickAt < 30_000 || worker.state !== 'running';
      res.writeHead(alive ? 200 : 503).end(JSON.stringify({ alive, state: worker.state }));
    } else if (req.url === '/readyz') {
      res.writeHead(worker.state === 'running' ? 200 : 503).end(JSON.stringify({ state: worker.state }));
    } else if (req.url === '/metrics') {
      res.writeHead(200, { 'content-type': registry.contentType }).end(await registry.metrics());
    } else {
      res.writeHead(404).end();
    }
  });
  health.listen(config.metricsPort, () => log.info('worker health/metrics listening', { port: config.metricsPort }));
  onTerminate(async () => {
    await worker.stop();
    health.close();
    await pool.end();
  });
}

async function main() {
  if (role === 'migrate') {
    await migrate(pool);
    log.info('migration complete');
    await pool.end();
    return;
  }
  if (role === 'api') return runApi();
  if (role === 'worker') return runWorker();
  throw new Error(`unknown role "${role}" (expected api, worker, or migrate)`);
}

main().catch((err) => {
  log.error('fatal', { err: err.message });
  process.exit(1);
});
