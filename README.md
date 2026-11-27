# Event Delivery Platform (Aptos P4)

[![CI](https://github.com/HritikBudhwar/Tenant-event-delivery/actions/workflows/ci.yml/badge.svg)](https://github.com/HritikBudhwar/Tenant-event-delivery/actions/workflows/ci.yml)
[![Node.js](https://img.shields.io/badge/node-%3E%3D22-339933)](https://nodejs.org/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Multi-tenant webhook delivery. It accepts `(tenant, partition_key, payload)` events and delivers them, HMAC-signed, to every subscribed partner endpoint, with:

- **per-key ordering**, while different keys deliver in parallel;
- **weighted fair scheduling across tenants**: one tenant's backlog can't starve the others;
- **zero-loss rolling deploys and crash recovery**: at-least-once, and duplicates keep the same delivery id;
- retries with backoff and jitter, an **ordered DLQ** with ordered replay, a token bucket per endpoint, **429 Retry-After**, a **circuit breaker**, and **signing-key rotation** with both signatures sent;
- a dashboard and an API that answer **"why is tenant B slow right now?"** in plain English.

The design (hard core, consistency model, failure modes, deliberate cuts) is in **[docs/DESIGN.md](docs/DESIGN.md)**.

---

## Run it

```bash
docker compose up --build
```

This starts Postgres, a one-shot migration, the API (`:8080`), **two workers** (`worker-1`, `worker-2`) and the mock partners (`:9090`).

- Dashboard: **http://localhost:8080/?token=dev-admin-token**
- Health: `GET /healthz`, `GET /readyz` on the API (`:8080`) and on each worker (`:9101`, `:9102`)
- Prometheus metrics: `GET /metrics` on the API and on each worker

`ADMIN_TOKEN` defaults to `dev-admin-token` in compose. Set it in the environment for anything that isn't local.

![Dashboard during a harness run: the flaky partner's circuit is open, and the diagnosis says so in plain English](docs/dashboard.png)

*Captured from a live harness run. The killed worker shows as "silent" with its orphaned leases. Selecting a tenant gives the ranked answer to "why is it slow?", per-endpoint circuit, Retry-After and backoff state, and a DLQ replay button.*

### Drive it with the harness (`harness/`)

The harness is separate from the app and uses only the public HTTP API. It needs Node ≥ 22 on the host, or use the containerised variant shown further down.

```bash
node harness/setup.js                 # 5 tenants, 6 endpoints: healthy / slow 10 s / flaky 40% / rate-limited (429)
node harness/load.js mixed            # every tenant, every partner type, per-key ordered publishing
node harness/chaos.js rolling         # rolling deploy of worker-1 then worker-2 (SIGTERM -> drain -> replace)
node harness/chaos.js kill worker-2   # kill -9, restart after 5 s
node harness/chaos.js outage flaky-umbrella 20   # force 503s for 20 s: watch the circuit open and close
node harness/check.js                 # waits for drain, then: zero lost? zero out-of-order? signatures valid?

node harness/load.js flood --count 100000   # noisy neighbour: acme floods while globex trickles
node harness/load.js weights                # acme (w3) and globex (w1) both backlogged -> ~3:1
```

Run `chaos.js` while `load.js` is still running to exercise a deploy mid-traffic.

**Expect the flaky partner to drain slowly.** It fails 40% of requests, so the spec's breaker (5 failures in 10 s → open 30 s → one probe) re-opens almost every time it closes. Each 30 s cycle delivers only a handful of its events, and `check.js` can wait several minutes for that tenant. Ordering and zero loss still hold the whole time. See "Known limits". Without Node on the host:
`docker compose run --rm harness node setup.js` (likewise for `load.js` and `check.js`; `chaos.js` needs the host's docker CLI).

**How the checker proves correctness:** the mock partner validates every request as it arrives. Per (endpoint, key), `X-Sequence` must go 1, 2, 3 … with no gaps or reordering. Any repeat must carry the same `X-Delivery-Id`, and the HMAC must verify. The checker then confirms that every accepted (event, endpoint) pair was either received or is in the DLQ.

### Without Docker

Requires Postgres 15+ and Node ≥ 22.

```bash
npm ci
DATABASE_URL=postgres://postgres:postgres@localhost:5432/relay node src/main.js migrate
DATABASE_URL=... ADMIN_TOKEN=dev-admin-token node src/main.js api
DATABASE_URL=... WORKER_ID=w1 METRICS_PORT=9101 node src/main.js worker    # x2 with another id/port
# or the whole chaos scenario in one command (drops and recreates the schema of DATABASE_URL):
DATABASE_URL=postgres://postgres:postgres@localhost:5432/relay_e2e node harness/e2e-local.js --flood 100000
```

## Tests

```bash
TEST_DATABASE_URL=postgres://postgres:postgres@localhost:5432/relay_test npm test
```

**47 tests:** 25 unit and 22 integration, all against a real Postgres. Integration tests start the real API over HTTP plus two real workers with separate connection pools. The tests target the risky parts, not the happy path:

| Area | What is proven |
|---|---|
| Ordering | 480 events on 40 keys, 2 workers, partner failing 40% at random → zero order violations; a failing key blocks only itself |
| DLQ | after N attempts the head and all later events of the key are dead-lettered in order; new events for a parked key also park; replay delivers paid → shipped → delivered |
| Fairness | tenant B p95 < 2 s while A has thousands queued; weights 3:1 → measured ratio within 2.4–3.6; DRR unit tests (exact 3:1, no credit banking, newcomer served within a ring cycle) |
| Endpoint protection | no request to an endpoint before Retry-After expires, while the same tenant's other endpoint flows; breaker opens on the 5th failure in the window, sends nothing new while open, exactly one half-open probe, closes; token bucket shared by both workers (≤ rate + burst in any 1 s window) |
| Shutdown / crash | graceful drain finishes and acks in-flight work with 0 duplicates; drain deadline releases leases for immediate handover; `kill -9` → leases expire, the other worker resumes, no loss, order kept; **fencing** rejects a stale worker's ack; a worker stalled past its **lease budget** releases the lane instead of sending late; 20 concurrent claimers never double-claim a lane |
| Ingest | idempotent replay (sequential and 10 concurrent) creates one event; 12 concurrent overlapping batches → no deadlock, gap-free sequences |
| Signing | rotation sends `v1=…, v2=…`, either key verifies; expiring a key removes it; the last key can't be expired |

### Harness results (measured on a laptop, without Docker, via `harness/e2e-local.js`)

| Scenario | Result |
|---|---|
| Mixed load on all 5 partner types + graceful restart of both workers + hard kill of one, mid-traffic | **PASS:** 850/850 expected deliveries accounted for, 0 lost, 0 out of order, 0 bad signatures. Duplicates only on the slow endpoint, after the hard kill, all with the same delivery id |
| Flood: tenant A sends **100,000** events while B trickles 5/s (3 runs) | **PASS:** B p95 accept→delivery **60–84 ms**, p99 74–138 ms, during A's whole backlog; 100k drained in ~45–53 s; 0 lost, 0 out of order |
| Weights 3:1, 40k events each, measured only while both are backlogged (2 runs) | **2.85 : 1** and **2.87 : 1**; 0 lost, 0 out of order |

## API (summary)

| Method & path | Auth | Purpose |
|---|---|---|
| `POST /v1/events` | tenant key | one event (`Idempotency-Key` header) or `{ "events": [...] }` (≤ 500). 202 after commit; a replay returns 200 + `Idempotent-Replay: true` |
| `GET /v1/events/:id` | tenant key | per-endpoint delivery status |
| `POST /v1/tenants` · `PATCH /v1/tenants/:id` | admin | create tenant (returns API key once) / change weight |
| `POST /v1/endpoints` · `PATCH /v1/endpoints/:id` | admin | URL, `event_types` filter, `rate_per_sec`, `burst` (returns signing secret once) |
| `POST /v1/endpoints/:id/keys/rotate` | admin | add v(n+1); old keys stay valid for `overlap_seconds` (both signatures sent) |
| `DELETE /v1/endpoints/:id/keys/:kid` | admin | end a rotation early |
| `GET /v1/dlq` · `POST /v1/dlq/replay` | admin | parked keys / ordered replay (`endpoint_id`, optional `partition_key`) |
| `GET /v1/overview` · `GET /v1/tenants/:id/diagnostics` | admin | dashboard data / ranked diagnosis |

**Partner contract:** `X-Signature: v1=<hex>[, v2=<hex>]` where `hex = HMAC-SHA256(secret, "<X-Timestamp>.<raw body>")`. Other headers are `X-Delivery-Id` (stable across retries; de-duplicate on it), `X-Sequence` (per endpoint and key, increasing) and `X-Attempt`. Any 2xx response is an ack. A 429 with `Retry-After` pauses the endpoint.

```bash
curl -s localhost:8080/v1/tenants/globex/diagnostics -H 'authorization: Bearer dev-admin-token' | jq .diagnosis
# { "status": "critical", "headline": "Circuit breaker OPEN on flaky-umbrella for another 21s after repeated failures (last: HTTP 500). 77 deliveries are waiting; …" }
```

## Configuration (environment)

| Variable | Default | Meaning |
|---|---|---|
| `WORKER_CONCURRENCY` | 64 | delivery slots per worker (the resource DRR divides) |
| `DRR_QUANTUM` | 2 | slots credited per weight unit per round |
| `TENANT_MAX_SHARE` | 0.9 | max share of a worker's slots one tenant may hold (headroom against slow partners) |
| `MAX_INFLIGHT_PER_ENDPOINT` | = concurrency | optional per-endpoint concurrency cap (off by default; see design §5) |
| `DELIVERY_TIMEOUT_MS` / `LEASE_MS` | 15000 / 45000 | lease must be ≥ 2 × timeout (enforced at startup) |
| `DRAIN_TIMEOUT_MS` | 25000 | SIGTERM drain budget (compose `stop_grace_period` is 40 s) |
| `MAX_ATTEMPTS`, `BACKOFF_BASE_MS`, `BACKOFF_MAX_MS` | 8, 500, 60000 | retry policy (exponential, equal jitter) |
| `BREAKER_FAILURES`, `BREAKER_WINDOW_MS`, `BREAKER_OPEN_MS` | 5, 10000, 30000 | circuit breaker |
| `KEY_ROTATION_OVERLAP_SEC` | 86400 | default overlap during key rotation |

## CI/CD (`.github/workflows/ci.yml`)

`test` (unit and integration against a Postgres service) and `image-scan` run first. `image-scan` builds the image, then runs Trivy on the image and on the lockfile and **fails on any fixable CRITICAL CVE**. Next, `e2e` brings up `docker compose`, runs the harness with a **rolling deploy and a `kill -9` mid-traffic**, and fails if the checker finds a lost or out-of-order event. Last, `publish` pushes the image to GHCR. `publish` `needs` all three earlier jobs, so a failing test, a CVE or a broken invariant blocks it.

## Known limits

- One Postgres primary is the single point of failure and the throughput ceiling (about 1.7k deliveries/s on a laptop). Delivered rows and idle lanes are never cleaned up.
- **The delivery guarantee is at-least-once.** After a `kill -9`, a partner can see an orphaned request arrive late, after a later sequence number. The delivery id is the same, so partners must de-duplicate on `X-Delivery-Id` / `X-Sequence`.
- **The circuit breaker counts failures, as the spec asks (5 in 10 s).** A high-volume endpoint that fails 40% of the time therefore keeps re-opening it and drains slowly.
- Fairness is per slot, not per slot-second: a tenant whose partners are slow holds its slots longer.
- Signing secrets are stored in plaintext, and endpoint URLs aren't checked against private IP ranges (SSRF). Endpoint registration is admin-only.
- Tested on Node 22+/26 and Postgres 17. The compose file and CI workflow are written for Linux Docker; they were not run on the author's Windows machine (see "How this was verified").

## What I'd do next with another week

1. **Cost-aware DRR:** charge slot-seconds (EWMA of each endpoint's latency) instead of slots, so slow partners consume their tenant's share rather than shared headroom.
2. **Rate-based circuit breaker:** open on failure rate > X% over at least N requests, plus adaptive concurrency per endpoint (AIMD on latency and errors).
3. **Retention:** partition `deliveries` by day, archive delivered rows, and add a lane janitor.
4. **Push wake-ups:** `LISTEN/NOTIFY` from ingest so idle workers react in milliseconds instead of polling every 100 ms.
5. **Real rollout target:** a Kubernetes Deployment with `preStop` and `terminationGracePeriodSeconds`, plus OpenTelemetry traces from accept to delivery.
6. **Secrets:** KMS envelope encryption for signing keys, an SSRF allow-list, and per-tenant API key rotation.

## Project layout

```
src/
  main.js               role switch (api | worker | migrate) + SIGTERM handling
  ingest.js             atomic fan-out, per-key sequence assignment, deadlock-free lock order
  admin.js, dlq.js      tenants/endpoints/key rotation; ordered DLQ replay
  worker/worker.js      scheduling loop, delivery, settle, drain, crash hook
  worker/scheduler.js   weighted Deficit Round Robin (pure)
  worker/endpointGate.js token bucket + Retry-After + circuit breaker (pure)
  worker/lanes.js       claim with SKIP LOCKED + fencing; ack / fail / DLQ / release SQL
  diagnostics/          snapshot SQL + explain() rules ("why is tenant B slow?")
  public/index.html     dashboard (no build step)
harness/                mock partners, setup, load generator, checker, chaos, local e2e
test/unit, test/integration
docs/DESIGN.md
```

## How this was verified

Everything in "Tests" and "Harness results" was run against Postgres 17 and Node 26 on Windows 11, using `npm test` and `harness/e2e-local.js`. The local e2e uses separate OS processes. A hard kill uses TerminateProcess, the Windows equivalent of `kill -9`. A graceful stop goes over IPC into the same code path as SIGTERM, because Windows can't send SIGTERM to a child process. Docker wasn't available on the development machine: `docker compose` and the CI workflow are verified by the GitHub Actions run, not locally.
