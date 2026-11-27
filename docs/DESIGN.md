# Design: multi-tenant event delivery platform (P4)

## 1. The hard core

Four forces pull against each other:

1. **Per-key order vs. parallelism.** Each (endpoint, key) must see events in order, yet thousands of keys must deliver in parallel. One stuck key must not block the others.
2. **Fairness on a shared broker.** One tenant's million-event backlog must not delay another tenant. A FIFO queue can't do this.
3. **Zero loss across deploys and crashes.** A worker can get SIGTERM or `kill -9` mid-request. Nothing may be lost, and nothing may be delivered out of order when another worker takes over.
4. **Answering "why is tenant B slow?"** from data, not guesswork.

**Central decision: the unit of ordering and ownership is a lane, one (endpoint, partition_key) pair.** A worker *leases* a whole lane and delivers only its head event. Everything else builds on this.

## 2. Assumptions

- **Order means accept order per key.** The API's 202 is returned after commit. Two events for the same key sent concurrently by a client have no defined order.
- **The guarantee is at-least-once.** A duplicate can only happen when a worker dies (or is cut off at the drain deadline) after the partner received a request but before the ack was written. Every retry carries the same `X-Delivery-Id`, plus `X-Sequence`, so partners can de-duplicate.
- **429 is flow control, not failure.** It pauses the endpoint for the `Retry-After` period and consumes no retry attempt.
- **Postgres is the single source of truth.** One primary; HA Postgres is out of scope.

## 3. Components

```
 tenants ──POST /v1/events──►  API (Express, stateless)  ── 1 transaction: event + fan-out ──►  ┌────────────────────┐
 operators ─admin/DLQ/diag──►  + dashboard (static)      ◄── overview / diagnostics queries ──  │     PostgreSQL     │
                                                                                                │ events  deliveries │
                                                                                                │ lanes   endpoints  │
   ┌────────────── worker-1 ───────────────┐            ┌────────────── worker-2 ──────────┐   │ signing_keys       │
   │ DRR scheduler (tenants, weights)      │  claim/ack │ (identical, independent)         │◄─►│ workers (heartbeat)│
   │ endpoint gate (token bucket, 429,     │◄──────────►│                                  │   └────────────────────┘
   │   circuit breaker; state in Postgres) │            └──────────────────────────────────┘
   │ delivery: fetch + HMAC v1/v2 headers  │──signed POST──► partner endpoints (mocked in harness/)
   └───────────────────────────────────────┘
```

All replicas are stateless. The API and the workers coordinate only through row locks, `SKIP LOCKED` and fencing tokens in Postgres. There is no leader and no extra broker: Postgres *is* the shared broker, and the scheduling policy lives in the workers.

## 4. Data model (key columns)

| Table | Purpose |
|---|---|
| `events(id, tenant_id, idempotency_key UNIQUE per tenant, partition_key, event_type, payload)` | Immutable log of accepted events; ingest is idempotent. |
| `lanes(endpoint_id, partition_key, next_seq, pending, parked, ready_at, lease_owner, lease_token)` | One row per (endpoint, key). `ready_at` is both the backoff gate and the lease expiry. |
| `deliveries(id = delivery id, event_id, endpoint_id, partition_key, seq, status pending/delivered/dead, attempts, last_*)` | One per (event, endpoint). `seq` is gap-free per lane. |
| `endpoints(…, rate_per_sec, burst, tokens, paused_until, circuit_state, circuit_open_until, probe_deadline, recent_failures[])` | Partner config plus **shared** protection state. |
| `signing_keys(endpoint_id, version, secret, expires_at)` | Every unexpired key signs. Rotation means overlapping keys. |

## 5. Consistency model and how each guarantee is enforced

- **Ingest is atomic.** One transaction inserts the event, upserts each target lane (`next_seq + 1`), and inserts the deliveries. The lane upsert holds a row lock until commit, so concurrent ingests of a key get increasing sequence numbers in commit order. Lanes are locked in a fixed order, by (key, endpoint), which prevents deadlocks between batches.
- **Per-key order: one lease per lane.** The claim runs `UPDATE … FROM (SELECT … FOR UPDATE SKIP LOCKED)`. It sets `ready_at = now() + lease` and takes a fresh `lease_token`, then returns only the lane's lowest pending `seq`. The next event can be claimed only after the head is acked, so `seq N+1` is never sent before `seq N` succeeded.
- **Fencing: acks require the current lease token.** Ack, failure and release statements all filter on `lease_token`. A worker that stalled past its lease (GC pause, partition) gets 0 rows and cannot corrupt the lane. A test covers this. `LEASE_MS ≥ 2 × DELIVERY_TIMEOUT_MS` is enforced at startup. Before sending, a worker also checks that the remaining lease still covers a full timeout; if not, it releases the lane instead of sending. A live worker's request therefore always ends before its lease can expire.
- **Head-of-line blocking is per key.** A failure pushes only that lane's `ready_at` forward (exponential backoff, equal jitter). Other keys keep flowing.
- **DLQ keeps order.** After N attempts, the head and **every later pending event of that lane** become `dead`, and the lane is `parked`. Events that arrive for a parked key go straight to the DLQ, so a "shipped" can never overtake a dead "paid". Replay locks the lane and revives the dead rows with their original `seq`, so the original order is preserved.
- **Fairness is weighted Deficit Round Robin over delivery slots.** Each worker has `WORKER_CONCURRENCY` slots. Per round, each tenant with ready work earns `quantum × weight` credit, and each slot costs 1. Idle tenants forfeit credit, so a newcomer is served within one ring cycle. Within a tenant, slots rotate across its endpoints. A tenant may hold at most 90% of a worker's slots. DRR can't take back a slot held by a 10 s request, so this headroom is what keeps newcomers from waiting on a slow tenant.
- **Endpoint protection is shared across replicas.** The token bucket, Retry-After pause and circuit breaker (5 failures in 10 s → open 30 s → exactly one half-open probe) are pure functions in `endpointGate.js`. Their state lives in the endpoint row, read and written under `FOR NO KEY UPDATE` using the database clock. Two workers therefore enforce one limit, not two. The lock strength matters: plain `FOR UPDATE` conflicts with the `FOR KEY SHARE` lock that every ingest's foreign-key check takes on the same row. During a 100k flood the scheduler queued behind the flooding tenant's ingest transactions, which stalled *every* tenant for about 2.5 s. The harness found this; per-phase timing traced it.

## 6. Failure modes

| Failure | What happens | Why nothing is lost or reordered |
|---|---|---|
| Worker gets SIGTERM (rolling deploy) | Stops claiming, finishes in-flight requests (bounded by the 15 s timeout), acks them, deletes its heartbeat, exits. Anything still running at `DRAIN_TIMEOUT_MS` is aborted and its lane released at the same `seq`. | Ack only after 2xx. The other worker picks the lane up immediately at the correct offset. |
| Worker `kill -9` | Its leases simply expire (`ready_at` passes). | The other worker re-claims the lane and resends the head with the same delivery id. A duplicate is possible; loss is not. |
| Worker stalls past its lease, then wakes | Its ack/fail/release statements match 0 rows. | Fencing token. |
| Partner 5xx / timeout | Lane backs off; after 8 attempts the lane is parked in the DLQ. | Only that key is affected. |
| Partner 429 | Endpoint paused until Retry-After; lanes released without using an attempt. | Other endpoints, including the same tenant's, are unaffected. |
| Partner down | Circuit opens; requests stop. One probe after 30 s; if the probe's worker dies, `probe_deadline` allows a new probe. | Attempts aren't burned while the circuit is open. |
| API crash mid-request | The transaction rolls back and the client gets no 202. | The client retries with the same `Idempotency-Key`; the original result is returned. |
| Concurrent ingest batches | Fixed lock order; deadlocks are retried. | Tested: 12 concurrent batches on overlapping keys produce gap-free sequences. |
| Postgres down | API returns 5xx and `readyz` fails; workers back off and retry. | Nothing is acked without a commit. |

## 7. Deliberately left out (and the risk that remains)

- **Postgres HA and partitioning.** Postgres is one primary and a single point of failure. Throughput was about 1.7k deliveries/s on a laptop. The next step would be partitioning `deliveries` by time and archiving delivered rows.
- **Lane cleanup.** Lanes for finished keys stay as rows. A janitor could delete idle lanes, but it would have to keep `X-Sequence` meaningful for partners.
- **Late duplicates from orphaned requests.** If a killed worker's request is still being processed by the partner after the lease expires, the partner can receive `seq N` again after `seq N+1`. It still has the same delivery id, so partners should drop any `X-Sequence` at or below the last one they processed.
- **Cost-aware DRR.** Fairness is per slot, not per slot-second. A count-based breaker also trips almost constantly on a high-volume endpoint failing 40% of the time. A rate-based threshold would be better.
- **Secrets at rest.** Signing secrets are stored in plaintext (production would use KMS envelope encryption). Endpoint URLs aren't checked for private IP ranges, which is an SSRF risk. Endpoint registration is admin-only to limit that risk.
- **Deploy target.** CI publishes the scanned image. The rolling rollout itself is shown with `docker compose` (`harness/chaos.js rolling`), not a real cluster.
