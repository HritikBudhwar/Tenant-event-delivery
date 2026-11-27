/**
 * Turns a tenant snapshot into a ranked, plain-English answer to
 * "why is this tenant slow right now?". Pure function, unit-tested.
 *
 * Each finding: { severity: 'critical'|'warning'|'info', code, message, affected }
 * "affected" (deliveries held up) is used to rank findings.
 */

const SLOW_RESPONSE_MS = 2_000;

const secs = (ms) => `${Math.max(0, Math.round(ms / 1000))}s`;
const keys = (n) => `${n} ${n === 1 ? 'key' : 'keys'}`;
const pct = (x) => `${Math.round(x * 100)}%`;

export function explain(snap) {
  const findings = [];
  const { tenant, now } = snap;

  if (snap.workers_alive === 0) {
    findings.push({
      severity: 'critical',
      code: 'no_workers',
      message: 'No delivery workers are alive. Nothing is being delivered for any tenant.',
      affected: tenant.backlog,
    });
  }

  for (const e of snap.endpoints) {
    const held = e.backlog + e.in_flight;
    if (e.circuit_state === 'open' && e.circuit_open_until > now) {
      findings.push({
        severity: 'critical',
        code: 'circuit_open',
        endpoint: e.id,
        message:
          `Circuit breaker OPEN on ${e.id} for another ${secs(e.circuit_open_until - now)} ` +
          `after repeated failures (last: ${e.last_error ?? 'unknown'}). ${e.backlog} deliveries are waiting; ` +
          'a single probe request will test recovery.',
        affected: held,
      });
    } else if (e.circuit_state === 'half_open') {
      findings.push({
        severity: 'warning',
        code: 'circuit_half_open',
        endpoint: e.id,
        message: `${e.id} is being probed after an outage; delivery resumes if the probe succeeds.`,
        affected: held,
      });
    }

    if (e.paused_until && e.paused_until > now) {
      findings.push({
        severity: 'warning',
        code: 'retry_after',
        endpoint: e.id,
        message:
          `${e.id} answered 429 Too Many Requests; honouring its Retry-After for another ` +
          `${secs(e.paused_until - now)}. ${e.backlog} deliveries are waiting.`,
        affected: held,
      });
    }

    if (e.rate_per_sec && e.backlog / e.rate_per_sec > 10) {
      findings.push({
        severity: 'warning',
        code: 'rate_limited',
        endpoint: e.id,
        message:
          `${e.id} is capped at ${e.rate_per_sec}/s by its rate limit; draining ${e.backlog} ` +
          `deliveries takes at least ${secs((e.backlog / e.rate_per_sec) * 1000)}.`,
        affected: e.backlog,
      });
    }

    if (e.p95_response_ms != null && e.p95_response_ms > SLOW_RESPONSE_MS && held > 0) {
      findings.push({
        severity: 'warning',
        code: 'slow_endpoint',
        endpoint: e.id,
        message:
          `${e.id} responds slowly (p95 ${Math.round(e.p95_response_ms)} ms). Each key waits for the ` +
          'previous response before sending the next event, so slow responses hold up that key\'s backlog.',
        affected: held,
      });
    }

    if (e.backing_off_keys > 0) {
      findings.push({
        severity: 'warning',
        code: 'retrying',
        endpoint: e.id,
        message:
          `${keys(e.backing_off_keys)} on ${e.id} ${e.backing_off_keys === 1 ? 'is' : 'are'} in retry backoff after failed attempts ` +
          `(last error: ${e.last_error ?? 'unknown'}). Only those keys are blocked; other keys keep flowing.`,
        affected: e.backing_off_keys,
      });
    }

    if (e.parked_keys > 0) {
      findings.push({
        severity: 'warning',
        code: 'dlq_parked',
        endpoint: e.id,
        message:
          `${keys(e.parked_keys)} on ${e.id} ${e.parked_keys === 1 ? 'is' : 'are'} parked in the dead-letter queue. ` +
          'Later events for those keys are held there to keep order; replay them with POST /v1/dlq/replay.',
        affected: e.parked_keys,
      });
    }
  }

  if (tenant.backlog > 0) {
    const share = tenant.share_last_60s;
    const gettingFairShare = share >= snap.fair_share * 0.8 || snap.other_backlog === 0;
    findings.push({
      severity: findings.length ? 'info' : 'warning',
      code: gettingFairShare ? 'own_volume' : 'below_fair_share',
      message: gettingFairShare
        ? `Backlog of ${tenant.backlog} comes from this tenant's own volume. It received ${pct(share)} of ` +
          `deliveries in the last minute (weighted fair share: ${pct(snap.fair_share)}). ` +
          'Raise its weight or add worker capacity to drain faster.'
        : `Receiving ${pct(share)} of deliveries vs a weighted fair share of ${pct(snap.fair_share)}: ` +
          'its endpoints are blocked (see above) rather than starved by other tenants.',
      affected: tenant.backlog,
    });
  }

  const order = { critical: 0, warning: 1, info: 2 };
  findings.sort((a, b) => order[a.severity] - order[b.severity] || b.affected - a.affected);

  const p95 = tenant.latency_ms?.p95;
  const headline = findings.length
    ? findings[0].message
    : `Healthy: no backlog${p95 != null ? `, p95 accept-to-delivery ${Math.round(p95)} ms over the last 5 minutes` : ''}.`;

  return { status: findings[0]?.severity ?? 'ok', headline, findings };
}
