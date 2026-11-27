/**
 * One HTTP delivery attempt, classified into what the worker must do next:
 *   success      2xx            -> ack
 *   rate_limited 429            -> pause endpoint per Retry-After, no attempt counted
 *   failure      other / error  -> count attempt, back off, feed circuit breaker
 *   aborted      worker stopping -> release lane untouched (outcome unknown)
 */
export async function attemptDelivery(fetchImpl, url, { body, headers, timeoutMs, signal }) {
  const started = performance.now();
  const timeout = AbortSignal.timeout(timeoutMs);
  const elapsed = () => performance.now() - started;
  try {
    const res = await fetchImpl(url, {
      method: 'POST',
      body,
      headers,
      redirect: 'manual',
      signal: AbortSignal.any([timeout, signal]),
    });
    await res.body?.cancel().catch(() => {});
    if (res.status >= 200 && res.status < 300) {
      return { kind: 'success', status: res.status, durationMs: elapsed() };
    }
    if (res.status === 429) {
      return { kind: 'rate_limited', status: 429, retryAfter: res.headers.get('retry-after'), durationMs: elapsed() };
    }
    return { kind: 'failure', status: res.status, error: `HTTP ${res.status}`, durationMs: elapsed() };
  } catch (err) {
    if (signal.aborted) return { kind: 'aborted', durationMs: elapsed() };
    if (timeout.aborted) {
      return { kind: 'failure', status: null, error: `timeout after ${timeoutMs}ms`, durationMs: elapsed() };
    }
    return { kind: 'failure', status: null, error: err.cause?.code ?? err.message, durationMs: elapsed() };
  }
}
