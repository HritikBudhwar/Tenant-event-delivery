/**
 * Pure decision logic for one endpoint's protection state: token bucket,
 * Retry-After pause, and circuit breaker. No I/O: endpointStore.js loads the
 * state under a row lock, calls these functions, and writes the result back,
 * so every replica shares one limiter per endpoint.
 *
 * state = {
 *   ratePerSec: number|null,  burst: number,  tokens: number,  tokensAt: ms,
 *   pausedUntil: ms|null,                      // set by 429 Retry-After
 *   circuit: 'closed'|'open'|'half_open',
 *   openUntil: ms|null,  probeDeadline: ms|null,
 *   recentFailures: ms[],                      // newest last, at most `threshold`
 * }
 * All times are milliseconds read from the database clock.
 */

const limited = (s) => s.ratePerSec != null && s.ratePerSec > 0;

export function refill(state, now) {
  if (!limited(state)) return state;
  const elapsedSec = Math.max(0, now - state.tokensAt) / 1000;
  return {
    ...state,
    tokens: Math.min(state.burst, state.tokens + elapsedSec * state.ratePerSec),
    tokensAt: now,
  };
}

/** Earliest time a permit could be granted, and why it can't be granted before then. */
export function blockedUntil(state, now) {
  const s = refill(state, now);
  if (s.pausedUntil != null && s.pausedUntil > now) return { until: s.pausedUntil, reason: 'retry_after' };
  if (s.circuit === 'open' && s.openUntil > now) return { until: s.openUntil, reason: 'circuit_open' };
  if (s.circuit === 'half_open' && s.probeDeadline > now) return { until: s.probeDeadline, reason: 'probe_in_flight' };
  if (limited(s) && s.tokens < 1) {
    return { until: now + Math.ceil(((1 - s.tokens) / s.ratePerSec) * 1000), reason: 'rate_limit' };
  }
  return null;
}

/**
 * Try to take up to `want` permits. Returns { granted, probe, state }.
 * When the circuit's open period has passed, exactly one permit is granted as the
 * half-open probe; no other request goes out until that probe resolves.
 */
export function acquire(state, now, want, cfg) {
  const s = refill(state, now);
  if (want < 1 || blockedUntil(s, now)) return { granted: 0, probe: false, state: s };

  if (s.circuit !== 'closed') {
    // open-and-expired, or half_open whose probe never reported back (worker died)
    return {
      granted: 1,
      probe: true,
      state: {
        ...s,
        tokens: limited(s) ? s.tokens - 1 : s.tokens,
        circuit: 'half_open',
        probeDeadline: now + cfg.probeTimeoutMs,
      },
    };
  }
  const granted = limited(s) ? Math.min(want, Math.floor(s.tokens)) : want;
  return { granted, probe: false, state: limited(s) ? { ...s, tokens: s.tokens - granted } : s };
}

/** Give back permits that were not used (e.g. fewer lanes were claimable). */
export function release(state, now, unused, wasProbe) {
  let s = refill(state, now);
  if (limited(s) && unused > 0) s = { ...s, tokens: Math.min(s.burst, s.tokens + unused) };
  if (wasProbe && s.circuit === 'half_open') s = { ...s, probeDeadline: now };
  return s;
}

const opened = (s, now, cfg) => ({
  ...s,
  circuit: 'open',
  openUntil: now + cfg.openMs,
  probeDeadline: null,
  recentFailures: [],
});

const closed = (s) => ({ ...s, circuit: 'closed', openUntil: null, probeDeadline: null, recentFailures: [] });

/**
 * Fold one delivery result into the endpoint state.
 * result: { kind: 'success' } | { kind: 'failure' } | { kind: 'rate_limited', retryAfterMs }
 * Results from requests that started before a state change (anything that is not
 * the probe while open/half-open) do not move the circuit.
 */
export function recordResult(state, now, result, wasProbe, cfg) {
  const s = state;
  switch (result.kind) {
    case 'success':
      return s.circuit === 'half_open' && wasProbe ? closed(s) : s;

    case 'rate_limited': {
      // 429 is flow control, not failure: pause, and treat a 429 probe as "alive".
      const until = now + result.retryAfterMs;
      const paused = { ...s, pausedUntil: Math.max(s.pausedUntil ?? 0, until) };
      return s.circuit === 'half_open' && wasProbe ? closed(paused) : paused;
    }

    case 'failure': {
      if (s.circuit === 'half_open') return wasProbe ? opened(s, now, cfg) : s;
      if (s.circuit === 'open') return s;
      const recent = [...s.recentFailures, now]
        .filter((t) => t > now - cfg.windowMs)
        .slice(-cfg.failureThreshold);
      if (recent.length >= cfg.failureThreshold) return opened(s, now, cfg);
      return { ...s, recentFailures: recent };
    }

    default:
      throw new Error(`unknown result kind ${result.kind}`);
  }
}
