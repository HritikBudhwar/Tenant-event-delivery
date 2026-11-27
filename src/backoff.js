/**
 * Exponential backoff with "equal jitter": half of the exponential step is fixed,
 * the other half is random. Retries never collapse to ~0 ms (unlike full jitter),
 * and retries from many keys that failed together still spread out.
 * attempt is 1-based: the delay before the 2nd attempt uses attempt = 1.
 */
export function backoffDelay(attempt, { baseMs, maxMs }, random = Math.random) {
  const step = Math.min(maxMs, baseMs * 2 ** Math.max(0, attempt - 1));
  return Math.round(step / 2 + random() * (step / 2));
}

/**
 * Retry-After may be delta-seconds ("30") or an HTTP-date. Missing or invalid
 * values fall back to defaultMs; the result is clamped to [0, maxMs].
 */
export function parseRetryAfter(value, nowMs, { defaultMs, maxMs }) {
  if (value == null || value === '') return defaultMs;
  const trimmed = String(value).trim();
  let ms;
  if (/^\d+$/.test(trimmed)) {
    ms = Number(trimmed) * 1000;
  } else {
    const date = Date.parse(trimmed);
    if (Number.isNaN(date)) return defaultMs;
    ms = date - nowMs;
  }
  return Math.min(maxMs, Math.max(0, ms));
}
