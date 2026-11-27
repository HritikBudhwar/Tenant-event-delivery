import crypto from 'node:crypto';

// Signature scheme (documented for partners):
//   X-Timestamp: <unix seconds>
//   X-Signature: v1=<hex>, v2=<hex>
//   <hex> = HMAC-SHA256(secret, `${timestamp}.${rawBody}`)
// During a key rotation every unexpired key signs, so a partner can verify with
// whichever key it currently has. Including the timestamp lets partners reject replays.

export function generateSecret() {
  return `whsec_${crypto.randomBytes(32).toString('base64url')}`;
}

export function sign(secret, timestamp, body) {
  return crypto.createHmac('sha256', secret).update(`${timestamp}.${body}`).digest('hex');
}

/** keys: [{ version, secret }] sorted by version. */
export function signatureHeader(keys, timestamp, body) {
  return keys.map((k) => `v${k.version}=${sign(k.secret, timestamp, body)}`).join(', ');
}

export function parseSignatureHeader(header) {
  const out = new Map();
  for (const part of String(header ?? '').split(',')) {
    const [kid, sig] = part.trim().split('=');
    if (kid && sig) out.set(kid, sig);
  }
  return out;
}

/** Partner-side check: true if any signature in the header matches this secret. */
export function verifySignature(header, secret, timestamp, body) {
  const expected = Buffer.from(sign(secret, timestamp, body), 'hex');
  for (const sig of parseSignatureHeader(header).values()) {
    const given = Buffer.from(sig, 'hex');
    if (given.length === expected.length && crypto.timingSafeEqual(given, expected)) return true;
  }
  return false;
}
