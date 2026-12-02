/**
 * Browser- and Node-compatible UUID v4 generator.
 * Never calls crypto.randomUUID() directly to remain safe on HTTP LAN origins and restricted WebViews.
 */

const HEX_TABLE: string[] = Array.from({ length: 256 }, (_, i) =>
  i.toString(16).padStart(2, '0'),
);

function fillRandomBytes(bytes: Uint8Array): void {
  const cryptoObj = globalThis.crypto;
  if (cryptoObj && typeof cryptoObj.getRandomValues === 'function') {
    try {
      cryptoObj.getRandomValues(bytes);
      return;
    } catch {
      // Fall through to Math.random fallback.
    }
  }
  for (let i = 0; i < bytes.length; i++) {
    bytes[i] = Math.floor(Math.random() * 256);
  }
}

export function createUuidV4(): string {
  const bytes = new Uint8Array(16);
  fillRandomBytes(bytes);
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  return (
    HEX_TABLE[bytes[0]] +
    HEX_TABLE[bytes[1]] +
    HEX_TABLE[bytes[2]] +
    HEX_TABLE[bytes[3]] +
    '-' +
    HEX_TABLE[bytes[4]] +
    HEX_TABLE[bytes[5]] +
    '-' +
    HEX_TABLE[bytes[6]] +
    HEX_TABLE[bytes[7]] +
    '-' +
    HEX_TABLE[bytes[8]] +
    HEX_TABLE[bytes[9]] +
    '-' +
    HEX_TABLE[bytes[10]] +
    HEX_TABLE[bytes[11]] +
    HEX_TABLE[bytes[12]] +
    HEX_TABLE[bytes[13]] +
    HEX_TABLE[bytes[14]] +
    HEX_TABLE[bytes[15]]
  );
}

export function createTraceId(): string {
  const bytes = new Uint8Array(16);
  fillRandomBytes(bytes);
  let out = '';
  for (let i = 0; i < bytes.length; i++) {
    out += HEX_TABLE[bytes[i]];
  }
  return out;
}

export function createSpanId(): string {
  const bytes = new Uint8Array(8);
  fillRandomBytes(bytes);
  let out = '';
  for (let i = 0; i < bytes.length; i++) {
    out += HEX_TABLE[bytes[i]];
  }
  return out;
}
