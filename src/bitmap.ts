// Doris bitmap identifiers use the 32-bit and single-lane 64-bit variants of MurmurHash3.
export function bitmapHash(value: string) {
  const bytes = Buffer.from(value);
  let hash = 104729;
  const rotate = (v: number, n: number) => (v << n) | (v >>> (32 - n));
  for (let offset = 0; offset < bytes.length; offset += 4) {
    let block = 0;
    for (let i = Math.min(4, bytes.length - offset) - 1; i >= 0; i--)
      block = (block << 8) | bytes[offset + i];
    hash ^= Math.imul(rotate(Math.imul(block, 0xcc9e2d51), 15), 0x1b873593);
    if (offset + 4 <= bytes.length) hash = (Math.imul(rotate(hash, 13), 5) + 0xe6546b64) | 0;
  }
  hash ^= bytes.length;
  hash = Math.imul(hash ^ (hash >>> 16), 0x85ebca6b);
  hash = Math.imul(hash ^ (hash >>> 13), 0xc2b2ae35);
  return (hash ^ (hash >>> 16)) >>> 0;
}
const u64 = (n: bigint) => BigInt.asUintN(64, n);
const rotate64 = (v: bigint, n: bigint) => u64(v << n) | (v >> (64n - n));
export function bitmapHash64(value: string) {
  const bytes = Buffer.from(value);
  let hash = 0n;
  for (let offset = 0; offset < bytes.length; offset += 8) {
    let block = 0n;
    for (let i = Math.min(8, bytes.length - offset) - 1; i >= 0; i--)
      block = (block << 8n) | BigInt(bytes[offset + i]);
    hash ^= u64(rotate64(u64(block * 0x87c37b91114253d5n), 31n) * 0x4cf5ad432745937fn);
    if (offset + 8 <= bytes.length) hash = u64(rotate64(hash, 27n) * 5n + 0x52dce729n);
  }
  hash ^= BigInt(bytes.length);
  for (const multiplier of [0xff51afd7ed558ccdn, 0xc4ceb9fe1a85ec53n])
    hash = u64((hash ^ (hash >> 33n)) * multiplier);
  return hash ^ (hash >> 33n);
}
