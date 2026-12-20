import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes
} from 'node:crypto';

// "PIKODB1\0" as hex — Buffer.from(array) is outside the Mikro profile, so
// build the constant from hex instead.
export const ENCRYPTION_MAGIC_HEX = '50494b4f44423100';
export const ENCRYPTION_MAGIC = Buffer.from(ENCRYPTION_MAGIC_HEX, 'hex');
export const ENCRYPTION_KEY_BYTES = 32;
export const TABLE_LOCATION_PREFIX = 'pikodb.table.v1|';
export const MANIFEST_LOCATION = 'pikodb.manifest.v1';

const IV_LENGTH = 12;
const TAG_LENGTH = 16;
const FINGERPRINT_LENGTH = 32;

/**
 * @description Raised when a provided `encryptionKey` is not exactly 32
 * bytes, hex- or base64-encoded.
 */
export class EncryptionKeyError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'EncryptionKeyError';
  }
}

/**
 * @description Raised when a file that was written encrypted cannot be
 * decrypted — either the key is wrong, the data was tampered with, or no
 * key was provided at all. Decryption failures are never recovered by
 * deleting or renaming the file; the error always aborts the operation.
 */
export class DecryptionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DecryptionError';
  }
}

/**
 * @description Parse a 32-byte key from its hex (64 chars) or base64/base64url
 * encoding. Arbitrary passphrases are deliberately rejected: a human-chosen
 * passphrase would be silently brute-forceable, so key material must be
 * generated randomly (e.g. `openssl rand -hex 32`).
 */
export function parseEncryptionKey(raw: string): Buffer {
  if (typeof raw !== 'string' || raw.trim().length === 0)
    throw new EncryptionKeyError('encryptionKey must be a non-empty string');

  const trimmed = raw.trim();

  if (/^[0-9a-fA-F]{64}$/.test(trimmed)) return Buffer.from(trimmed, 'hex');

  if (
    /^[A-Za-z0-9+/]{43}=$/.test(trimmed) ||
    /^[A-Za-z0-9-_]{43}$/.test(trimmed)
  ) {
    const decoded = Buffer.from(trimmed, 'base64');
    if (decoded.length === ENCRYPTION_KEY_BYTES) return decoded;
  }

  throw new EncryptionKeyError(
    'encryptionKey must be exactly 32 bytes, hex- or base64-encoded (e.g. from `openssl rand -hex 32`). Passphrases are not accepted.'
  );
}

export function tableAad(tableName: string): string {
  return `${TABLE_LOCATION_PREFIX}${tableName}`;
}

export function manifestAad(): string {
  return MANIFEST_LOCATION;
}

export function isEncryptedBuffer(buffer: Buffer): boolean {
  return (
    buffer.length >= ENCRYPTION_MAGIC.length + IV_LENGTH + TAG_LENGTH &&
    buffer.subarray(0, ENCRYPTION_MAGIC.length).toString('hex') ===
      ENCRYPTION_MAGIC_HEX
  );
}

/**
 * @description SHA-256 of a location string, as raw bytes. The location
 * itself is never secret; the fingerprint exists so an encrypted file moved
 * to a different table (or the manifest, or vice versa) fails to load
 * instead of silently yielding the wrong contents.
 */
function locationFingerprint(location: string): Buffer {
  return Buffer.from(
    createHash('sha256').update(location, 'utf8').digest('hex'),
    'hex'
  );
}

/**
 * @description Encrypt a buffer with AES-256-GCM. Output layout:
 * magic (8 bytes) || iv (12) || tag (16) || ciphertext. The ciphertext
 * encrypts (locationFingerprint || plaintext) — the GCM tag therefore
 * authenticates the payload *and* its logical location, without relying on
 * Cipher.setAAD, which is outside the Mikro profile.
 *
 * Mikro compatibility notes: no Buffer.from(array), no Buffer.equals,
 * no setAAD — only Buffer.alloc/concat/subarray/toString and
 * crypto.randomBytes/createHash are used.
 */
export function encryptBuffer(
  plaintext: Buffer,
  aad: string,
  key: Buffer
): Buffer {
  const iv = randomBytes(IV_LENGTH);
  const cipher = createCipheriv('aes-256-gcm', key, iv);
  const bound = Buffer.concat([locationFingerprint(aad), plaintext]);
  const ciphertext = Buffer.concat([cipher.update(bound), cipher.final()]);
  const tag = cipher.getAuthTag();
  return Buffer.concat([ENCRYPTION_MAGIC, iv, tag, ciphertext]);
}

/**
 * @description Decrypt a buffer produced by {@link encryptBuffer}.
 * @throws {DecryptionError} On any authentication or layout failure.
 */
export function decryptBuffer(
  buffer: Buffer,
  aad: string,
  key: Buffer
): Buffer {
  if (!isEncryptedBuffer(buffer))
    throw new DecryptionError(
      'Encrypted file does not carry the expected PikoDB encryption header.'
    );

  const ivStart = ENCRYPTION_MAGIC.length;
  const tagStart = ivStart + IV_LENGTH;
  const dataStart = tagStart + TAG_LENGTH;

  const iv = buffer.subarray(ivStart, tagStart);
  const tag = buffer.subarray(tagStart, dataStart);
  const ciphertext = buffer.subarray(dataStart);

  let bound: Buffer;
  try {
    const decipher = createDecipheriv('aes-256-gcm', key, iv);
    decipher.setAuthTag(tag);
    bound = Buffer.concat([decipher.update(ciphertext), decipher.final()]);
  } catch {
    throw new DecryptionError(
      'Decryption failed: the encryption key does not match this data, or the data was tampered with. Refusing to load it.'
    );
  }

  const expected = locationFingerprint(aad);
  const actual = bound.subarray(0, FINGERPRINT_LENGTH);
  if (actual.toString('hex') !== expected.toString('hex'))
    throw new DecryptionError(
      'Decryption failed: the file is not stored at the location it was written for (wrong table, or the manifest was swapped with a table file). Refusing to load it.'
    );

  return bound.subarray(FINGERPRINT_LENGTH);
}
