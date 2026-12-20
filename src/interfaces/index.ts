import type { Dictionary } from './Dictionary';

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue =
  JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };

export type TtlValue = number | string;

/**
 * @description Configuration options for PikoDB.
 */
export interface DatabaseOptions {
  databaseDirectory: string;
  dictionaries?: { [key: string]: Dictionary };
  durableWrites?: boolean;
  /**
   * Opt into encryption-at-rest for everything PikoDB writes to disk:
   * table files and the manifest are AES-256-GCM ciphertexts (key bound to
   * each file's location as additional authenticated data). The key must be
   * exactly 32 bytes, hex- or base64-encoded — e.g. from
   * `openssl rand -hex 32`. Passphrases are not accepted.
   *
   * Existing plaintext table files are migrated transparently on the first
   * `start()` with a key: each is read, and rewritten encrypted in place
   * (atomic rename, so a crash leaves either the old or the new file, never
   * a torn one). Migration is one-way; there is no automatic path back.
   *
   * The key never leaves the process and is never written to disk by
   * PikoDB. All instances opened on the same directory in one process must
   * use the same key. The manifest records a short SHA-256 fingerprint of
   * the key so a wrong key fails fast with a clear error.
   *
   * Note the threat model: this protects data at rest (backups, snapshots,
   * leaked copies of the directory). It does not help once the process is
   * running — in-memory data is plaintext — and a key stored next to the
   * data directory protects nothing; keep the key elsewhere (KMS, secrets
   * manager, environment) or in a separate, permission-restricted file.
   */
  encryptionKey?: string;
  /**
   * Debounce window in milliseconds for deferred (group) commits.
   * When 0 (default), every mutating operation resolves only after its
   * data is committed to disk (write-through, with concurrent writes
   * coalesced into a single atomic commit). When greater than 0, writes
   * return immediately after updating memory and are flushed to disk in
   * batches at most `commitDelay` milliseconds apart; completed writes are
   * then durable at flush points rather than per-write. Use flush(),
   * close(), or a per-write `durable: true` option to force commits.
   */
  commitDelay?: number;
}

export interface WriteOptions {
  expirationTimestamp?: number;
  ttl?: TtlValue;
  dictionaryName?: string;
  /**
   * Force an immediate disk commit for this write. Only meaningful with
   * `commitDelay` greater than 0; in the default write-through mode every
   * write is already committed before it resolves.
   */
  durable?: boolean;
}

export interface WriteEntry<T = any> extends WriteOptions {
  key: string;
  value: T;
}

export interface BatchWriteOperation<T = any> extends WriteOptions {
  type: 'write';
  tableName: string;
  key: string;
  value: T;
}

export interface BatchDeleteOperation {
  type: 'delete';
  tableName: string;
  key: string;
}

export type BatchOperation<T = any> =
  BatchWriteOperation<T> | BatchDeleteOperation;

export interface BatchResult {
  writes: number;
  deletes: number;
}

export interface ImportOptions {
  overwrite?: boolean;
}

export interface DatabaseStats {
  tables: number;
  records: number;
  dictionaries: number;
}

export interface DatabaseExport {
  format: 'pikodb.export.v1';
  exportedAt: string;
  tables: Record<string, [string, DatabaseRecord][]>;
}

/**
 * Represents a database record with versioning and expiration support.
 */
export interface DatabaseRecord<T = any> {
  value: T;
  version: number;
  timestamp: number;
  expiration: number | null;
  dictionaryName?: string;
  dictionaryHash?: string;
}
