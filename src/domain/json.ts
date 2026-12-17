import type { DatabaseRecord } from '../interfaces';

export function cloneJsonValue<T>(value: T): T {
  // Fast path: primitives round-trip identically, except that JSON collapses
  // NaN/Infinity to null. Preserve that behavior without paying for two
  // serialization passes on every read.
  if (value === null) return value;
  const type = typeof value;
  if (type === 'string' || type === 'boolean') return value;
  if (type === 'number') {
    return (Number.isFinite(value) ? value : null) as T;
  }
  return JSON.parse(JSON.stringify(value)) as T;
}

export function cloneRecord<T = any>(
  record: DatabaseRecord<T>
): DatabaseRecord<T> {
  return {
    value: cloneJsonValue(record.value),
    version: record.version,
    timestamp: record.timestamp,
    expiration: record.expiration,
    dictionaryName: record.dictionaryName,
    dictionaryHash: record.dictionaryHash
  };
}

export function jsonEquals(left: unknown, right: unknown): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}
