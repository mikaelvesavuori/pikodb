import type { TtlValue, WriteOptions } from '../interfaces';
import type { NormalizedWriteOptions } from './internalTypes';

export function normalizeWriteOptions(
  expirationOrOptions?: number | WriteOptions,
  dictionaryName?: string
): NormalizedWriteOptions {
  if (typeof expirationOrOptions === 'object' && expirationOrOptions !== null) {
    const expiration = resolveExpiration(expirationOrOptions);
    const resolvedDictionaryName = expirationOrOptions.dictionaryName;

    if (dictionaryName && resolvedDictionaryName) {
      throw new Error('Dictionary name must be provided only once');
    }

    return {
      expiration,
      dictionaryName: dictionaryName || resolvedDictionaryName,
      durable: expirationOrOptions.durable ?? false
    };
  }

  return {
    expiration:
      expirationOrOptions === undefined
        ? null
        : validateExpiration(expirationOrOptions),
    dictionaryName,
    durable: false
  };
}

export function validateExpiration(expiration: number): number {
  if (!Number.isFinite(expiration))
    throw new Error('Expiration timestamp must be a finite number');

  return expiration;
}

export function parseTtl(ttl: TtlValue): number {
  if (typeof ttl === 'number') {
    if (!Number.isFinite(ttl) || ttl < 0)
      throw new Error('TTL must be a non-negative finite number');

    return ttl;
  }

  const match = ttl.match(/^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/);
  if (!match) {
    throw new Error(
      'TTL string must use a number followed by ms, s, m, h, or d'
    );
  }

  const amount = Number(match[1]);
  const unit = match[2];
  const multipliers: Record<string, number> = {
    ms: 1,
    s: 1000,
    m: 60 * 1000,
    h: 60 * 60 * 1000,
    d: 24 * 60 * 60 * 1000
  };

  return amount * multipliers[unit];
}

function resolveExpiration(options: WriteOptions): number | null {
  if (options.expirationTimestamp !== undefined && options.ttl !== undefined) {
    throw new Error('Use either expirationTimestamp or ttl, not both');
  }

  if (options.expirationTimestamp !== undefined)
    return validateExpiration(options.expirationTimestamp);

  if (options.ttl !== undefined) return Date.now() + parseTtl(options.ttl);

  return null;
}
