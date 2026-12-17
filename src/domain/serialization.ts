import type { ProcessedDictionary } from '../interfaces/Dictionary';
import { transformValue } from '../interfaces/Dictionary';
import type { DatabaseRecord } from '../interfaces';
import { validateKey, validateValue } from '../utils/validation';
import { TABLE_FORMAT } from './constants';

interface SerializedTable {
  format: typeof TABLE_FORMAT;
  records: [string, any][];
}

export type DictionaryResolver = (name: string) => ProcessedDictionary;

export function serializeTable(
  table: Map<string, DatabaseRecord<any>>,
  getDictionary: DictionaryResolver
): Buffer {
  const records: [string, any][] = Array.from(table.entries()).map(
    ([key, record]) => {
      const dictionary = record.dictionaryName
        ? getDictionary(record.dictionaryName)
        : undefined;

      if (
        dictionary &&
        record.dictionaryHash &&
        dictionary.hash !== record.dictionaryHash
      ) {
        throw new Error(
          `Dictionary "${record.dictionaryName}" mapping changed for record "${key}"`
        );
      }

      const compressed: any = {
        d: dictionary
          ? transformValue(record.value, dictionary.deflate)
          : record.value,
        v: record.version,
        t: record.timestamp,
        x: record.expiration
      };

      if (record.dictionaryName) compressed.n = record.dictionaryName;
      if (dictionary) compressed.h = dictionary.hash;

      return [key, compressed];
    }
  );

  const serialized: SerializedTable = {
    format: TABLE_FORMAT,
    records
  };

  return Buffer.from(JSON.stringify(serialized), 'utf8');
}

export function deserializeTable(
  buffer: Buffer,
  tableName: string,
  getDictionary: DictionaryResolver
): Map<string, DatabaseRecord<any>> {
  const parsed = JSON.parse(buffer.toString('utf8'));
  const data = Array.isArray(parsed) ? parsed : parsed?.records;

  if (!Array.isArray(data)) {
    throw new Error(`Table "${tableName}" has an unsupported format`);
  }

  const records: [string, DatabaseRecord<any>][] = data.map(
    ([key, compressed]: [string, any]) => {
      validateKey(key);

      const dictionaryName = compressed.n;
      const dictionaryHash = compressed.h;
      const dictionary = dictionaryName
        ? getDictionary(dictionaryName)
        : undefined;

      if (dictionary && dictionaryHash && dictionary.hash !== dictionaryHash) {
        throw new Error(
          `Dictionary "${dictionaryName}" hash mismatch while loading table "${tableName}"`
        );
      }

      const value = dictionary
        ? transformValue(compressed.d, dictionary.inflate)
        : compressed.d;

      validateValue(value);

      return [
        key,
        {
          value,
          version: compressed.v,
          timestamp: compressed.t,
          expiration: compressed.x,
          dictionaryName: dictionaryName || undefined,
          dictionaryHash: dictionary
            ? dictionaryHash || dictionary.hash
            : undefined
        }
      ];
    }
  );

  return new Map(records);
}
