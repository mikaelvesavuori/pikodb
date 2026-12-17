import { createHash } from 'node:crypto';

/**
 * @description Dictionary for compressing/decompressing object keys in database records.
 * Provide either deflate (long to short) or inflate (short to long) mapping.
 * The inverse will be auto-generated.
 */
export interface Dictionary {
  deflate?: Record<string, string>;
  inflate?: Record<string, string>;
}

/**
 * @description Processed dictionary with both deflate and inflate mappings.
 */
export interface ProcessedDictionary {
  deflate: Record<string, string>;
  inflate: Record<string, string>;
  hash: string;
}

/**
 * @description Process a dictionary by generating the missing inverse mapping.
 * Throws if the mapping is ambiguous or lossy.
 */
export function processDictionary(dict: Dictionary): ProcessedDictionary {
  if (!dict.deflate && !dict.inflate) {
    throw new Error(
      'Dictionary must provide either deflate or inflate mapping'
    );
  }

  if (dict.deflate && dict.inflate) {
    throw new Error(
      'Dictionary should provide only one of deflate or inflate (not both). The inverse will be auto-generated.'
    );
  }

  const deflate = dict.deflate
    ? validateMapping(dict.deflate, 'deflate')
    : invertMapping(validateMapping(dict.inflate ?? {}, 'inflate'));

  const inflate = dict.inflate
    ? validateMapping(dict.inflate, 'inflate')
    : invertMapping(deflate);

  return {
    deflate,
    inflate,
    hash: hashMapping(deflate)
  };
}

/**
 * @description Transform a value by mapping its keys according to the dictionary.
 * Recursively handles nested objects and arrays and rejects key collisions.
 */
export function transformValue(
  value: any,
  mapping: Record<string, string>
): any {
  if (value === null || value === undefined) return value;
  if (typeof value !== 'object') return value;

  if (Array.isArray(value))
    return value.map((item) => transformValue(item, mapping));

  const transformed: any = {};

  for (const [key, val] of Object.entries(value)) {
    const newKey = mapping[key] || key;

    if (Object.hasOwn(transformed, newKey)) {
      throw new Error(
        `Dictionary key collision: "${key}" maps to existing key "${newKey}"`
      );
    }

    transformed[newKey] = transformValue(val, mapping);
  }

  return transformed;
}

function validateMapping(
  mapping: Record<string, string>,
  mappingName: string
): Record<string, string> {
  const validated: Record<string, string> = {};
  const values = new Set<string>();

  for (const [key, value] of Object.entries(mapping)) {
    if (!key || typeof key !== 'string')
      throw new Error(
        `Dictionary ${mappingName} keys must be non-empty strings`
      );

    if (!value || typeof value !== 'string') {
      throw new Error(
        `Dictionary ${mappingName} values must be non-empty strings`
      );
    }

    if (values.has(value)) {
      throw new Error(
        `Dictionary ${mappingName} value "${value}" is used more than once`
      );
    }

    values.add(value);
    validated[key] = value;
  }

  return validated;
}

function invertMapping(
  mapping: Record<string, string>
): Record<string, string> {
  const inverted: Record<string, string> = {};

  for (const [key, value] of Object.entries(mapping)) inverted[value] = key;

  return inverted;
}

function hashMapping(mapping: Record<string, string>): string {
  const ordered = Object.keys(mapping)
    .sort()
    .map((key) => [key, mapping[key]]);

  return createHash('sha256')
    .update(JSON.stringify(ordered))
    .digest('hex')
    .slice(0, 16);
}
