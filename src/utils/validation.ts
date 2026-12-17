/**
 * @description Validates table name to prevent directory traversal and other security issues.
 */
export function validateTableName(tableName: string): void {
  if (!tableName || typeof tableName !== 'string')
    throw new Error('Table name must be a non-empty string');

  if (tableName.length > 255)
    throw new Error('Table name must not exceed 255 characters');

  if (tableName.includes('/') || tableName.includes('\\'))
    throw new Error('Table name must not contain path separators');

  if (tableName.includes('..'))
    throw new Error('Table name must not contain ".."');

  if (tableName.startsWith('.'))
    throw new Error('Table name must not start with "."');

  if (tableName.includes('\0'))
    throw new Error('Table name must not contain null bytes');

  const reservedNames = [
    'CON',
    'PRN',
    'AUX',
    'NUL',
    'COM1',
    'COM2',
    'COM3',
    'COM4',
    'COM5',
    'COM6',
    'COM7',
    'COM8',
    'COM9',
    'LPT1',
    'LPT2',
    'LPT3',
    'LPT4',
    'LPT5',
    'LPT6',
    'LPT7',
    'LPT8',
    'LPT9'
  ];

  if (reservedNames.includes(tableName.toUpperCase()))
    throw new Error(`Table name "${tableName}" is reserved by the filesystem`);
}

/**
 * @description Validates key to ensure it is a valid string.
 */
export function validateKey(key: string): void {
  if (key === undefined || key === null) throw new Error('Key must be defined');

  if (typeof key !== 'string') throw new Error('Key must be a string');

  if (key.length === 0) throw new Error('Key must not be empty');

  if (key.length > 1024) throw new Error('Key must not exceed 1024 characters');

  if (key.includes('\0')) throw new Error('Key must not contain null bytes');
}

/**
 * @description Validates a value as strict JSON data.
 */
export function validateValue(value: any): void {
  validateJsonValue(value, '$', new WeakSet<object>());
}

function validateJsonValue(
  value: any,
  path: string,
  seen: WeakSet<object>
): void {
  if (value === undefined) {
    if (path === '$')
      throw new Error('Value must not be undefined (use null instead)');

    throw new Error(`Value must not contain undefined at ${path}`);
  }

  if (value === null) return;

  const type = typeof value;

  if (type === 'string' || type === 'boolean') return;

  if (type === 'number') {
    if (!Number.isFinite(value))
      throw new Error(`Value must contain only finite numbers at ${path}`);

    return;
  }

  if (type === 'function')
    throw new Error(
      `Value must be JSON-serializable: functions are not supported at ${path}`
    );

  if (type === 'symbol')
    throw new Error(
      `Value must be JSON-serializable: symbols are not supported at ${path}`
    );

  if (type === 'bigint')
    throw new Error(
      `Value must be JSON-serializable: bigints are not supported at ${path}`
    );

  if (type !== 'object')
    throw new Error(`Value must be JSON-serializable at ${path}`);

  if (seen.has(value))
    throw new Error(
      `Value must be JSON-serializable: circular reference at ${path}`
    );

  seen.add(value);

  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index++) {
      if (!(index in value))
        throw new Error(`Value must not contain sparse arrays at ${path}`);

      validateJsonValue(value[index], `${path}[${index}]`, seen);
    }

    seen.delete(value);
    return;
  }

  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new Error(`Value must contain only plain JSON objects at ${path}`);
  }

  const symbolKeys = Object.getOwnPropertySymbols(value);
  if (symbolKeys.length > 0)
    throw new Error(`Value must not contain symbol keys at ${path}`);

  for (const [key, nestedValue] of Object.entries(value)) {
    validateJsonValue(nestedValue, `${path}.${key}`, seen);
  }

  seen.delete(value);
}
