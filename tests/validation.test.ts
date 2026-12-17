/** biome-ignore-all lint/suspicious/noFocusedTests: Might need to focus on occasion */
import { existsSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, test } from 'vitest';
import { PikoDB } from '../src/index.js';

describe('PikoDB', () => {
  let db: PikoDB;
  let testDir: string;

  beforeEach(async () => {
    testDir = join(
      process.cwd(),
      `test-db-${Date.now()}-${Math.random().toString(36).substring(7)}`
    );
    db = new PikoDB({ databaseDirectory: testDir });
    await db.start();
  });

  afterEach(async () => {
    await db.close();
    if (existsSync(testDir)) {
      await rm(testDir, { recursive: true, force: true });
    }
  });

  describe('Input Validation', () => {
    describe('Table Name Validation', () => {
      test('It should reject empty table name', async () => {
        await expect(db.write('', 'key1', 'value')).rejects.toThrow(
          'Table name must be a non-empty string'
        );
      });

      test('It should reject non-string table name', async () => {
        // @ts-expect-error Testing invalid input
        await expect(db.write(123, 'key1', 'value')).rejects.toThrow(
          'Table name must be a non-empty string'
        );
      });

      test('It should reject table name with path separator /', async () => {
        await expect(db.write('table/name', 'key1', 'value')).rejects.toThrow(
          'Table name must not contain path separators'
        );
      });

      test('It should reject table name with path separator \\', async () => {
        await expect(db.write('table\\name', 'key1', 'value')).rejects.toThrow(
          'Table name must not contain path separators'
        );
      });

      test('It should reject table name with parent directory reference', async () => {
        await expect(db.write('..', 'key1', 'value')).rejects.toThrow(
          'Table name must not contain ".."'
        );
        await expect(db.write('table..name', 'key1', 'value')).rejects.toThrow(
          'Table name must not contain ".."'
        );
      });

      test('It should reject table name starting with dot', async () => {
        await expect(db.write('.hidden', 'key1', 'value')).rejects.toThrow(
          'Table name must not start with "."'
        );
      });

      test('It should reject table name with null bytes', async () => {
        await expect(db.write('table\0name', 'key1', 'value')).rejects.toThrow(
          'Table name must not contain null bytes'
        );
      });

      test('It should reject table name exceeding 255 characters', async () => {
        const longName = 'a'.repeat(256);
        await expect(db.write(longName, 'key1', 'value')).rejects.toThrow(
          'Table name must not exceed 255 characters'
        );
      });

      test('It should reject reserved filesystem names', async () => {
        const reservedNames = ['CON', 'PRN', 'AUX', 'NUL', 'COM1', 'LPT1'];

        for (const name of reservedNames) {
          await expect(db.write(name, 'key1', 'value')).rejects.toThrow(
            `Table name "${name}" is reserved by the filesystem`
          );
        }
      });

      test('It should accept valid table names', async () => {
        const validNames = [
          'users',
          'my-table',
          'table_name',
          'table123',
          'MyTable',
          'a'.repeat(200) // Long name (not max to avoid filesystem issues with temp files)
        ];

        for (const name of validNames) {
          const result = await db.write(name, 'key1', 'value');
          expect(result).toBe(true);
        }
      });
    });

    describe('Key Validation', () => {
      test('It should reject undefined key', async () => {
        // @ts-expect-error Testing invalid input
        await expect(db.write('table', undefined, 'value')).rejects.toThrow(
          'Key must be defined'
        );
      });

      test('It should reject null key', async () => {
        // @ts-expect-error Testing invalid input
        await expect(db.write('table', null, 'value')).rejects.toThrow(
          'Key must be defined'
        );
      });

      test('It should reject non-string key', async () => {
        // @ts-expect-error Testing invalid input
        await expect(db.write('table', 123, 'value')).rejects.toThrow(
          'Key must be a string'
        );
      });

      test('It should reject empty string key', async () => {
        await expect(db.write('table', '', 'value')).rejects.toThrow(
          'Key must not be empty'
        );
      });

      test('It should reject key exceeding 1024 characters', async () => {
        const longKey = 'k'.repeat(1025);
        await expect(db.write('table', longKey, 'value')).rejects.toThrow(
          'Key must not exceed 1024 characters'
        );
      });

      test('It should reject key with null bytes', async () => {
        await expect(db.write('table', 'key\0name', 'value')).rejects.toThrow(
          'Key must not contain null bytes'
        );
      });

      test('It should accept valid keys', async () => {
        const validKeys = [
          'key1',
          'my-key',
          'key_name',
          'key.with.dots',
          'key:with:colons',
          'k'.repeat(1024), // Max length
          'special!@#$%^&*()chars'
        ];

        for (const key of validKeys) {
          const result = await db.write('table', key, 'value');
          expect(result).toBe(true);
        }
      });
    });

    describe('Value Validation', () => {
      test('It should reject undefined value', async () => {
        await expect(db.write('table', 'key1', undefined)).rejects.toThrow(
          'Value must not be undefined'
        );
      });

      test('It should reject non-JSON-serializable values', async () => {
        const circularObj: any = { a: 1 };
        circularObj.self = circularObj;

        await expect(db.write('table', 'key1', circularObj)).rejects.toThrow(
          'Value must be JSON-serializable'
        );
      });

      test('It should reject functions', async () => {
        const fn = () => console.log('test');

        await expect(db.write('table', 'key1', fn)).rejects.toThrow(
          'Value must be JSON-serializable'
        );
      });

      test('It should reject symbols', async () => {
        const sym = Symbol('test');

        await expect(db.write('table', 'key1', sym)).rejects.toThrow(
          'Value must be JSON-serializable'
        );
      });

      test('It should accept null value', async () => {
        const result = await db.write('table', 'key1', null);
        expect(result).toBe(true);
        expect(await db.get('table', 'key1')).toBe(null);
      });

      test('It should accept all JSON-serializable values', async () => {
        const validValues = [
          'string',
          42,
          true,
          false,
          null,
          [1, 2, 3],
          { nested: { object: 'value' } },
          [{ mixed: 'array' }, 123, 'test']
        ];

        for (let i = 0; i < validValues.length; i++) {
          const result = await db.write('table', `key${i}`, validValues[i]);
          expect(result).toBe(true);
          expect(await db.get('table', `key${i}`)).toEqual(validValues[i]);
        }
      });
    });

    describe('Validation in Other Methods', () => {
      test('It should validate table name in get()', async () => {
        await expect(db.get('')).rejects.toThrow(
          'Table name must be a non-empty string'
        );
        await expect(db.get('../etc/passwd')).rejects.toThrow(
          'Table name must not contain path separators'
        );
      });

      test('It should validate key in get()', async () => {
        await expect(db.get('table', '')).rejects.toThrow(
          'Key must not be empty'
        );
      });

      test('It should validate table name in delete()', async () => {
        await expect(db.delete('', 'key1')).rejects.toThrow(
          'Table name must be a non-empty string'
        );
      });

      test('It should validate key in delete()', async () => {
        await expect(db.delete('table', '')).rejects.toThrow(
          'Key must not be empty'
        );
      });

      test('It should validate table name in getTableSize()', async () => {
        await expect(db.getTableSize('')).rejects.toThrow(
          'Table name must be a non-empty string'
        );
      });

      test('It should validate table name in cleanupExpired()', async () => {
        await expect(db.cleanupExpired('')).rejects.toThrow(
          'Table name must be a non-empty string'
        );
      });

      test('It should validate table name in deleteTable()', async () => {
        await expect(db.deleteTable('')).rejects.toThrow(
          'Table name must be a non-empty string'
        );
      });
    });
  });
});
