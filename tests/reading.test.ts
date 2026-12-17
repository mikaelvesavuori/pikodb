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

  describe('Reading Data', () => {
    beforeEach(async () => {
      await db.write('test-table', 'key1', 'value1');
      await db.write('test-table', 'key2', 'value2');
      await db.write('test-table', 'key3', 'value3');
    });

    test('It should read single key', async () => {
      const result = await db.get('test-table', 'key1');
      expect(result).toBe('value1');
    });

    test('It should return undefined for non-existent key', async () => {
      const result = await db.get('test-table', 'non-existent');
      expect(result).toBeUndefined();
    });

    test('It should return empty array for non-existent table', async () => {
      const result = await db.get('non-existent-table');
      expect(result).toEqual([]);
    });

    test('It should read all keys from table', async () => {
      const result = await db.get('test-table');
      expect(result).toHaveLength(3);

      const resultMap = new Map(result);
      expect(resultMap.get('key1')).toBe('value1');
      expect(resultMap.get('key2')).toBe('value2');
      expect(resultMap.get('key3')).toBe('value3');
    });

    test('It should handle reading from disk when not in memory', async () => {
      // Create new db instance to force disk read
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      const result = await newDb.get('test-table', 'key1');
      expect(result).toBe('value1');

      const allResults = await newDb.get('test-table');
      expect(allResults).toHaveLength(3);

      await newDb.close();
    });

    test('It should handle concurrent reads', async () => {
      const promises = Array.from({ length: 200 }, (_, i) =>
        db.get('test-table', `key${(i % 3) + 1}`)
      );

      const results = await Promise.all(promises);
      expect(results).toHaveLength(200);

      // All results should be valid values
      results.forEach((result) => {
        expect(['value1', 'value2', 'value3']).toContain(result);
      });
    });

    test('It should handle mixed concurrent reads and writes', async () => {
      const operations = [];

      // Mix of reads and writes
      for (let i = 0; i < 100; i++) {
        if (i % 2 === 0) {
          operations.push(db.write('mixed-ops', `key${i}`, `value${i}`));
        } else {
          operations.push(db.get('mixed-ops', `key${Math.floor(i / 2)}`));
        }
      }

      const results = await Promise.all(operations);

      // Writes should return true, reads should return values or undefined
      results.forEach((result: any, index: any) => {
        if (index % 2 === 0) {
          expect(result).toBe(true); // Write result
        } else {
          // Read result - could be undefined or a value
          expect(typeof result === 'string' || result === undefined).toBe(true);
        }
      });
    });
  });
});
