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

  describe('Deleting Data', () => {
    beforeEach(async () => {
      await db.write('delete-test', 'key1', 'value1');
      await db.write('delete-test', 'key2', 'value2');
      await db.write('delete-test', 'key3', 'value3');
    });

    test('It should delete existing key', async () => {
      const result = await db.delete('delete-test', 'key1');
      expect(result).toBe(true);

      const value = await db.get('delete-test', 'key1');
      expect(value).toBeUndefined();

      // Other keys should remain
      expect(await db.get('delete-test', 'key2')).toBe('value2');
      expect(await db.get('delete-test', 'key3')).toBe('value3');
    });

    test('It should return false for non-existent key', async () => {
      const result = await db.delete('delete-test', 'non-existent');
      expect(result).toBe(false);
    });

    test('It should return false for non-existent table', async () => {
      const result = await db.delete('non-existent-table', 'key1');
      expect(result).toBe(false);
    });

    test('It should persist deletion to disk', async () => {
      await db.delete('delete-test', 'key1');

      // Create new db instance to verify deletion persisted
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      const deletedValue = await newDb.get('delete-test', 'key1');
      expect(deletedValue).toBeUndefined();

      const remainingValue = await newDb.get('delete-test', 'key2');
      expect(remainingValue).toBe('value2');

      await newDb.close();
    });

    test('It should handle concurrent deletions', async () => {
      // Add more keys for concurrent deletion test
      for (let i = 4; i <= 50; i++) {
        await db.write('delete-test', `key${i}`, `value${i}`);
      }

      const promises = Array.from({ length: 25 }, (_, i) =>
        db.delete('delete-test', `key${i + 10}`)
      );

      const results = await Promise.all(promises);
      expect(results.every((r: any) => r === true)).toBe(true);

      // Verify deleted keys are gone
      for (let i = 10; i < 35; i++) {
        const value = await db.get('delete-test', `key${i}`);
        expect(value).toBeUndefined();
      }

      // Verify non-deleted keys remain
      expect(await db.get('delete-test', 'key1')).toBe('value1');
      expect(await db.get('delete-test', 'key35')).toBe('value35');
    });

    test('It should handle deleting and recreating same key', async () => {
      await db.delete('delete-test', 'key1');
      expect(await db.get('delete-test', 'key1')).toBeUndefined();

      await db.write('delete-test', 'key1', 'new-value');
      expect(await db.get('delete-test', 'key1')).toBe('new-value');
    });

    test('It should handle invalid parameters gracefully', async () => {
      await expect(db.delete('', 'key1')).rejects.toThrow(
        'Table name must be a non-empty string'
      );
      await expect(db.delete('table1', '')).rejects.toThrow(
        'Key must not be empty'
      );
      await expect(db.delete('table1', undefined as any)).rejects.toThrow(
        'Key must be defined'
      );
    });
  });
});
