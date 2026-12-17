/** biome-ignore-all lint/suspicious/noFocusedTests: Might need to focus on occasion */
import { existsSync } from 'node:fs';
import { rm, writeFile } from 'node:fs/promises';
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

  describe('Data Persistence and Recovery', () => {
    test('It should recover all data after restart', async () => {
      // Write test data across multiple tables
      await db.write('users', 'user1', { name: 'John', age: 30, active: true });
      await db.write('users', 'user2', {
        name: 'Jane',
        age: 25,
        active: false
      });
      await db.write('products', 'prod1', {
        name: 'Widget',
        price: 19.99,
        stock: 100
      });
      await db.write('settings', 'theme', 'dark');
      await db.write('settings', 'language', 'en');

      await db.close();

      // Create new db instance and verify recovery
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      // Verify all data is recovered correctly
      expect(await newDb.get('users', 'user1')).toEqual({
        name: 'John',
        age: 30,
        active: true
      });
      expect(await newDb.get('users', 'user2')).toEqual({
        name: 'Jane',
        age: 25,
        active: false
      });
      expect(await newDb.get('products', 'prod1')).toEqual({
        name: 'Widget',
        price: 19.99,
        stock: 100
      });
      expect(await newDb.get('settings', 'theme')).toBe('dark');
      expect(await newDb.get('settings', 'language')).toBe('en');

      // Verify table structure
      expect(await newDb.getTableSize('users')).toBe(2);
      expect(await newDb.getTableSize('products')).toBe(1);
      expect(await newDb.getTableSize('settings')).toBe(2);

      await newDb.close();
    });

    test('It should handle corrupt data files gracefully', async () => {
      await db.write('corrupt-test', 'key1', 'value1');
      await db.close();

      // Corrupt the file
      const filePath = join(testDir, 'corrupt-test');
      await writeFile(filePath, 'invalid json data', 'utf8');

      // Create new db instance - should quarantine corruption and fail loudly
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await expect(newDb.start()).rejects.toThrow(
        'Failed to load table "corrupt-test"'
      );
    });

    test('It should handle empty data files', async () => {
      // Create empty file
      const filePath = join(testDir, 'empty-test');
      await writeFile(filePath, '', 'utf8');

      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      const result = await newDb.get('empty-test');
      expect(result).toEqual([]);

      expect(await newDb.getTableSize('empty-test')).toBe(0);

      await newDb.close();
    });

    test('It should maintain data consistency across multiple restarts', async () => {
      const testData = {
        id: 123,
        name: 'Test User',
        metadata: { created: new Date().toISOString() },
        tags: ['test', 'user', 'consistency']
      };

      // First session
      await db.write('consistency-test', 'user123', testData);
      await db.close();

      // Second session - modify data
      const db2 = new PikoDB({ databaseDirectory: testDir });
      await db2.start();

      const retrieved1 = await db2.get('consistency-test', 'user123');
      expect(retrieved1).toEqual(testData);

      await db2.write('consistency-test', 'user123', {
        ...testData,
        modified: true
      });
      await db2.close();

      // Third session - verify modifications persisted
      const db3 = new PikoDB({ databaseDirectory: testDir });
      await db3.start();

      const retrieved2 = await db3.get('consistency-test', 'user123');
      expect(retrieved2).toEqual({ ...testData, modified: true });

      await db3.close();
    });

    test('It should handle rapid restart cycles', async () => {
      const originalData = { value: 'original', timestamp: Date.now() };

      for (let i = 0; i < 5; i++) {
        const tempDb = new PikoDB({ databaseDirectory: testDir });
        await tempDb.start();

        if (i === 0) {
          await tempDb.write('rapid-restart', 'data', originalData);
        } else {
          const retrieved = await tempDb.get('rapid-restart', 'data');
          expect(retrieved).toEqual(originalData);
        }

        await tempDb.close();
      }
    });
  });
});
