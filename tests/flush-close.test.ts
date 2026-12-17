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

  describe('Flush and Close Operations', () => {
    test('It should flush all data to disk', async () => {
      await db.write('flush-test1', 'key1', 'value1');
      await db.write('flush-test2', 'key2', 'value2');
      await db.write('flush-test3', 'key3', 'value3');

      await db.flush();

      // Verify all files exist on disk
      expect(existsSync(join(testDir, 'flush-test1'))).toBe(true);
      expect(existsSync(join(testDir, 'flush-test2'))).toBe(true);
      expect(existsSync(join(testDir, 'flush-test3'))).toBe(true);
    });

    test('It should close database cleanly', async () => {
      await db.write('close-test', 'key1', 'value1');
      await db.write('close-test', 'key2', 'value2');

      // Should not throw and should complete quickly
      const closeStartTime = Date.now();
      await db.close();
      const closeEndTime = Date.now();

      expect(closeEndTime - closeStartTime).toBeLessThan(1000);

      // Verify data persisted
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      expect(await newDb.get('close-test', 'key1')).toBe('value1');
      expect(await newDb.get('close-test', 'key2')).toBe('value2');

      await newDb.close();
    });

    test('It should handle multiple close calls gracefully', async () => {
      await db.write('multi-close', 'key1', 'value1');

      // Multiple close calls should not cause issues
      await db.close();
      await db.close(); // Should be safe to call again

      // Data should still be persisted
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();
      expect(await newDb.get('multi-close', 'key1')).toBe('value1');
      await newDb.close();
    });

    test('It should handle concurrent flush operations', async () => {
      // Add data to multiple tables
      for (let i = 0; i < 10; i++) {
        await db.write(`concurrent-flush-${i}`, 'key1', `value${i}`);
      }

      // Trigger multiple concurrent flush operations
      const flushPromises = Array.from({ length: 5 }, () => db.flush());

      // Should all complete successfully
      await Promise.all(flushPromises);

      // Verify all data is still accessible
      for (let i = 0; i < 10; i++) {
        const value = await db.get(`concurrent-flush-${i}`, 'key1');
        expect(value).toBe(`value${i}`);
      }
    });
  });
});
