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

  describe('Atomic Operations', () => {
    test('It should ensure write operations are atomic', async () => {
      const largeValue = {
        step1: 'completed',
        step2: 'completed',
        step3: 'completed',
        largeData: 'x'.repeat(10000)
      };

      // Start write and read concurrently
      const promises = [
        db.write('atomic-test', 'key1', largeValue),
        db.get('atomic-test', 'key1')
      ];

      const [writeResult, readResult] = await Promise.all(promises);

      expect(writeResult).toBe(true);

      // Read should either get undefined (before write) or complete object (after write)
      if (readResult !== undefined) {
        expect(readResult).toEqual(largeValue);
      }
    });

    test('It should ensure delete operations are atomic', async () => {
      await db.write('atomic-delete', 'key1', { data: 'to-be-deleted' });

      // Concurrent delete and read
      const promises = [
        db.delete('atomic-delete', 'key1'),
        db.get('atomic-delete', 'key1')
      ];

      const [deleteResult, readResult] = await Promise.all(promises);

      expect(deleteResult).toBe(true);

      // Should either read the value (before delete) or undefined (after delete)
      if (readResult !== undefined) {
        expect(readResult).toEqual({ data: 'to-be-deleted' });
      }
    });

    test('It should maintain consistency during concurrent modifications', async () => {
      await db.write('consistency-test', 'counter', { value: 0 });

      // Simulate concurrent increments (this will likely result in race conditions,
      // but the database should remain consistent)
      const incrementPromises = Array.from({ length: 100 }, async () => {
        const current = await db.get('consistency-test', 'counter');
        if (current) {
          await db.write('consistency-test', 'counter', {
            value: current.value + 1
          });
        }
      });

      await Promise.all(incrementPromises);

      // Final value should be valid (though not necessarily 100 due to race conditions)
      const final = await db.get('consistency-test', 'counter');
      expect(final).toHaveProperty('value');
      expect(typeof final.value).toBe('number');
      expect(final.value).toBeGreaterThan(0);
      expect(final.value).toBeLessThanOrEqual(100);
    });
  });
});
