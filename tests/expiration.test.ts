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

  describe('Expiration Features', () => {
    test('It should write data with expiration timestamp', async () => {
      const futureTime = Date.now() + 3600000; // 1 hour from now
      const result = await db.write(
        'expiration-test',
        'key1',
        'value1',
        futureTime
      );

      expect(result).toBe(true);
      expect(await db.get('expiration-test', 'key1')).toBe('value1');
    });

    test('It should write data without expiration (permanent)', async () => {
      const result = await db.write(
        'expiration-test',
        'permanent',
        'permanent-value'
      );

      expect(result).toBe(true);
      expect(await db.get('expiration-test', 'permanent')).toBe(
        'permanent-value'
      );
    });

    test('It should return undefined for expired records', async () => {
      const pastTime = Date.now() - 1000; // 1 second ago
      await db.write(
        'expiration-test',
        'expired-key',
        'expired-value',
        pastTime
      );

      const result = await db.get('expiration-test', 'expired-key');
      expect(result).toBeUndefined();
    });

    test('It should automatically clean up expired records on read', async () => {
      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      await db.write('cleanup-test', 'expired1', 'value1', pastTime);
      await db.write('cleanup-test', 'expired2', 'value2', pastTime);
      await db.write('cleanup-test', 'valid', 'valid-value', futureTime);

      // Reading should trigger cleanup
      const result = await db.get('cleanup-test', 'expired1');
      expect(result).toBeUndefined();

      // Reading all values should only return non-expired ones
      const allResults = await db.get('cleanup-test');
      expect(allResults).toHaveLength(1);
      expect(allResults[0]).toEqual(['valid', 'valid-value']);
    });

    test('It should only count non-expired records in table size', async () => {
      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      await db.write('size-test', 'expired1', 'value1', pastTime);
      await db.write('size-test', 'expired2', 'value2', pastTime);
      await db.write('size-test', 'valid1', 'value3', futureTime);
      await db.write('size-test', 'valid2', 'value4'); // no expiration

      const size = await db.getTableSize('size-test');
      expect(size).toBe(2); // Only non-expired records
    });

    test('It should handle records expiring exactly at current time', async () => {
      const exactTime = Date.now();
      await db.write('exact-time-test', 'key1', 'value1', exactTime);

      // Small delay to ensure we're past the expiration time
      await new Promise((resolve) => setTimeout(resolve, 10));

      const result = await db.get('exact-time-test', 'key1');
      expect(result).toBeUndefined();
    });

    test('It should persist expiration data across restarts', async () => {
      const futureTime = Date.now() + 3600000;
      const pastTime = Date.now() - 1000;

      await db.write(
        'persist-expiration',
        'future-key',
        'future-value',
        futureTime
      );
      await db.write('persist-expiration', 'past-key', 'past-value', pastTime);
      await db.close();

      // Restart database
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      expect(await newDb.get('persist-expiration', 'future-key')).toBe(
        'future-value'
      );
      expect(await newDb.get('persist-expiration', 'past-key')).toBeUndefined();

      await newDb.close();
    });

    test('It should handle manual cleanup of expired records', async () => {
      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      await db.write('manual-cleanup', 'expired1', 'value1', pastTime);
      await db.write('manual-cleanup', 'expired2', 'value2', pastTime);
      await db.write('manual-cleanup', 'expired3', 'value3', pastTime);
      await db.write('manual-cleanup', 'valid', 'valid-value', futureTime);

      const cleanedCount = await db.cleanupExpired('manual-cleanup');
      expect(cleanedCount).toBe(3);

      // Verify cleanup
      const allResults = await db.get('manual-cleanup');
      expect(allResults).toHaveLength(1);
      expect(allResults[0]).toEqual(['valid', 'valid-value']);
    });

    test('It should handle cleanup of all tables', async () => {
      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      // Add expired records to multiple tables
      await db.write('table1', 'expired', 'value1', pastTime);
      await db.write('table1', 'valid', 'value1', futureTime);
      await db.write('table2', 'expired1', 'value2', pastTime);
      await db.write('table2', 'expired2', 'value2', pastTime);
      await db.write('table3', 'valid', 'value3', futureTime);

      const totalCleaned = await db.cleanupAllExpired();
      expect(totalCleaned).toBe(3);

      // Verify results
      expect(await db.getTableSize('table1')).toBe(1);
      expect(await db.getTableSize('table2')).toBe(0);
      expect(await db.getTableSize('table3')).toBe(1);
    });

    test('It should handle cleanup on non-existent tables', async () => {
      const cleanedCount = await db.cleanupExpired('non-existent-table');
      expect(cleanedCount).toBe(0);
    });

    test('It should handle cleanup when no expired records exist', async () => {
      const futureTime = Date.now() + 3600000;

      await db.write('no-expired', 'key1', 'value1', futureTime);
      await db.write('no-expired', 'key2', 'value2'); // no expiration

      const cleanedCount = await db.cleanupExpired('no-expired');
      expect(cleanedCount).toBe(0);

      expect(await db.getTableSize('no-expired')).toBe(2);
    });

    test('It should handle mixed expiration scenarios during concurrent operations', async () => {
      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      // Create mixed data
      const writePromises = [];
      for (let i = 0; i < 50; i++) {
        const expiration = i % 2 === 0 ? pastTime : futureTime;
        writePromises.push(
          db.write('concurrent-expiration', `key${i}`, `value${i}`, expiration)
        );
      }

      await Promise.all(writePromises);

      // Concurrent reads should handle expiration correctly
      const readPromises = Array.from({ length: 50 }, (_, i) =>
        db.get('concurrent-expiration', `key${i}`)
      );

      const results = await Promise.all(readPromises);

      // Even indices should be undefined (expired), odd indices should have values
      results.forEach((result: any, index: any) => {
        if (index % 2 === 0) {
          expect(result).toBeUndefined(); // expired
        } else {
          expect(result).toBe(`value${index}`); // valid
        }
      });

      // Final table size should only count non-expired records
      expect(await db.getTableSize('concurrent-expiration')).toBe(25);
    });

    test('It should handle updating expiration on existing keys', async () => {
      const shortExpiration = Date.now() + 1000; // 1 second
      const longExpiration = Date.now() + 3600000; // 1 hour

      // Write with short expiration
      await db.write('update-expiration', 'key1', 'value1', shortExpiration);
      expect(await db.get('update-expiration', 'key1')).toBe('value1');

      // Update with longer expiration before it expires
      await db.write(
        'update-expiration',
        'key1',
        'updated-value',
        longExpiration
      );

      // Wait for original expiration time to pass
      await new Promise((resolve) => setTimeout(resolve, 1100));

      // Should still be valid due to updated expiration
      expect(await db.get('update-expiration', 'key1')).toBe('updated-value');
    });

    test('It should handle very large expiration timestamps', async () => {
      const farFuture = Date.now() + 1000 * 60 * 60 * 24 * 365 * 10; // 10 years

      const result = await db.write('far-future', 'key1', 'value1', farFuture);
      expect(result).toBe(true);
      expect(await db.get('far-future', 'key1')).toBe('value1');
    });

    test('It should handle cleanup during delete operations', async () => {
      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      await db.write('delete-cleanup', 'expired', 'expired-value', pastTime);
      await db.write('delete-cleanup', 'valid', 'valid-value', futureTime);

      // Deleting a valid key should work normally
      expect(await db.delete('delete-cleanup', 'valid')).toBe(true);

      // Trying to delete an expired key should return false (not found)
      expect(await db.delete('delete-cleanup', 'expired')).toBe(false);

      expect(await db.getTableSize('delete-cleanup')).toBe(0);
    });

    test('It should maintain performance with many expired records', async () => {
      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      // Create many expired and some valid records
      const writePromises = [];
      for (let i = 0; i < 1000; i++) {
        const expiration = i < 950 ? pastTime : futureTime; // 950 expired, 50 valid
        writePromises.push(
          db.write('performance-expiration', `key${i}`, `value${i}`, expiration)
        );
      }

      await Promise.all(writePromises);

      const startTime = Date.now();
      const size = await db.getTableSize('performance-expiration');
      const endTime = Date.now();

      expect(size).toBe(50); // Only valid records
      expect(endTime - startTime).toBeLessThan(2000); // Should complete within 2 seconds
    });
  });
});
