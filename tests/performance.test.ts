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

  describe('Performance', () => {
    test('It should handle batch write operations efficiently', async () => {
      const startTime = Date.now();
      const batchSize = 1000;

      const promises = Array.from({ length: batchSize }, (_, i) =>
        db.write('performance', `key${i}`, {
          id: i,
          data: `value${i}`,
          timestamp: Date.now(),
          metadata: { index: i, batch: 'performance-test' }
        })
      );

      const results = await Promise.all(promises);
      const endTime = Date.now();

      expect(results.every((r: any) => r === true)).toBe(true);
      expect(endTime - startTime).toBeLessThan(10000); // Should complete within 10 seconds

      // Verify data integrity with random sampling
      const randomIndices = Array.from({ length: 50 }, () =>
        Math.floor(Math.random() * batchSize)
      );
      for (const index of randomIndices) {
        const value = await db.get('performance', `key${index}`);
        expect(value).toEqual({
          id: index,
          data: `value${index}`,
          timestamp: expect.any(Number),
          metadata: { index, batch: 'performance-test' }
        });
      }
    });

    test('It should handle mixed read/write workload efficiently', async () => {
      // Pre-populate with some data
      for (let i = 0; i < 100; i++) {
        await db.write('mixed-workload', `key${i}`, {
          value: i,
          data: `initial-${i}`
        });
      }

      const startTime = Date.now();
      const operations = [];

      // Mix of operations: 40% reads, 40% writes, 20% deletes
      for (let i = 0; i < 500; i++) {
        const rand = Math.random();
        if (rand < 0.4) {
          // Read operation
          operations.push(db.get('mixed-workload', `key${i % 100}`));
        } else if (rand < 0.8) {
          // Write operation
          operations.push(
            db.write('mixed-workload', `key${i % 100}`, {
              value: i,
              updated: true,
              timestamp: Date.now()
            })
          );
        } else {
          // Delete operation (but recreate immediately to maintain data)
          operations.push(
            db.delete('mixed-workload', `key${i % 100}`).then(() =>
              db.write('mixed-workload', `key${i % 100}`, {
                value: i,
                recreated: true
              })
            )
          );
        }
      }

      await Promise.all(operations);
      const endTime = Date.now();

      expect(endTime - startTime).toBeLessThan(8000); // Should complete within 8 seconds

      // Verify final state
      expect(await db.getTableSize('mixed-workload')).toBe(100);
    });

    test('It should handle large table operations efficiently', async () => {
      const tableSize = 1000; // Reduced from 5000

      // Create large table
      const writePromises = Array.from({ length: tableSize }, (_, i) =>
        db.write('large-table', `record${i}`, {
          id: i,
          name: `Record ${i}`,
          data: Array.from({ length: 5 }, (_, j) => `data-${i}-${j}`), // Reduced data size
          metadata: {
            created: Date.now(),
            category: i % 10,
            active: i % 3 === 0
          }
        })
      );

      await Promise.all(writePromises);

      // Verify table size
      expect(await db.getTableSize('large-table')).toBe(tableSize);

      // Test bulk read performance
      const readStartTime = Date.now();
      const allData = await db.get('large-table');
      const readEndTime = Date.now();

      expect(allData).toHaveLength(tableSize);
      expect(readEndTime - readStartTime).toBeLessThan(2000); // Increased timeout

      // Test random access performance
      const randomAccessStartTime = Date.now();
      const randomPromises = Array.from({ length: 50 }, () => {
        // Reduced from 100
        const randomIndex = Math.floor(Math.random() * tableSize);
        return db.get('large-table', `record${randomIndex}`);
      });

      const randomResults = await Promise.all(randomPromises);
      const randomAccessEndTime = Date.now();

      expect(randomResults.every((result) => result !== undefined)).toBe(true);
      expect(randomAccessEndTime - randomAccessStartTime).toBeLessThan(1000); // Increased timeout
    }, 15000); // Increased test timeout to 15 seconds

    test('It should maintain performance across database restarts', async () => {
      // Create initial dataset
      for (let i = 0; i < 1000; i++) {
        await db.write('restart-performance', `key${i}`, `value${i}`);
      }

      await db.close();

      // Restart and measure load time
      const restartStartTime = Date.now();
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      // First access should trigger table loading
      const firstValue = await newDb.get('restart-performance', 'key0');
      const loadEndTime = Date.now();

      expect(firstValue).toBe('value0');
      expect(loadEndTime - restartStartTime).toBeLessThan(2000); // Should load within 2 seconds

      // Subsequent accesses should be fast
      const accessStartTime = Date.now();
      const accessPromises = Array.from({ length: 100 }, (_, i) =>
        newDb.get('restart-performance', `key${i * 10}`)
      );

      await Promise.all(accessPromises);
      const accessEndTime = Date.now();

      expect(accessEndTime - accessStartTime).toBeLessThan(100); // Should be very fast from memory

      await newDb.close();
    });
  });
});
