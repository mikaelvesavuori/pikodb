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

  describe('Durable Writes Configuration', () => {
    test('It should work with durable writes enabled', async () => {
      const durableDb = new PikoDB({
        databaseDirectory: testDir,
        durableWrites: true
      });

      await durableDb.start();

      const testData = { name: 'Alice', age: 30 };
      const result = await durableDb.write('users', 'user1', testData);
      expect(result).toBe(true);

      const retrieved = await durableDb.get('users', 'user1');
      expect(retrieved).toEqual(testData);

      await durableDb.close();
    });

    test('It should persist data correctly with durable writes enabled', async () => {
      const durableDb = new PikoDB({
        databaseDirectory: testDir,
        durableWrites: true
      });

      await durableDb.start();

      // Write multiple records
      await durableDb.write('durable-test', 'key1', 'value1');
      await durableDb.write('durable-test', 'key2', 'value2');
      await durableDb.write('durable-test', 'key3', 'value3');

      await durableDb.close();

      // Create new instance to verify persistence
      const newDb = new PikoDB({
        databaseDirectory: testDir,
        durableWrites: true
      });

      await newDb.start();

      expect(await newDb.get('durable-test', 'key1')).toBe('value1');
      expect(await newDb.get('durable-test', 'key2')).toBe('value2');
      expect(await newDb.get('durable-test', 'key3')).toBe('value3');

      await newDb.close();
    });

    test('It should work with durable writes disabled (default)', async () => {
      const noDurableWritesDb = new PikoDB({
        databaseDirectory: testDir,
        durableWrites: false
      });

      await noDurableWritesDb.start();

      const testData = { name: 'Bob', age: 25 };
      const result = await noDurableWritesDb.write('users', 'user2', testData);
      expect(result).toBe(true);

      const retrieved = await noDurableWritesDb.get('users', 'user2');
      expect(retrieved).toEqual(testData);

      await noDurableWritesDb.close();
    });

    test('It should work with durable writes undefined (default behavior)', async () => {
      const defaultDb = new PikoDB({
        databaseDirectory: testDir
        // durableWrites not specified, should default to false
      });

      await defaultDb.start();

      const testData = { name: 'Charlie', age: 35 };
      const result = await defaultDb.write('users', 'user3', testData);
      expect(result).toBe(true);

      const retrieved = await defaultDb.get('users', 'user3');
      expect(retrieved).toEqual(testData);

      await defaultDb.close();
    });

    test('It should handle durable writes with dictionary compression', async () => {
      const durableWithDictDb = new PikoDB({
        databaseDirectory: testDir,
        durableWrites: true,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              temperature: 't',
              humidity: 'h'
            }
          }
        }
      });

      await durableWithDictDb.start();

      const sensorData = {
        sensor: 'DHT22',
        temperature: 23.5,
        humidity: 65.2
      };

      await durableWithDictDb.write('sensors', 'sensor1', sensorData);

      const retrieved = await durableWithDictDb.get('sensors', 'sensor1');
      expect(retrieved).toEqual(sensorData);

      await durableWithDictDb.close();
    });

    test('It should handle durable writes with expiration', async () => {
      const durableDb = new PikoDB({
        databaseDirectory: testDir,
        durableWrites: true
      });

      await durableDb.start();

      const futureExpiration = Date.now() + 60000; // 1 minute from now
      await durableDb.write(
        'sessions',
        'session1',
        { userId: 'user1' },
        futureExpiration
      );

      const retrieved = await durableDb.get('sessions', 'session1');
      expect(retrieved).toEqual({ userId: 'user1' });

      await durableDb.close();
    });

    test('It should handle batch writes with durable writes enabled', async () => {
      const durableDb = new PikoDB({
        databaseDirectory: testDir,
        durableWrites: true
      });

      await durableDb.start();

      // Batch write
      const writes = [];
      for (let i = 0; i < 10; i++) {
        writes.push(durableDb.write('batch-durable', `key${i}`, `value${i}`));
      }

      await Promise.all(writes);

      // Verify all writes
      for (let i = 0; i < 10; i++) {
        const value = await durableDb.get('batch-durable', `key${i}`);
        expect(value).toBe(`value${i}`);
      }

      await durableDb.close();
    });
  });
});
