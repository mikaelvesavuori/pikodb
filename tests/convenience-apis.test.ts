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

  describe('Convenience APIs', () => {
    test('It should support write options with ttl strings', async () => {
      await db.write('ttl-options', 'key1', 'value1', { ttl: '100ms' });

      expect(await db.get('ttl-options', 'key1')).toBe('value1');
      await new Promise((resolve) => setTimeout(resolve, 180));
      expect(await db.get('ttl-options', 'key1')).toBeUndefined();
    });

    test('It should support writeMany, deleteMany, keys, values, and entries', async () => {
      await db.writeMany('bulk', [
        { key: 'a', value: 1 },
        { key: 'b', value: 2 },
        { key: 'c', value: 3 }
      ]);

      expect(await db.keys('bulk')).toEqual(['a', 'b', 'c']);
      expect(await db.values('bulk')).toEqual([1, 2, 3]);
      expect(await db.entries('bulk')).toEqual([
        ['a', 1],
        ['b', 2],
        ['c', 3]
      ]);

      expect(await db.deleteMany('bulk', ['a', 'c'])).toBe(2);
      expect(await db.entries('bulk')).toEqual([['b', 2]]);
    });

    test('It should support atomic update and compare-and-swap', async () => {
      await db.write('atomic-api', 'counter', { value: 1 });

      await db.update<any>('atomic-api', 'counter', (current) => ({
        value: current.value + 1
      }));

      expect(await db.get('atomic-api', 'counter')).toEqual({ value: 2 });
      expect(
        await db.compareAndSwap(
          'atomic-api',
          'counter',
          { value: 1 },
          { value: 3 }
        )
      ).toBe(false);
      expect(
        await db.compareAndSwap(
          'atomic-api',
          'counter',
          { value: 2 },
          { value: 3 }
        )
      ).toBe(true);
      expect((await db.getRecord<any>('atomic-api', 'counter'))?.version).toBe(
        3
      );
    });

    test('It should support typed table helpers and async iteration', async () => {
      const users = db.table<{ name: string }>('typed-users');

      await users.write('u1', { name: 'Alice' });
      await users.write('u2', { name: 'Bob' });

      const iterated: [string, { name: string }][] = [];
      for await (const entry of users) iterated.push(entry);

      expect(await users.has('u1')).toBe(true);
      expect(await users.size()).toBe(2);
      expect(iterated).toEqual([
        ['u1', { name: 'Alice' }],
        ['u2', { name: 'Bob' }]
      ]);
    });

    test('It should export, import, and report stats', async () => {
      await db.writeMany('exported', [
        { key: 'a', value: { value: 1 } },
        { key: 'b', value: { value: 2 } }
      ]);

      const exported = await db.exportData();
      const importedDb = new PikoDB({
        databaseDirectory: join(testDir, 'imported')
      });

      await importedDb.importData(exported);

      expect(await importedDb.get('exported')).toEqual([
        ['a', { value: 1 }],
        ['b', { value: 2 }]
      ]);
      expect(await importedDb.stats()).toEqual({
        tables: 1,
        records: 2,
        dictionaries: 0
      });

      await importedDb.close();
    });
  });
});
