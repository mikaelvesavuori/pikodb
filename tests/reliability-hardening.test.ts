/** biome-ignore-all lint/suspicious/noFocusedTests: Might need to focus on occasion */
import { existsSync } from 'node:fs';
import { mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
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

  describe('Reliability Hardening', () => {
    test('It should persist concurrent writes in call order without a close() rescue', async () => {
      const largeValue = {
        state: 'old',
        payload: 'x'.repeat(2_000_000)
      };

      const firstWrite = db.write('race-order', 'shared', largeValue);
      const secondWrite = db.write('race-order', 'shared', { state: 'new' });

      await Promise.all([firstWrite, secondWrite]);

      const fileContent = JSON.parse(
        await readFile(join(testDir, 'race-order'), 'utf8')
      );
      const record = new Map(fileContent.records).get('shared') as any;

      expect(record.d).toEqual({ state: 'new' });
    });

    test('It should keep same-process instances consistent through shared state', async () => {
      const secondDb = new PikoDB({ databaseDirectory: testDir });
      await secondDb.start();

      await Promise.all([
        db.write('shared-instance', 'a', 1),
        secondDb.write('shared-instance', 'b', 2)
      ]);

      expect(new Map(await db.get('shared-instance'))).toEqual(
        new Map([
          ['a', 1],
          ['b', 2]
        ])
      );

      await secondDb.close();
    });

    test('It should reject a database directory locked by another process', async () => {
      await db.close();
      await writeFile(
        join(testDir, '.pikodb.lock'),
        JSON.stringify({ pid: process.pid })
      );

      const lockedDb = new PikoDB({ databaseDirectory: testDir });
      await expect(lockedDb.start()).rejects.toThrow('already open');
    });

    test('It should not publish failed writes to memory', async () => {
      await mkdir(join(testDir, 'blocked'));
      const consoleSpy = vi
        .spyOn(console, 'error')
        .mockImplementation(() => undefined);

      try {
        const result = await db.write('blocked', 'key1', 'value1');

        expect(result).toBe(false);
        expect(await db.get('blocked', 'key1')).toBeUndefined();
        expect(consoleSpy).not.toHaveBeenCalled();
      } finally {
        consoleSpy.mockRestore();
      }
    });

    test('It should not create tables or files from reads', async () => {
      expect(await db.get('missing-table')).toEqual([]);
      expect(db.listTables()).not.toContain('missing-table');

      await db.close();
      expect(existsSync(join(testDir, 'missing-table'))).toBe(false);
    });

    test('It should isolate stored values from caller mutations', async () => {
      const original = { name: 'Alice', nested: { role: 'admin' } };
      await db.write('isolation', 'user1', original);

      original.name = 'Eve';
      original.nested.role = 'attacker';

      const retrieved = await db.get<any>('isolation', 'user1');
      retrieved.name = 'Mallory';
      retrieved.nested.role = 'mutated';

      expect(await db.get('isolation', 'user1')).toEqual({
        name: 'Alice',
        nested: { role: 'admin' }
      });
    });

    test('It should reject dictionary key collisions without changing memory', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          sensors: { deflate: { sensor: 's' } }
        }
      });

      await compressedDb.start();

      const result = await compressedDb.write(
        'collisions',
        'key1',
        { sensor: 'A', s: 'already-used' },
        undefined,
        'sensors'
      );

      expect(result).toBe(false);
      expect(await compressedDb.get('collisions', 'key1')).toBeUndefined();

      await compressedDb.close();
    });
  });
});
