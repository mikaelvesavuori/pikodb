/** biome-ignore-all lint/suspicious/noFocusedTests: Might need to focus on occasion */
import { existsSync } from 'node:fs';
import { mkdir, readFile, rm } from 'node:fs/promises';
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

  describe('Group Commit', () => {
    test('It should coalesce concurrent writes into one visible disk state without close()', async () => {
      const promises = Array.from({ length: 50 }, (_, i) =>
        db.write('coalesced', `key${i}`, `value${i}`)
      );

      const results = await Promise.all(promises);
      expect(results.every((r: any) => r === true)).toBe(true);

      // Every write has resolved, so the coalesced commit must already be
      // fully durable without a flush() or close() rescue.
      const fileContent = JSON.parse(
        await readFile(join(testDir, 'coalesced'), 'utf8')
      );
      const records = new Map(fileContent.records);
      expect(records.size).toBe(50);
      expect((records.get('key42') as any).d).toBe('value42');
    });

    test('It should rollback memory and reject writes when a commit fails', async () => {
      await db.write('rollback', 'keep', 'kept');
      expect(existsSync(join(testDir, 'rollback'))).toBe(true);

      // Block the table file with a directory to force the commit to fail.
      await rm(join(testDir, 'rollback'));
      await mkdir(join(testDir, 'rollback'));

      const result = await db.write('rollback', 'lost', 'gone');
      expect(result).toBe(false);

      // The failed write must not be published, and the pre-batch state kept.
      expect(await db.get('rollback', 'lost')).toBeUndefined();
      expect(await db.get('rollback', 'keep')).toBe('kept');

      // Unblocking restores writability without data loss.
      await rm(join(testDir, 'rollback'), { recursive: true, force: true });
      expect(await db.write('rollback', 'fresh', 'value')).toBe(true);
      expect(await db.get('rollback', 'fresh')).toBe('value');
      expect(await db.get('rollback', 'keep')).toBe('kept');
    });

    test('It should defer disk commits when commitDelay is set', async () => {
      const deferredDb = new PikoDB({
        databaseDirectory: join(testDir, 'deferred'),
        commitDelay: 5000
      });
      await deferredDb.start();

      const result = await deferredDb.write('deferred-table', 'key1', 'value1');
      expect(result).toBe(true);

      // Readable from memory immediately...
      expect(await deferredDb.get('deferred-table', 'key1')).toBe('value1');
      // ...but not yet durable.
      expect(existsSync(join(testDir, 'deferred', 'deferred-table'))).toBe(
        false
      );

      // flush() forces the pending batch to disk ahead of the timer.
      await deferredDb.flush();
      expect(existsSync(join(testDir, 'deferred', 'deferred-table'))).toBe(
        true
      );

      await deferredDb.close();
    });

    test('It should flush deferred writes automatically after the commit delay', async () => {
      const deferredDb = new PikoDB({
        databaseDirectory: testDir,
        commitDelay: 25
      });
      await deferredDb.start();

      const filePath = join(testDir, 'auto-flush-table');
      await deferredDb.write('auto-flush-table', 'key1', 'value1');
      expect(existsSync(filePath)).toBe(false);

      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(existsSync(filePath)).toBe(true);

      const reopened = new PikoDB({ databaseDirectory: testDir });
      await reopened.start();
      expect(await reopened.get('auto-flush-table', 'key1')).toBe('value1');
      await reopened.close();

      await deferredDb.close();
    });

    test('It should persist deferred writes on close()', async () => {
      const deferredDb = new PikoDB({
        databaseDirectory: join(testDir, 'deferred-close'),
        commitDelay: 60000
      });
      await deferredDb.start();

      await deferredDb.write('close-persist', 'key1', 'value1');
      expect(existsSync(join(testDir, 'deferred-close', 'close-persist'))).toBe(
        false
      );

      await deferredDb.close();
      expect(existsSync(join(testDir, 'deferred-close', 'close-persist'))).toBe(
        true
      );

      const reopened = new PikoDB({
        databaseDirectory: join(testDir, 'deferred-close')
      });
      await reopened.start();
      expect(await reopened.get('close-persist', 'key1')).toBe('value1');
      await reopened.close();
    });

    test('It should commit a durable write immediately in deferred mode', async () => {
      const deferredDb = new PikoDB({
        databaseDirectory: join(testDir, 'durable-option'),
        commitDelay: 60000
      });
      await deferredDb.start();

      const result = await deferredDb.write('durable-table', 'key1', 'value1', {
        durable: true
      });

      expect(result).toBe(true);
      expect(existsSync(join(testDir, 'durable-option', 'durable-table'))).toBe(
        true
      );

      await deferredDb.close();
    });

    test('It should keep concurrent deferred writes consistent after a forced flush', async () => {
      const deferredDb = new PikoDB({
        databaseDirectory: join(testDir, 'deferred-concurrent'),
        commitDelay: 60000
      });
      await deferredDb.start();

      const promises = Array.from({ length: 100 }, (_, i) =>
        deferredDb.write('burst', `key${i}`, `value${i}`)
      );
      const results = await Promise.all(promises);
      expect(results.every((r: any) => r === true)).toBe(true);

      await deferredDb.flush();

      const fileContent = JSON.parse(
        await readFile(join(testDir, 'deferred-concurrent', 'burst'), 'utf8')
      );
      expect(new Map(fileContent.records).size).toBe(100);
      expect((new Map(fileContent.records).get('key99') as any).d).toBe(
        'value99'
      );

      await deferredDb.close();
    });

    test('It should flush lazy expiry cleanups in deferred mode', async () => {
      const deferredDb = new PikoDB({
        databaseDirectory: testDir,
        commitDelay: 25
      });
      await deferredDb.start();

      const filePath = join(testDir, 'deferred-gc');
      const pastTime = Date.now() - 1000;
      await deferredDb.write(
        'deferred-gc',
        'expired-key',
        'expired-value',
        pastTime
      );

      // Let the write batch flush; expired records persist until swept.
      await new Promise((resolve) => setTimeout(resolve, 150));
      expect(await readFile(filePath, 'utf8')).toContain('expired-key');

      // A read sweeps the record in memory; the sweep itself must be
      // flushed by the debounce timer without any further write.
      expect(
        await deferredDb.get('deferred-gc', 'expired-key')
      ).toBeUndefined();

      await new Promise((resolve) => setTimeout(resolve, 150));
      const contentAfter = await readFile(filePath, 'utf8');
      expect(contentAfter).not.toContain('expired-key');

      await deferredDb.close();
    });

    test('It should reject invalid commitDelay values', async () => {
      expect(
        () => new PikoDB({ databaseDirectory: testDir, commitDelay: -1 as any })
      ).toThrow('commitDelay must be a non-negative number of milliseconds');
    });
  });
});
