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

  describe('Initialization', () => {
    test('It should create database directory', () => {
      expect(existsSync(testDir)).toBe(true);
    });

    test('It should start with empty database', async () => {
      const tables = db.listTables();
      expect(tables).toEqual([]);
    });

    test('It should load existing tables on startup', async () => {
      // Write data with first db instance
      await db.write('existing-table', 'key1', 'value1');
      await db.close();

      // Create new db instance and verify it loads existing data
      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      const result = await newDb.get('existing-table', 'key1');
      expect(result).toBe('value1');

      await newDb.close();
    });

    test('It should handle directory with existing non-table files', async () => {
      // Create some non-table files
      await writeFile(join(testDir, 'not-a-table.txt'), 'some content', 'utf8');
      await writeFile(join(testDir, '.hidden-file'), 'hidden content', 'utf8');
      await writeFile(join(testDir, 'temp-file.tmp'), 'temp content', 'utf8');

      const newDb = new PikoDB({ databaseDirectory: testDir });
      await newDb.start();

      const tables = newDb.listTables();
      expect(tables).not.toContain('not-a-table.txt');
      expect(tables).not.toContain('.hidden-file');
      expect(tables).not.toContain('temp-file.tmp');

      await newDb.close();
    });
  });
});
