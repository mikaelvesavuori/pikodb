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

  describe('Table Management', () => {
    test('It should get table size', async () => {
      expect(await db.getTableSize('empty-table')).toBe(0);

      await db.write('size-test', 'key1', 'value1');
      expect(await db.getTableSize('size-test')).toBe(1);

      await db.write('size-test', 'key2', 'value2');
      expect(await db.getTableSize('size-test')).toBe(2);

      await db.delete('size-test', 'key1');
      expect(await db.getTableSize('size-test')).toBe(1);
    });

    test('It should list all tables', async () => {
      await db.write('table1', 'key1', 'value1');
      await db.write('table2', 'key1', 'value1');
      await db.write('table3', 'key1', 'value1');

      const tables = db.listTables();
      expect(tables).toContain('table1');
      expect(tables).toContain('table2');
      expect(tables).toContain('table3');
      expect(tables).toHaveLength(3);
    });

    test('It should delete entire table', async () => {
      await db.write('table-to-delete', 'key1', 'value1');
      await db.write('table-to-delete', 'key2', 'value2');

      expect(await db.getTableSize('table-to-delete')).toBe(2);

      const result = await db.deleteTable('table-to-delete');
      expect(result).toBe(true);

      expect(await db.getTableSize('table-to-delete')).toBe(0);
      const data = await db.get('table-to-delete');
      expect(data).toEqual([]);

      // Verify file was deleted
      const filePath = join(testDir, 'table-to-delete');
      expect(existsSync(filePath)).toBe(false);
    });

    test('It should handle deleting non-existent table', async () => {
      const result = await db.deleteTable('non-existent');
      expect(result).toBe(true); // Should succeed gracefully
    });

    test('It should handle concurrent table operations', async () => {
      const operations = [];

      // Create tables concurrently
      for (let i = 0; i < 20; i++) {
        operations.push(db.write(`concurrent-table-${i}`, 'key1', `value${i}`));
      }

      await Promise.all(operations);

      // Verify all tables were created
      const tables = db.listTables();
      expect(tables).toHaveLength(20);

      // Get sizes concurrently
      const sizePromises = Array.from({ length: 20 }, (_, i) =>
        db.getTableSize(`concurrent-table-${i}`)
      );

      const sizes = await Promise.all(sizePromises);
      expect(sizes.every((size: any) => size === 1)).toBe(true);
    });

    test('It should handle table name edge cases', async () => {
      // These should work
      await db.write('123-numeric-start', 'key1', 'value1');
      await db.write('table_with_underscores', 'key1', 'value1');
      await db.write('table-with-hyphens', 'key1', 'value1');
      await db.write('UPPERCASE', 'key1', 'value1');

      const tables = db.listTables();
      expect(tables).toContain('123-numeric-start');
      expect(tables).toContain('table_with_underscores');
      expect(tables).toContain('table-with-hyphens');
      expect(tables).toContain('UPPERCASE');
    });
  });
});
