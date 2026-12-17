/** biome-ignore-all lint/suspicious/noFocusedTests: Might need to focus on occasion */
import { existsSync } from 'node:fs';
import { readFile, rm } from 'node:fs/promises';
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

  describe('Writing Data', () => {
    test('It should write simple key-value data', async () => {
      const result = await db.write('users', 'user1', {
        name: 'John',
        age: 30
      });

      expect(result).toBe(true);
      expect(await db.get('users', 'user1')).toEqual({ name: 'John', age: 30 });
    });

    test('It should write different data types', async () => {
      await db.write('types', 'string', 'hello world');
      await db.write('types', 'number', 42);
      await db.write('types', 'boolean', true);
      await db.write('types', 'array', [1, 2, 3]);
      await db.write('types', 'object', { nested: { value: 'test' } });
      await db.write('types', 'null', null);

      expect(await db.get('types', 'string')).toBe('hello world');
      expect(await db.get('types', 'number')).toBe(42);
      expect(await db.get('types', 'boolean')).toBe(true);
      expect(await db.get('types', 'array')).toEqual([1, 2, 3]);
      expect(await db.get('types', 'object')).toEqual({
        nested: { value: 'test' }
      });
      expect(await db.get('types', 'null')).toBe(null);
    });

    test('It should handle complex nested objects', async () => {
      const complexObject = {
        user: {
          id: 123,
          profile: {
            name: 'John Doe',
            settings: {
              theme: 'dark',
              notifications: {
                email: true,
                push: false,
                sms: null
              }
            }
          }
        },
        metadata: {
          created: new Date('2024-01-01').toISOString(),
          tags: ['user', 'premium', 'active'],
          scores: [95, 87, 92]
        }
      };

      const result = await db.write('complex', 'user123', complexObject);
      expect(result).toBe(true);

      const retrieved = await db.get('complex', 'user123');
      expect(retrieved).toEqual(complexObject);
    });

    test('It should handle version control on updates', async () => {
      await db.write('versions', 'key1', 'value1');
      await db.write('versions', 'key1', 'value2');
      await db.write('versions', 'key1', 'value3');

      const finalValue = await db.get('versions', 'key1');
      expect(finalValue).toBe('value3');
    });

    test('It should persist data to disk immediately', async () => {
      await db.write('persist-test', 'key1', 'value1');

      const filePath = join(testDir, 'persist-test');
      expect(existsSync(filePath)).toBe(true);

      const fileContent = await readFile(filePath, 'utf8');
      expect(fileContent).toContain('key1');
      expect(fileContent).toContain('value1');
    });

    test('It should handle concurrent writes to same table', async () => {
      const promises = Array.from({ length: 100 }, (_, i) =>
        db.write('concurrent', `key${i}`, `value${i}`)
      );

      const results = await Promise.all(promises);
      expect(results.every((r: any) => r === true)).toBe(true);

      // Verify all data was written correctly
      for (let i = 0; i < 100; i++) {
        const value = await db.get('concurrent', `key${i}`);
        expect(value).toBe(`value${i}`);
      }
    });

    test('It should handle concurrent writes to different tables', async () => {
      const promises = Array.from({ length: 50 }, (_, i) =>
        db.write(`table${i}`, 'key1', `value${i}`)
      );

      const results = await Promise.all(promises);
      expect(results.every((r: any) => r === true)).toBe(true);

      // Verify all tables were created correctly
      for (let i = 0; i < 50; i++) {
        const value = await db.get(`table${i}`, 'key1');
        expect(value).toBe(`value${i}`);
      }
    });

    test('It should handle large data objects', async () => {
      const largeObject = {
        id: 'large-object',
        data: 'x'.repeat(100000), // 100KB string
        nested: {
          array: Array.from({ length: 1000 }, (_, i) => ({
            id: i,
            value: `item-${i}`,
            data: 'y'.repeat(100)
          }))
        },
        metadata: {
          size: 100000,
          created: new Date().toISOString(),
          tags: Array.from({ length: 50 }, (_, i) => `tag-${i}`)
        }
      };

      const result = await db.write('large-data', 'big-object', largeObject);
      expect(result).toBe(true);

      const retrieved = await db.get('large-data', 'big-object');
      expect(retrieved).toEqual(largeObject);
    });

    test('It should handle empty values', async () => {
      await db.write('empty-values', 'empty-string', '');
      await db.write('empty-values', 'empty-array', []);
      await db.write('empty-values', 'empty-object', {});

      expect(await db.get('empty-values', 'empty-string')).toBe('');
      expect(await db.get('empty-values', 'empty-array')).toEqual([]);
      expect(await db.get('empty-values', 'empty-object')).toEqual({});
    });

    test('It should handle special characters in keys and values', async () => {
      const specialKey = 'key-with-üñíçødé-🚀-chars';
      const specialValue = {
        text: 'héllø wørld 🌍',
        emoji: '🎉🎊✨🌟💫',
        symbols: '!@#$%^&*()_+-=[]{}|;:,.<>?',
        unicode: 'αβγδε 中文 русский עברית العربية'
      };

      const result = await db.write('special-chars', specialKey, specialValue);
      expect(result).toBe(true);

      const retrieved = await db.get('special-chars', specialKey);
      expect(retrieved).toEqual(specialValue);
    });
  });
});
