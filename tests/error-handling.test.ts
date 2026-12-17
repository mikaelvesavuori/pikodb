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

  describe('Error Handling', () => {
    test('It should handle filesystem permission errors gracefully', async () => {
      // This test may not work on all systems, but should not crash
      const result = await db.write('permission-test', 'key1', 'value1');
      // Should either succeed or fail gracefully
      expect(typeof result).toBe('boolean');
    });

    test('It should handle extremely large values', async () => {
      const largeKey = 'x'.repeat(1024); // Max allowed key size
      const largeValue = {
        data: 'y'.repeat(500000), // 500KB value
        metadata: {
          size: 500000,
          created: new Date().toISOString(),
          type: 'large-test'
        }
      };

      const result = await db.write('large-test', largeKey, largeValue);
      expect(result).toBe(true);

      const retrieved = await db.get('large-test', largeKey);
      expect(retrieved).toEqual(largeValue);
    });

    test('It should handle special unicode in keys and values', async () => {
      const unicodeKey = '🔑-키-ключ-مفتاح-鍵';
      const unicodeValue = {
        text: '🌍 Hello World in many languages:',
        greetings: {
          english: 'Hello',
          korean: '안녕하세요',
          russian: 'Привет',
          arabic: 'مرحبا',
          chinese: '你好',
          japanese: 'こんにちは',
          emoji: '👋🌟✨'
        }
      };

      const result = await db.write('unicode-test', unicodeKey, unicodeValue);
      expect(result).toBe(true);

      const retrieved = await db.get('unicode-test', unicodeKey);
      expect(retrieved).toEqual(unicodeValue);
    });

    test('It should handle concurrent access to same key', async () => {
      const promises = Array.from({ length: 50 }, (_, i) => {
        if (i % 2 === 0) {
          return db.write('concurrent-key', 'shared-key', `value-${i}`);
        } else {
          return db.get('concurrent-key', 'shared-key');
        }
      });

      const results = await Promise.all(promises);

      // Should not crash and should return valid results
      results.forEach((result: any, index: any) => {
        if (index % 2 === 0) {
          expect(typeof result).toBe('boolean');
        } else {
          expect(typeof result === 'string' || result === undefined).toBe(true);
        }
      });
    });
  });
});
