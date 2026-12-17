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

  describe('Dictionary Compression', () => {
    test('It should compress and decompress data with deflate mapping', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              identity: 'i',
              temperature: 't',
              timestamp: 'ts',
              metadata: 'm'
            }
          }
        }
      });

      await compressedDb.start();

      const testData = {
        sensor: 'sensor-001',
        identity: 'device-123',
        temperature: 23.5,
        metadata: {
          location: 'room-42',
          status: 'active'
        }
      };

      await compressedDb.write('metrics', 'reading1', testData);

      // Should be able to read back the original data structure
      const retrieved = await compressedDb.get('metrics', 'reading1');
      expect(retrieved).toEqual(testData);

      await compressedDb.close();
    });

    test('It should compress and decompress data with inflate mapping', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            inflate: {
              s: 'sensor',
              i: 'identity',
              t: 'temperature',
              ts: 'timestamp',
              m: 'metadata'
            }
          }
        }
      });

      await compressedDb.start();

      const testData = {
        sensor: 'sensor-001',
        identity: 'device-123',
        temperature: 23.5
      };

      await compressedDb.write('metrics', 'reading1', testData);

      const retrieved = await compressedDb.get('metrics', 'reading1');
      expect(retrieved).toEqual(testData);

      await compressedDb.close();
    });

    test('It should compress metadata fields (version, timestamp, expiration)', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              value: 'v',
              version: 'ver',
              timestamp: 'ts',
              expiration: 'exp'
            }
          }
        }
      });

      await compressedDb.start();

      const futureTime = Date.now() + 3600000;
      await compressedDb.write('test', 'key1', { data: 'test' }, futureTime);

      // Verify data is still accessible after compression
      const retrieved = await compressedDb.get('test', 'key1');
      expect(retrieved).toEqual({ data: 'test' });

      // Verify the compressed file is smaller
      const filePath = join(testDir, 'test');
      const fileContent = await readFile(filePath, 'utf8');
      expect(fileContent).toContain('v'); // Compressed 'version'
      expect(fileContent).toContain('t'); // Compressed 'timestamp'
      expect(fileContent).toContain('x'); // Compressed 'expiration'
      expect(fileContent).not.toContain('version'); // Original should not exist
      expect(fileContent).not.toContain('timestamp');
      expect(fileContent).not.toContain('expiration');

      await compressedDb.close();
    });

    test('It should reduce file size with compression', async () => {
      const testData = {
        sensor: 'sensor-001',
        identity: 'device-123',
        temperature: 23.5,
        humidity: 65.2,
        pressure: 1013.25,
        timestamp: Date.now(),
        metadata: {
          location: 'warehouse-section-A',
          deviceType: 'environmental-monitor',
          calibrationDate: '2024-01-01'
        }
      };

      // Write without compression
      const uncompressedDir = join(
        testDir,
        `uncompressed-${Math.random().toString(36).substring(7)}`
      );
      const uncompressedDb = new PikoDB({
        databaseDirectory: uncompressedDir
      });
      await uncompressedDb.start();
      await uncompressedDb.write('metrics', 'reading1', testData);
      await uncompressedDb.close();

      const uncompressedPath = join(uncompressedDir, 'metrics');
      const uncompressedContent = await readFile(uncompressedPath, 'utf8');
      const uncompressedSize = uncompressedContent.length;

      // Write with compression
      const compressedDir = join(
        testDir,
        `compressed-${Math.random().toString(36).substring(7)}`
      );
      const compressedDb = new PikoDB({
        databaseDirectory: compressedDir,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              identity: 'i',
              temperature: 't',
              humidity: 'h',
              pressure: 'p',
              timestamp: 'ts',
              metadata: 'm',
              location: 'l',
              deviceType: 'd',
              calibrationDate: 'c',
              version: 'v',
              expiration: 'e'
            }
          }
        }
      });
      await compressedDb.start();
      await compressedDb.write(
        'metrics',
        'reading1',
        testData,
        undefined,
        'testDict'
      );
      await compressedDb.close();

      const compressedPath = join(compressedDir, 'metrics');
      const compressedContent = await readFile(compressedPath, 'utf8');
      const compressedSize = compressedContent.length;

      // Compressed should be smaller
      expect(compressedSize).toBeLessThan(uncompressedSize);
    });

    test('It should handle nested objects with compression', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              user: 'u',
              profile: 'p',
              settings: 's',
              notifications: 'n',
              email: 'e',
              push: 'pu',
              theme: 't'
            }
          }
        }
      });

      await compressedDb.start();

      const complexData = {
        user: {
          profile: {
            settings: {
              notifications: {
                email: true,
                push: false
              },
              theme: 'dark'
            }
          }
        }
      };

      await compressedDb.write('users', 'user1', complexData);

      const retrieved = await compressedDb.get('users', 'user1');
      expect(retrieved).toEqual(complexData);

      await compressedDb.close();
    });

    test('It should handle arrays with compression', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              readings: 'r',
              temperature: 't',
              timestamp: 'ts'
            }
          }
        }
      });

      await compressedDb.start();

      const arrayData = {
        sensor: 'sensor-001',
        readings: [
          { temperature: 23.5, timestamp: Date.now() },
          { temperature: 24.1, timestamp: Date.now() },
          { temperature: 23.8, timestamp: Date.now() }
        ]
      };

      await compressedDb.write('sensors', 'sensor1', arrayData);

      const retrieved = await compressedDb.get('sensors', 'sensor1');
      expect(retrieved).toEqual(arrayData);

      await compressedDb.close();
    });

    test('It should persist compressed data across restarts', async () => {
      const dictionaries = {
        testDict: {
          deflate: {
            sensor: 's',
            identity: 'i',
            temperature: 't'
          }
        }
      };

      // First session with compression
      const db1 = new PikoDB({
        databaseDirectory: testDir,
        dictionaries
      });
      await db1.start();

      const testData = {
        sensor: 'sensor-001',
        identity: 'device-123',
        temperature: 23.5
      };

      await db1.write('metrics', 'reading1', testData);
      await db1.close();

      // Second session with same compression
      const db2 = new PikoDB({
        databaseDirectory: testDir,
        dictionaries
      });
      await db2.start();

      const retrieved = await db2.get('metrics', 'reading1');
      expect(retrieved).toEqual(testData);

      await db2.close();
    });

    test('It should handle keys not in dictionary gracefully', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              temperature: 't'
            }
          }
        }
      });

      await compressedDb.start();

      const testData = {
        sensor: 'sensor-001',
        temperature: 23.5,
        unmappedKey: 'this-key-is-not-in-dictionary',
        anotherUnmapped: { nested: 'value' }
      };

      await compressedDb.write('metrics', 'reading1', testData);

      // Should still work, unmapped keys stay as-is
      const retrieved = await compressedDb.get('metrics', 'reading1');
      expect(retrieved).toEqual(testData);

      await compressedDb.close();
    });

    test('It should handle null values and reject undefined values with compression', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              nullField: 'n',
              undefinedField: 'u',
              normalField: 'nf'
            }
          }
        }
      });

      await compressedDb.start();

      const testData = {
        nullField: null,
        normalField: 'value'
      };

      await compressedDb.write('nulls', 'key1', testData);

      const retrieved = await compressedDb.get('nulls', 'key1');
      expect(retrieved).toEqual(testData);

      await expect(
        compressedDb.write('nulls', 'key2', {
          undefinedField: undefined
        })
      ).rejects.toThrow('Value must not contain undefined');

      await compressedDb.close();
    });

    test('It should handle primitive values with compression', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              value: 'v'
            }
          }
        }
      });

      await compressedDb.start();

      // Primitive values should not be transformed
      await compressedDb.write('primitives', 'string', 'hello');
      await compressedDb.write('primitives', 'number', 42);
      await compressedDb.write('primitives', 'boolean', true);

      expect(await compressedDb.get('primitives', 'string')).toBe('hello');
      expect(await compressedDb.get('primitives', 'number')).toBe(42);
      expect(await compressedDb.get('primitives', 'boolean')).toBe(true);

      await compressedDb.close();
    });

    test('It should handle concurrent writes with compression', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              reading: 'r',
              timestamp: 'ts'
            }
          }
        }
      });

      await compressedDb.start();

      const promises = Array.from({ length: 100 }, (_, i) =>
        compressedDb.write('concurrent', `key${i}`, {
          sensor: `sensor-${i}`,
          reading: i * 10,
          timestamp: Date.now()
        })
      );

      const results = await Promise.all(promises);
      expect(results.every((r) => r === true)).toBe(true);

      // Verify all data was written correctly
      for (let i = 0; i < 100; i++) {
        const value = await compressedDb.get('concurrent', `key${i}`);
        expect(value).toEqual({
          sensor: `sensor-${i}`,
          reading: i * 10,
          timestamp: expect.any(Number)
        });
      }

      await compressedDb.close();
    });

    test('It should throw error if neither deflate nor inflate is provided', async () => {
      expect(() => {
        new PikoDB({
          databaseDirectory: testDir,
          dictionaries: {
            myDict: {}
          }
        });
      }).toThrow('Dictionary must provide either deflate or inflate mapping');
    });

    test('It should throw error if both deflate and inflate are provided', async () => {
      expect(() => {
        new PikoDB({
          databaseDirectory: testDir,
          dictionaries: {
            myDict: {
              deflate: { sensor: 's' },
              inflate: { s: 'sensor' }
            }
          }
        });
      }).toThrow(
        'Dictionary should provide only one of deflate or inflate (not both)'
      );
    });

    test('It should handle expiration cleanup with compressed data', async () => {
      const compressedDb = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          testDict: {
            deflate: {
              sensor: 's',
              value: 'v',
              timestamp: 'ts',
              version: 'ver',
              expiration: 'exp'
            }
          }
        }
      });

      await compressedDb.start();

      const pastTime = Date.now() - 1000;
      const futureTime = Date.now() + 3600000;

      await compressedDb.write(
        'cleanup',
        'expired',
        { sensor: 'sensor-1', value: 100 },
        pastTime
      );
      await compressedDb.write(
        'cleanup',
        'valid',
        { sensor: 'sensor-2', value: 200 },
        futureTime
      );

      const cleanedCount = await compressedDb.cleanupExpired('cleanup');
      expect(cleanedCount).toBe(1);

      const allData = await compressedDb.get('cleanup');
      expect(allData).toHaveLength(1);
      expect(allData[0][1]).toEqual({ sensor: 'sensor-2', value: 200 });

      await compressedDb.close();
    });

    test('It should work without dictionary (backwards compatibility)', async () => {
      const normalDb = new PikoDB({
        databaseDirectory: testDir
      });

      await normalDb.start();

      const testData = {
        sensor: 'sensor-001',
        temperature: 23.5
      };

      await normalDb.write('metrics', 'reading1', testData);

      const retrieved = await normalDb.get('metrics', 'reading1');
      expect(retrieved).toEqual(testData);

      await normalDb.close();
    });
  });

  describe('Multiple Dictionaries', () => {
    test('It should support multiple named dictionaries', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          sensors: {
            deflate: { sensor: 's', temperature: 't', humidity: 'h' }
          },
          users: {
            deflate: { username: 'u', email: 'e', created: 'c' }
          }
        }
      });

      await db.start();

      // Write with sensors dictionary
      await db.write(
        'readings',
        'r1',
        { sensor: 'DHT22', temperature: 23.5, humidity: 65.2 },
        undefined,
        'sensors'
      );

      // Write with users dictionary
      await db.write(
        'users',
        'user1',
        { username: 'alice', email: 'alice@example.com', created: Date.now() },
        undefined,
        'users'
      );

      // Retrieve and verify
      const reading = await db.get('readings', 'r1');
      expect(reading).toEqual({
        sensor: 'DHT22',
        temperature: 23.5,
        humidity: 65.2
      });

      const user = await db.get('users', 'user1');
      expect(user.username).toBe('alice');
      expect(user.email).toBe('alice@example.com');

      await db.close();
    });

    test('It should write without dictionary when none specified', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          myDict: {
            deflate: { sensor: 's', temperature: 't' }
          }
        }
      });

      await db.start();

      // Write without specifying dictionary
      await db.write('data', 'key1', { sensor: 'DHT22', temperature: 23.5 });

      // Write with dictionary
      await db.write(
        'data',
        'key2',
        { sensor: 'DHT22', temperature: 23.5 },
        undefined,
        'myDict'
      );

      const val1 = await db.get('data', 'key1');
      const val2 = await db.get('data', 'key2');

      expect(val1).toEqual({ sensor: 'DHT22', temperature: 23.5 });
      expect(val2).toEqual({ sensor: 'DHT22', temperature: 23.5 });

      await db.close();
    });

    test('It should throw error when using non-existent dictionary', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          myDict: {
            deflate: { sensor: 's' }
          }
        }
      });

      await db.start();

      await expect(
        db.write('data', 'key1', { sensor: 'DHT22' }, undefined, 'nonExistent')
      ).rejects.toThrow('Dictionary "nonExistent" not found');

      await db.close();
    });

    test('It should add dictionary dynamically', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir
      });

      await db.start();

      // Initially no dictionaries
      expect(db.listDictionaries()).toEqual([]);

      // Add a dictionary
      db.addDictionary('sensors', {
        deflate: { sensor: 's', temperature: 't' }
      });

      expect(db.listDictionaries()).toEqual(['sensors']);

      // Use the new dictionary
      await db.write(
        'readings',
        'r1',
        { sensor: 'DHT22', temperature: 23.5 },
        undefined,
        'sensors'
      );

      const reading = await db.get('readings', 'r1');
      expect(reading).toEqual({ sensor: 'DHT22', temperature: 23.5 });

      await db.close();
    });

    test('It should remove dictionary', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          dict1: { deflate: { a: 'x' } },
          dict2: { deflate: { b: 'y' } }
        }
      });

      await db.start();

      expect(db.listDictionaries()).toContain('dict1');
      expect(db.listDictionaries()).toContain('dict2');

      db.removeDictionary('dict1');

      expect(db.listDictionaries()).not.toContain('dict1');
      expect(db.listDictionaries()).toContain('dict2');

      await db.close();
    });

    test('It should reject changing an existing dictionary mapping', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          myDict: { deflate: { a: 'x' } }
        }
      });

      await db.start();

      // Add initial data with first dictionary
      await db.write('data', 'key1', { a: 'valueA' }, undefined, 'myDict');

      // Re-adding the same mapping is safe
      db.addDictionary('myDict', { deflate: { a: 'x' } });

      // Changing a dictionary name would make old records ambiguous
      expect(() => db.addDictionary('myDict', { deflate: { b: 'y' } })).toThrow(
        'already exists with a different mapping'
      );

      const val1 = await db.get('data', 'key1');
      expect(val1).toEqual({ a: 'valueA' });

      await db.close();
    });

    test('It should persist dictionary metadata across restarts', async () => {
      const db1 = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          sensors: { deflate: { sensor: 's', temperature: 't' } }
        }
      });

      await db1.start();

      await db1.write(
        'readings',
        'r1',
        { sensor: 'DHT22', temperature: 23.5 },
        undefined,
        'sensors'
      );
      await db1.close();

      // Restart with same dictionaries
      const db2 = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          sensors: { deflate: { sensor: 's', temperature: 't' } }
        }
      });

      await db2.start();

      const reading = await db2.get('readings', 'r1');
      expect(reading).toEqual({ sensor: 'DHT22', temperature: 23.5 });

      await db2.close();
    });

    test('It should handle mixed dictionary and non-dictionary writes in same table', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          myDict: { deflate: { sensor: 's', temperature: 't' } }
        }
      });

      await db.start();

      // Write without dictionary
      await db.write('mixed', 'key1', { sensor: 'A', temperature: 10 });

      // Write with dictionary
      await db.write(
        'mixed',
        'key2',
        { sensor: 'B', temperature: 20 },
        undefined,
        'myDict'
      );

      // Write without dictionary again
      await db.write('mixed', 'key3', { sensor: 'C', temperature: 30 });

      const val1 = await db.get('mixed', 'key1');
      const val2 = await db.get('mixed', 'key2');
      const val3 = await db.get('mixed', 'key3');

      expect(val1).toEqual({ sensor: 'A', temperature: 10 });
      expect(val2).toEqual({ sensor: 'B', temperature: 20 });
      expect(val3).toEqual({ sensor: 'C', temperature: 30 });

      await db.close();
    });

    test('It should list all dictionaries', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          dict1: { deflate: { a: 'x' } },
          dict2: { deflate: { b: 'y' } },
          dict3: { deflate: { c: 'z' } }
        }
      });

      await db.start();

      const dicts = db.listDictionaries();
      expect(dicts).toHaveLength(3);
      expect(dicts).toContain('dict1');
      expect(dicts).toContain('dict2');
      expect(dicts).toContain('dict3');

      await db.close();
    });

    test('It should handle concurrent writes with different dictionaries', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        dictionaries: {
          dict1: { deflate: { sensor: 's', value: 'v' } },
          dict2: { deflate: { username: 'u', email: 'e' } }
        }
      });

      await db.start();

      const promises = [
        db.write(
          'data',
          'key1',
          { sensor: 'A', value: 10 },
          undefined,
          'dict1'
        ),
        db.write(
          'data',
          'key2',
          { username: 'alice', email: 'alice@test.com' },
          undefined,
          'dict2'
        ),
        db.write(
          'data',
          'key3',
          { sensor: 'B', value: 20 },
          undefined,
          'dict1'
        ),
        db.write(
          'data',
          'key4',
          { username: 'bob', email: 'bob@test.com' },
          undefined,
          'dict2'
        )
      ];

      await Promise.all(promises);

      const val1 = await db.get('data', 'key1');
      const val2 = await db.get('data', 'key2');
      const val3 = await db.get('data', 'key3');
      const val4 = await db.get('data', 'key4');

      expect(val1).toEqual({ sensor: 'A', value: 10 });
      expect(val2).toEqual({ username: 'alice', email: 'alice@test.com' });
      expect(val3).toEqual({ sensor: 'B', value: 20 });
      expect(val4).toEqual({ username: 'bob', email: 'bob@test.com' });

      await db.close();
    });
  });
});
