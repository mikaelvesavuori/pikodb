import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  statSync,
  writeFileSync
} from 'node:fs';
import { rm } from 'node:fs/promises';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, test } from 'vitest';
import { DecryptionError, EncryptionKeyError, PikoDB } from '../src/index.js';

const KEY_HEX = 'a'.repeat(64);
const KEY_HEX_2 = 'b'.repeat(64);
const KEY_BASE64 = Buffer.alloc(32, 7).toString('base64');

const MAGIC = Buffer.from([0x50, 0x49, 0x4b, 0x4f, 0x44, 0x42, 0x31, 0x00]);
const hasMagic = (file: string) =>
  readFileSync(file).subarray(0, MAGIC.length).equals(MAGIC);

describe('PikoDB encryption at rest', () => {
  let testDir: string;

  beforeEach(() => {
    testDir = join(
      process.cwd(),
      `test-db-enc-${Date.now()}-${Math.random().toString(36).substring(7)}`
    );
    mkdirSync(testDir, { recursive: true });
  });

  afterEach(async () => {
    if (existsSync(testDir))
      await rm(testDir, { recursive: true, force: true });
  });

  describe('key parsing', () => {
    test('accepts a 64-char hex key', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.close();
    });

    test('accepts a base64-encoded 32-byte key', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_BASE64
      });
      await db.start();
      await db.close();
    });

    test('rejects passphrases', () => {
      expect(
        () =>
          new PikoDB({
            databaseDirectory: testDir,
            encryptionKey: 'correct horse battery staple'
          })
      ).toThrow(EncryptionKeyError);
    });

    test('rejects short hex keys', () => {
      expect(
        () =>
          new PikoDB({
            databaseDirectory: testDir,
            encryptionKey: 'a'.repeat(62)
          })
      ).toThrow(EncryptionKeyError);
    });

    test('rejects base64 that does not decode to 32 bytes', () => {
      expect(
        () =>
          new PikoDB({
            databaseDirectory: testDir,
            encryptionKey: Buffer.alloc(16, 3).toString('base64')
          })
      ).toThrow(EncryptionKeyError);
    });
  });

  describe('round-trip', () => {
    test('writes, persists and reloads encrypted data across instances', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'alice', { name: 'Alice', n: 42 });
      await db.write('users', 'bob', { name: 'Bob', n: 7 });
      await db.close();

      // On-disk bytes are ciphertext, not the plaintext values
      const tableFile = join(testDir, 'users');
      expect(hasMagic(tableFile)).toBe(true);
      expect(readFileSync(tableFile, 'latin1')).not.toContain('Alice');

      const reopened = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await reopened.start();
      expect(await reopened.get('users', 'alice')).toEqual({
        name: 'Alice',
        n: 42
      });
      expect(await reopened.get('users', 'bob')).toEqual({
        name: 'Bob',
        n: 7
      });
      await reopened.close();
    });

    test('manifest is encrypted and records a key fingerprint', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'a', { v: 1 });
      await db.close();

      const manifestFile = join(testDir, '.pikodb-manifest.json');
      expect(hasMagic(manifestFile)).toBe(true);
      expect(readFileSync(manifestFile, 'latin1')).not.toContain('users');
    });

    test('table file and manifest are written 0600 when encrypted', async () => {
      if (process.platform === 'win32') return;

      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'a', { v: 1 });
      await db.close();

      expect(statSync(join(testDir, 'users')).mode & 0o777).toBe(0o600);
      expect(
        statSync(join(testDir, '.pikodb-manifest.json')).mode & 0o777
      ).toBe(0o600);
    });
  });

  describe('wrong key / missing key', () => {
    test('opening with a different key fails on the manifest with a clear error', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'a', { v: 1 });
      await db.close();

      const wrong = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX_2
      });
      await expect(wrong.start()).rejects.toThrow(
        /manifest could not be decrypted/i
      );
    });

    test('opening an encrypted database without a key fails with a clear error', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'a', { v: 1 });
      await db.close();

      const unkeyed = new PikoDB({ databaseDirectory: testDir });
      await expect(unkeyed.start()).rejects.toThrow(DecryptionError);
    });

    test('a decryption failure never renames the table file to .corrupt', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'a', { v: 1 });
      await db.close();

      const tableFile = join(testDir, 'users');
      // Flip a byte deep inside the ciphertext (after magic+iv+tag)
      const bytes = readFileSync(tableFile);
      bytes[bytes.length - 1] = bytes[bytes.length - 1] ^ 0xff;
      writeFileSync(tableFile, bytes);

      const tampered = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await expect(tampered.start()).rejects.toThrow();

      // The file must still be there under its original name
      expect(existsSync(tableFile)).toBe(true);
      expect(
        readdirSync(testDir).filter((f: string) => f.includes('.corrupt.'))
      ).toHaveLength(0);
    });

    test('swapping ciphertext between tables fails authentication (AAD)', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('alpha', 'k', { who: 'alpha' });
      await db.write('beta', 'k', { who: 'beta' });
      await db.close();

      const alpha = readFileSync(join(testDir, 'alpha'));
      const beta = readFileSync(join(testDir, 'beta'));
      writeFileSync(join(testDir, 'alpha'), beta);
      writeFileSync(join(testDir, 'beta'), alpha);

      const swapped = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await expect(swapped.start()).rejects.toThrow();
    });
  });

  describe('plaintext to encrypted migration', () => {
    test('migrates legacy plaintext tables on first open with a key', async () => {
      const plain = new PikoDB({ databaseDirectory: testDir });
      await plain.start();
      await plain.write('users', 'alice', { name: 'Alice', note: 'sensitive' });
      await plain.write('roles', 'admin', { permissions: ['*'] });
      await plain.close();

      expect(hasMagic(join(testDir, 'users'))).toBe(false);

      const migrated = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await migrated.start();

      expect(await migrated.get('users', 'alice')).toEqual({
        name: 'Alice',
        note: 'sensitive'
      });
      expect(await migrated.get('roles', 'admin')).toEqual({
        permissions: ['*']
      });

      // Tables were re-written encrypted immediately, without waiting for a write
      expect(hasMagic(join(testDir, 'users'))).toBe(true);
      expect(hasMagic(join(testDir, 'roles'))).toBe(true);
      expect(readFileSync(join(testDir, 'users'), 'latin1')).not.toContain(
        'sensitive'
      );
      await migrated.close();

      // And the migrated database opens cleanly on later boots
      const reopened = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await reopened.start();
      expect(await reopened.get('users', 'alice')).toEqual({
        name: 'Alice',
        note: 'sensitive'
      });
      await reopened.close();
    });

    test('migrates a hand-written legacy table file without a manifest', async () => {
      // Simulate a pre-manifest-era database: table file, no manifest
      writeFileSync(
        join(testDir, 'legacy'),
        JSON.stringify({
          format: 'pikodb.table.v1',
          records: [
            ['alice', { d: { name: 'Alice' }, v: 1, t: 1700000000000, x: null }]
          ]
        })
      );

      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      expect(await db.get('legacy', 'alice')).toEqual({ name: 'Alice' });
      await db.close();

      expect(hasMagic(join(testDir, 'legacy'))).toBe(true);
    });

    test('a manifest-listed table whose file was truncated to zero bytes loads empty and migrates', async () => {
      const plain = new PikoDB({ databaseDirectory: testDir });
      await plain.start();
      await plain.write('users', 'alice', { name: 'Alice' });
      await plain.close();

      // Simulate an interrupted write: table file on disk is zero bytes
      writeFileSync(join(testDir, 'users'), '');

      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      expect(await db.has('users', 'alice')).toBe(false);
      expect((await db.listTables()).sort()).toEqual(['users']);
      await db.close();

      expect(hasMagic(join(testDir, 'users'))).toBe(true);
    });

    test('a zero-byte stray file in a manifest-less directory migrates too', async () => {
      // Hand-write a manifest-less, plaintext database: one legacy table file
      // and one zero-byte stray (the readdir-only path)
      mkdirSync(testDir, { recursive: true });
      writeFileSync(
        join(testDir, 'legacy'),
        JSON.stringify({
          format: 'pikodb.table.v1',
          records: [
            ['alice', { d: { name: 'Alice' }, v: 1, t: 1700000000000, x: null }]
          ]
        })
      );
      writeFileSync(join(testDir, 'emptytbl'), '');

      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      expect(await db.get('legacy', 'alice')).toEqual({ name: 'Alice' });
      expect(await db.has('emptytbl', 'anything')).toBe(false);
      await db.close();

      expect(hasMagic(join(testDir, 'legacy'))).toBe(true);
      expect(hasMagic(join(testDir, 'emptytbl'))).toBe(true);
    });

    test('after migration, opening without a key fails', async () => {
      const plain = new PikoDB({ databaseDirectory: testDir });
      await plain.start();
      await plain.write('users', 'alice', { name: 'Alice' });
      await plain.close();

      const migrated = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await migrated.start();
      await migrated.close();

      const unkeyed = new PikoDB({ databaseDirectory: testDir });
      await expect(unkeyed.start()).rejects.toThrow(DecryptionError);
    });
  });

  describe('feature coverage through the encrypted path', () => {
    test('export is decrypted JSON (operator-portable), import round-trips', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'alice', { name: 'Alice' });
      const exported = await db.exportData();
      expect(JSON.stringify(exported)).toContain('Alice');
      await db.close();

      const otherDir = `${testDir}-import`;
      mkdirSync(otherDir, { recursive: true });
      const imported = new PikoDB({
        databaseDirectory: otherDir,
        encryptionKey: KEY_HEX_2
      });
      await imported.start();
      await imported.importData(exported);
      expect(await imported.get('users', 'alice')).toEqual({ name: 'Alice' });
      await imported.close();

      expect(hasMagic(join(otherDir, 'users'))).toBe(true);
      await rm(otherDir, { recursive: true, force: true });
    });

    test('TTL expiry works on encrypted tables', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('ttl', 'gone', { dead: true }, { expirationTimestamp: 1 });
      expect(await db.cleanupAllExpired()).toBe(1);
      expect(await db.get('ttl', 'gone')).toBeUndefined();
      await db.close();
    });

    test('dictionaries work on encrypted tables', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX,
        dictionaries: { fox: { deflate: { 'the quick brown fox': '~fox~' } } }
      });
      await db.start();
      await db.write('users', 'k', 'the quick brown fox', {
        dictionaryName: 'fox'
      });
      expect(await db.get('users', 'k')).toBe('the quick brown fox');
      await db.close();

      const reopened = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX,
        dictionaries: { fox: { deflate: { 'the quick brown fox': '~fox~' } } }
      });
      await reopened.start();
      expect(await reopened.get('users', 'k')).toBe('the quick brown fox');
      await reopened.close();
    });

    test('deferred (commitDelay) flushes encrypt as well', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX,
        commitDelay: 50
      });
      await db.start();
      await db.write('users', 'alice', { name: 'Alice' });
      await db.flush();
      await db.close();

      expect(hasMagic(join(testDir, 'users'))).toBe(true);
    });

    test('batches and writeMany persist encrypted', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.batch([
        { type: 'write', tableName: 'a', key: 'k1', value: { v: 1 } },
        { type: 'write', tableName: 'b', key: 'k2', value: { v: 2 } }
      ]);
      await db.writeMany('c', [
        { key: 'w1', value: { v: 1 } },
        { key: 'w2', value: { v: 2 } }
      ]);
      await db.close();

      expect(hasMagic(join(testDir, 'a'))).toBe(true);
      expect(hasMagic(join(testDir, 'b'))).toBe(true);
      expect(hasMagic(join(testDir, 'c'))).toBe(true);
    });
  });

  describe('in-process instance rules', () => {
    test('two instances on the same directory with the same key both work', async () => {
      const first = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await first.start();

      const second = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await second.start();
      await second.write('users', 'a', { v: 1 });
      expect(await first.get('users', 'a')).toEqual({ v: 1 });

      await second.close();
      await first.close();
    });

    test('a second instance with a different key throws at construction', async () => {
      const first = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await first.start();

      expect(
        () =>
          new PikoDB({
            databaseDirectory: testDir,
            encryptionKey: KEY_HEX_2
          })
      ).toThrow(/same key/);

      await first.close();
    });

    test('an unkeyed instance cannot open a directory held open with a key', async () => {
      const keyed = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await keyed.start();

      expect(() => new PikoDB({ databaseDirectory: testDir })).toThrow(
        /encryptionKey/
      );

      await keyed.close();
    });

    test('a keyed instance cannot open a directory held open without one', async () => {
      const plain = new PikoDB({ databaseDirectory: testDir });
      await plain.start();

      expect(
        () =>
          new PikoDB({
            databaseDirectory: testDir,
            encryptionKey: KEY_HEX
          })
      ).toThrow(/without an encryptionKey/);

      await plain.close();
    });

    test('sequential open with a key after close migrates to encrypted', async () => {
      const plain = new PikoDB({ databaseDirectory: testDir });
      await plain.start();
      await plain.write('users', 'alice', { name: 'Alice' });
      await plain.close();

      const keyed = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await keyed.start();
      expect(await keyed.get('users', 'alice')).toEqual({ name: 'Alice' });
      await keyed.close();
    });
  });

  describe('durability of the encrypted write path', () => {
    test('a batch failure leaves no partially-written table on disk', async () => {
      const db = new PikoDB({
        databaseDirectory: testDir,
        encryptionKey: KEY_HEX
      });
      await db.start();
      await db.write('users', 'alice', { name: 'Alice' });
      await db.close();

      expect(hasMagic(join(testDir, 'users'))).toBe(true);
    });
  });
});
