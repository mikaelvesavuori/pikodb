import { existsSync, mkdirSync, readdirSync } from 'node:fs';
import {
  open,
  readFile,
  rename,
  unlink,
  type FileHandle
} from 'node:fs/promises';
import { join, resolve } from 'node:path';

import {
  type Dictionary,
  type ProcessedDictionary,
  processDictionary
} from '../interfaces/Dictionary';
import type {
  BatchOperation,
  BatchResult,
  DatabaseExport,
  DatabaseOptions,
  DatabaseRecord,
  DatabaseStats,
  ImportOptions,
  JsonValue,
  WriteEntry,
  WriteOptions
} from '../interfaces';
import {
  validateKey,
  validateTableName,
  validateValue
} from '../utils/validation';
import { atomicWriteFile } from './atomicWrite';
import {
  DecryptionError,
  decryptBuffer,
  encryptBuffer,
  isEncryptedBuffer,
  manifestAad,
  parseEncryptionKey,
  tableAad
} from './encryption';
import {
  EXPORT_FORMAT,
  LOCK_FILE,
  MANIFEST_FILE,
  MANIFEST_FORMAT,
  MANIFEST_FORMAT_V1
} from './constants';
import { validateDictionaryName } from './dictionaryValidation';
import {
  formatError,
  getErrorCode,
  isAlreadyExistsError,
  isNotFoundError
} from './errors';
import type {
  DirtyTable,
  NormalizedWriteOptions,
  SerializedManifest,
  SharedDatabaseState
} from './internalTypes';
import { cloneJsonValue, cloneRecord, jsonEquals } from './json';
import { PikoTable } from './PikoTable';
import { deserializeTable, serializeTable } from './serialization';
import { normalizeWriteOptions } from './ttl';

/**
 * @description PikoDB is a reliable, simple, fast key-value database.
 */
export class PikoDB {
  private static readonly states = new Map<string, SharedDatabaseState>();

  private readonly databaseDirectory: string;
  private readonly state: SharedDatabaseState;
  private readonly useFsync: boolean;
  private readonly commitDelay: number;
  private readonly encryptionKey?: Buffer;
  private started = false;

  constructor(options: DatabaseOptions) {
    this.databaseDirectory = resolve(options.databaseDirectory);
    this.useFsync = options.durableWrites ?? false;

    // Malformed keys are a hard error at construction time — never at
    // first write, never silently downgraded to plaintext.
    const encryptionKey = options.encryptionKey
      ? parseEncryptionKey(options.encryptionKey)
      : undefined;

    const commitDelay = options.commitDelay ?? 0;
    if (!Number.isFinite(commitDelay) || commitDelay < 0) {
      throw new Error(
        'commitDelay must be a non-negative number of milliseconds'
      );
    }
    this.commitDelay = commitDelay;

    this.state = PikoDB.getState(this.databaseDirectory, encryptionKey);

    // All instances on the same directory in this process must agree on
    // the key: a mismatch means one of them would read ciphertext it
    // cannot decrypt — or worse, flush plaintext over an encrypted file.
    // getState() enforces this symmetrically; there is no mixed mode.
    this.encryptionKey = encryptionKey;

    if (options.dictionaries) {
      for (const [name, dictionary] of Object.entries(options.dictionaries)) {
        this.addDictionary(name, dictionary);
      }
    }

    if (!existsSync(this.databaseDirectory))
      mkdirSync(this.databaseDirectory, { recursive: true });
  }

  /**
   * @description Initialize the database by loading existing tables from disk.
   */
  async start(): Promise<void> {
    if (this.started) return;

    await this.acquireDirectoryLock();

    try {
      if (!this.state.loaded) {
        await this.loadExistingTables();
        this.state.loaded = true;
      }

      this.started = true;
    } catch (error) {
      await this.releaseDirectoryLock();
      if (this.state.refCount === 0)
        PikoDB.states.delete(this.databaseDirectory);
      throw error;
    }
  }

  /**
   * @description Write a key-value pair to a table. The write resolves once
   * its data plus all earlier pending writes on the table are committed to
   * disk atomically (write-through with group commit).
   */
  async write<T = any>(
    tableName: string,
    key: string,
    value: T,
    expirationOrOptions?: number | WriteOptions,
    dictionaryName?: string
  ): Promise<boolean> {
    validateTableName(tableName);
    validateKey(key);
    validateValue(value);

    const options = normalizeWriteOptions(expirationOrOptions, dictionaryName);

    await this.ensureReady();
    this.getDictionary(options.dictionaryName);

    try {
      return await this.commitMutation(tableName, options.durable, async () => {
        await this.markDirty(tableName);
        const table = await this.getOrCreateTable(tableName);
        table.set(key, this.buildNextRecord(table.get(key), value, options));

        return true;
      });
    } catch {
      return false;
    }
  }

  /**
   * @description Write multiple key-value pairs to one table in a single
   * atomic disk commit.
   */
  async writeMany<T = any>(
    tableName: string,
    entries: Iterable<WriteEntry<T>>
  ): Promise<boolean> {
    validateTableName(tableName);

    const prepared = Array.from(entries).map((entry) => {
      validateKey(entry.key);
      validateValue(entry.value);

      return {
        ...entry,
        options: normalizeWriteOptions(entry)
      };
    });

    if (prepared.length === 0) return true;

    await this.ensureReady();
    for (const entry of prepared)
      this.getDictionary(entry.options.dictionaryName);

    try {
      return await this.commitMutation(
        tableName,
        prepared.some((entry) => entry.options.durable),
        async () => {
          await this.markDirty(tableName);
          const table = await this.getOrCreateTable(tableName);
          const now = Date.now();

          for (const entry of prepared) {
            table.set(
              entry.key,
              this.buildNextRecord(
                table.get(entry.key),
                entry.value,
                entry.options,
                now
              )
            );
          }

          return true;
        }
      );
    } catch {
      return false;
    }
  }

  /**
   * @description Apply write/delete operations. Operations are committed in order.
   */
  async batch<T = any>(
    operations: Iterable<BatchOperation<T>>
  ): Promise<BatchResult> {
    let writes = 0;
    let deletes = 0;

    for (const operation of operations) {
      if (operation.type === 'write') {
        const ok = await this.write(
          operation.tableName,
          operation.key,
          operation.value,
          operation
        );
        if (ok) writes++;
      } else if (await this.delete(operation.tableName, operation.key)) {
        deletes++;
      }
    }

    return { writes, deletes };
  }

  /**
   * @description Read a value by key, or all values if no key is specified.
   */
  async get<T = any>(tableName: string, key: string): Promise<T | undefined>;
  async get<T = any>(tableName: string): Promise<[string, T][]>;
  async get<T = any>(
    tableName: string,
    key?: string
  ): Promise<T | [string, T][] | undefined> {
    validateTableName(tableName);
    if (key !== undefined) validateKey(key);

    await this.ensureReady();

    return this.runTableOperation(tableName, async () => {
      const table = await this.getExistingTable(tableName);
      if (!table) return key === undefined ? [] : undefined;

      if (key !== undefined) {
        const record = table.get(key);
        if (!record) return undefined;

        if (this.isExpired(record)) {
          // Lazy garbage collection: expired records are dropped from memory
          // and the table marked dirty. The cleanup is committed by the
          // coalesced idle flush without blocking this read.
          await this.markDirty(tableName);
          table.delete(key);
          return undefined;
        }

        return cloneJsonValue(record.value) as T;
      }

      const result: [string, T][] = [];
      for (const [entryKey, record] of table.entries()) {
        if (!this.isExpired(record)) {
          result.push([entryKey, cloneJsonValue(record.value) as T]);
        }
      }

      // Lazy garbage collection: expired records are swept and the table
      // marked dirty; the cleanup is committed by the coalesced idle flush
      // without blocking this read.
      await this.sweepExpired(tableName, table);

      return result;
    });
  }

  /**
   * @description Read a full record, including metadata.
   */
  async getRecord<T = any>(
    tableName: string,
    key: string
  ): Promise<DatabaseRecord<T> | undefined> {
    validateTableName(tableName);
    validateKey(key);

    await this.ensureReady();

    return this.runTableOperation(tableName, async () => {
      const table = await this.getExistingTable(tableName);
      if (!table) return undefined;

      const record = table.get(key);
      if (!record) return undefined;

      if (this.isExpired(record)) {
        await this.markDirty(tableName);
        table.delete(key);
        return undefined;
      }

      return cloneRecord(record) as DatabaseRecord<T>;
    });
  }

  /**
   * @description Check whether a non-expired key exists.
   */
  async has(tableName: string, key: string): Promise<boolean> {
    return (await this.getRecord(tableName, key)) !== undefined;
  }

  /**
   * @description Atomically update a key from its current value.
   */
  async update<T = any>(
    tableName: string,
    key: string,
    updater: (current: T | undefined) => T,
    options?: WriteOptions
  ): Promise<boolean> {
    validateTableName(tableName);
    validateKey(key);

    await this.ensureReady();
    const normalizedOptions = normalizeWriteOptions(options);
    this.getDictionary(normalizedOptions.dictionaryName);

    try {
      return await this.commitMutation(
        tableName,
        normalizedOptions.durable,
        async () => {
          await this.markDirty(tableName);
          const table = await this.getOrCreateTable(tableName);
          const currentRecord = table.get(key);
          const currentValue =
            currentRecord && !this.isExpired(currentRecord)
              ? (cloneJsonValue(currentRecord.value) as T)
              : undefined;
          const nextValue = updater(currentValue);

          validateValue(nextValue);

          table.set(
            key,
            this.buildNextRecord(currentRecord, nextValue, normalizedOptions)
          );

          return true;
        }
      );
    } catch {
      return false;
    }
  }

  /**
   * @description Write a value only if the current value matches the expected value.
   */
  async compareAndSwap<T = any>(
    tableName: string,
    key: string,
    expectedValue: T | undefined,
    nextValue: T,
    options?: WriteOptions
  ): Promise<boolean> {
    validateTableName(tableName);
    validateKey(key);
    if (expectedValue !== undefined) validateValue(expectedValue);
    validateValue(nextValue);

    await this.ensureReady();
    const normalizedOptions = normalizeWriteOptions(options);
    this.getDictionary(normalizedOptions.dictionaryName);

    try {
      return await this.commitMutation(
        tableName,
        normalizedOptions.durable,
        async () => {
          const table = await this.getExistingTable(tableName);
          const currentRecord = table?.get(key);
          const currentValue =
            currentRecord && !this.isExpired(currentRecord)
              ? cloneJsonValue(currentRecord.value)
              : undefined;

          if (!jsonEquals(currentValue, expectedValue)) return false;

          await this.markDirty(tableName);
          const target = table ?? (await this.getOrCreateTable(tableName));

          target.set(
            key,
            this.buildNextRecord(currentRecord, nextValue, normalizedOptions)
          );

          return true;
        }
      );
    } catch {
      return false;
    }
  }

  /**
   * @description Delete a key from a table. The delete resolves once the
   * change plus all earlier pending writes on the table are committed
   * atomically.
   */
  async delete(tableName: string, key: string): Promise<boolean> {
    validateTableName(tableName);
    validateKey(key);

    await this.ensureReady();

    try {
      return await this.commitMutation(tableName, false, async () => {
        const table = await this.getExistingTable(tableName);
        if (!table) return false;

        const record = table.get(key);
        if (!record) return false;

        await this.markDirty(tableName);
        table.delete(key);

        return !this.isExpired(record);
      });
    } catch {
      return false;
    }
  }

  /**
   * @description Delete multiple keys from one table in a single atomic commit.
   */
  async deleteMany(tableName: string, keys: Iterable<string>): Promise<number> {
    validateTableName(tableName);
    const preparedKeys = Array.from(keys);
    preparedKeys.forEach(validateKey);

    if (preparedKeys.length === 0) return 0;

    await this.ensureReady();

    try {
      return await this.commitMutation(tableName, false, async () => {
        const table = await this.getExistingTable(tableName);
        if (!table) return 0;

        const deletableKeys: string[] = [];

        for (const key of preparedKeys) {
          const record = table.get(key);
          if (record && !this.isExpired(record)) deletableKeys.push(key);
        }

        if (deletableKeys.length === 0) return 0;

        await this.markDirty(tableName);
        for (const key of deletableKeys) table.delete(key);

        return deletableKeys.length;
      });
    } catch {
      return 0;
    }
  }

  /**
   * @description Get the number of non-expired keys in a table.
   */
  async getTableSize(tableName: string): Promise<number> {
    validateTableName(tableName);
    await this.ensureReady();

    return this.runTableOperation(tableName, async () => {
      const table = await this.getExistingTable(tableName);
      if (!table) return 0;

      let size = 0;
      for (const record of table.values()) {
        if (!this.isExpired(record)) size++;
      }

      await this.sweepExpired(tableName, table);

      return size;
    });
  }

  /**
   * @description Clean up expired records from a table.
   */
  async cleanupExpired(tableName: string): Promise<number> {
    validateTableName(tableName);

    await this.ensureReady();

    try {
      return await this.commitMutation(tableName, false, async () => {
        const table = await this.getExistingTable(tableName);
        if (!table) return 0;

        return this.sweepExpired(tableName, table);
      });
    } catch {
      return 0;
    }
  }

  /**
   * @description Clean up expired records from all tables.
   */
  async cleanupAllExpired(): Promise<number> {
    await this.ensureReady();

    const cleaned = await Promise.all(
      this.listTables().map((tableName) => this.cleanupExpired(tableName))
    );

    return cleaned.reduce((total, count) => total + count, 0);
  }

  /**
   * @description Delete an entire table and its disk file.
   */
  async deleteTable(tableName: string): Promise<boolean> {
    validateTableName(tableName);

    await this.ensureReady();

    try {
      return await this.runTableOperation(tableName, async () => {
        const filePath = this.tablePath(tableName);

        try {
          await unlink(filePath);
        } catch (error) {
          if (!isNotFoundError(error)) throw error;
        }

        // Discard any uncommitted batch: mutating operations still awaiting a
        // flush resolve normally, but nothing may re-create the deleted table.
        this.state.dirtyTables.delete(tableName);
        this.state.data.delete(tableName);
        this.state.tableNames.delete(tableName);
        await this.persistManifest();

        return true;
      });
    } catch {
      return false;
    }
  }

  /**
   * @description List all known table names.
   */
  listTables(): string[] {
    return Array.from(this.state.tableNames);
  }

  async keys(tableName: string): Promise<string[]> {
    validateTableName(tableName);
    await this.ensureReady();

    return this.runTableOperation(tableName, async () => {
      const table = await this.getExistingTable(tableName);
      if (!table) return [];

      const result: string[] = [];
      for (const [key, record] of table.entries()) {
        if (!this.isExpired(record)) result.push(key);
      }

      await this.sweepExpired(tableName, table);

      return result;
    });
  }

  async values<T = any>(tableName: string): Promise<T[]> {
    return (await this.entries<T>(tableName)).map(([, value]) => value);
  }

  async entries<T = any>(tableName: string): Promise<[string, T][]> {
    const entries = await this.get<T>(tableName);
    return Array.isArray(entries) ? entries : [];
  }

  async *iterate<T = any>(tableName: string): AsyncGenerator<[string, T]> {
    for (const entry of await this.entries<T>(tableName)) yield entry;
  }

  table<T = any>(tableName: string): PikoTable<T> {
    validateTableName(tableName);
    return new PikoTable<T>(this, tableName);
  }

  /**
   * @description Force persistence of all pending changes to disk.
   */
  async flush(): Promise<void> {
    await this.ensureReady();
    this.cancelDeferredFlush();

    const dirtyTables = Array.from(this.state.dirtyTables.keys());
    await Promise.all(
      dirtyTables.map((tableName) => this.enqueueFlush(tableName))
    );
  }

  /**
   * @description Close the database by flushing all data to disk.
   */
  async close(): Promise<void> {
    if (!this.started) return;

    await this.flush();
    this.started = false;
    await this.releaseDirectoryLock();
  }

  /**
   * @description Add a dictionary for compression.
   */
  addDictionary(name: string, dictionary: Dictionary): void {
    validateDictionaryName(name);
    const processed = processDictionary(dictionary);
    const existing = this.state.dictionaries.get(name);

    if (existing && existing.hash !== processed.hash) {
      throw new Error(
        `Dictionary "${name}" already exists with a different mapping. Use a new dictionary name to avoid corrupting existing records.`
      );
    }

    this.state.dictionaries.set(name, processed);
  }

  /**
   * @description Remove a dictionary by name if no loaded record uses it.
   */
  removeDictionary(name: string): boolean {
    validateDictionaryName(name);

    for (const table of this.state.data.values()) {
      for (const record of table.values()) {
        if (record.dictionaryName === name) {
          throw new Error(
            `Dictionary "${name}" cannot be removed while records still reference it`
          );
        }
      }
    }

    return this.state.dictionaries.delete(name);
  }

  /**
   * @description List all available dictionary names.
   */
  listDictionaries(): string[] {
    return Array.from(this.state.dictionaries.keys());
  }

  async exportData(): Promise<DatabaseExport> {
    await this.ensureReady();
    await this.cleanupAllExpired();

    const tableNames = this.listTables();

    const exported = await Promise.all(
      tableNames.map(async (tableName) =>
        this.runTableOperation(tableName, async () => {
          const table = await this.getExistingTable(tableName);
          return table
            ? Array.from(table.entries()).map(([key, record]) => [
                key,
                cloneRecord(record)
              ])
            : [];
        })
      )
    );

    const tables: DatabaseExport['tables'] = {};
    tableNames.forEach((tableName, index) => {
      tables[tableName] = exported[index] as [string, DatabaseRecord][];
    });

    return {
      format: EXPORT_FORMAT,
      exportedAt: new Date().toISOString(),
      tables
    };
  }

  async importData(
    data: DatabaseExport,
    options: ImportOptions = {}
  ): Promise<void> {
    if (data.format !== EXPORT_FORMAT)
      throw new Error('Unsupported PikoDB export format');

    await this.ensureReady();

    for (const [tableName, records] of Object.entries(data.tables)) {
      validateTableName(tableName);

      await this.commitMutation(tableName, false, async () => {
        const existing = await this.getExistingTable(tableName);
        if (!options.overwrite && existing && existing.size > 0) {
          throw new Error(
            `Table "${tableName}" already exists. Pass overwrite: true to replace it.`
          );
        }

        const nextTable = new Map<string, DatabaseRecord<any>>();

        for (const [key, record] of records) {
          validateKey(key);
          validateValue(record.value);

          if (record.dictionaryName) {
            const dictionary = this.getDictionary(record.dictionaryName);
            if (
              record.dictionaryHash &&
              record.dictionaryHash !== dictionary.hash
            )
              throw new Error(
                `Dictionary "${record.dictionaryName}" hash does not match imported record "${key}"`
              );
          }

          nextTable.set(key, cloneRecord(record));
        }

        await this.markDirty(tableName);
        const table = await this.getOrCreateTable(tableName);
        table.clear();
        for (const [key, record] of nextTable) table.set(key, record);

        return true;
      });
    }
  }

  async stats(): Promise<DatabaseStats> {
    await this.ensureReady();

    const sizes = await Promise.all(
      this.listTables().map((tableName) => this.getTableSize(tableName))
    );

    return {
      tables: this.listTables().length,
      records: sizes.reduce((total, size) => total + size, 0),
      dictionaries: this.state.dictionaries.size
    };
  }

  private static getState(
    databaseDirectory: string,
    encryptionKey?: Buffer
  ): SharedDatabaseState {
    let state = PikoDB.states.get(databaseDirectory);

    if (encryptionKey) {
      if (
        state?.encryptionKey &&
        state.encryptionKey.toString('hex') !== encryptionKey.toString('hex')
      )
        throw new Error(
          'encryptionKey does not match the key already in use for this directory in this process. All instances on a directory must use the same key.'
        );
      if (state && !state.encryptionKey)
        throw new Error(
          'This directory is already open in this process without an encryptionKey. Close the plaintext instance before opening one with a key.'
        );
    } else if (state?.encryptionKey) {
      throw new Error(
        'This directory is already open in this process with an encryptionKey; every instance must be given the same key.'
      );
    }

    if (!state) {
      state = {
        data: new Map(),
        tableNames: new Set(),
        tableQueues: new Map(),
        dictionaries: new Map(),
        refCount: 0,
        loaded: false,
        dirtyTables: new Map(),
        flushJobs: new Map(),
        persistedTableNames: new Set(),
        ticketSeq: 0,
        flushTimer: undefined,
        encryptionKey
      };
      PikoDB.states.set(databaseDirectory, state);
    }

    return state;
  }

  private async ensureReady(): Promise<void> {
    if (!this.started) await this.start();
  }

  private async acquireDirectoryLock(): Promise<void> {
    if (this.state.refCount > 0) {
      this.state.refCount++;
      return;
    }

    this.state.lockHandle = await this.openLockFile();
    this.state.refCount = 1;
  }

  private async releaseDirectoryLock(): Promise<void> {
    if (this.state.refCount === 0) return;

    this.state.refCount--;
    if (this.state.refCount > 0) return;

    const lockHandle = this.state.lockHandle;
    this.state.lockHandle = undefined;

    if (lockHandle) await lockHandle.close();

    try {
      await unlink(this.lockPath());
    } catch (error) {
      if (!isNotFoundError(error)) throw error;
    }

    this.state.loaded = false;
    PikoDB.states.delete(this.databaseDirectory);
  }

  private async openLockFile(): Promise<FileHandle> {
    const lockPath = this.lockPath();

    try {
      const handle = await open(lockPath, 'wx');
      await handle.writeFile(
        JSON.stringify({
          pid: process.pid,
          createdAt: new Date().toISOString()
        })
      );
      await handle.sync().catch(() => undefined);
      return handle;
    } catch (error) {
      if (!isAlreadyExistsError(error)) throw error;

      const stale = await this.isStaleLock();
      if (stale) {
        await unlink(lockPath).catch(() => undefined);
        return this.openLockFile();
      }

      throw new Error(
        `PikoDB database directory is already open: ${this.databaseDirectory}`
      );
    }
  }

  private async isStaleLock(): Promise<boolean> {
    try {
      const content = await readFile(this.lockPath(), 'utf8');
      const parsed = JSON.parse(content);
      const pid = parsed?.pid;

      if (typeof pid !== 'number' || pid <= 0) return true;
      if (pid === process.pid) return false;

      try {
        process.kill(pid, 0);
        return false;
      } catch (error) {
        const code = getErrorCode(error);
        return code === 'ESRCH';
      }
    } catch {
      return false;
    }
  }

  private async loadExistingTables(): Promise<void> {
    const manifest = await this.readManifest();

    this.state.data.clear();
    this.state.tableNames.clear();

    // Table files still in legacy plaintext JSON. They are loaded as-is and
    // re-written encrypted at the end of this method — one-way, atomic
    // (rename per table), and invisible to callers.
    const plaintextTables = new Set<string>();

    if (manifest) {
      for (const tableName of manifest.tables) {
        validateTableName(tableName);
        this.state.tableNames.add(tableName);
        await this.loadTable(tableName, true, plaintextTables);
      }
      this.state.persistedTableNames = new Set(manifest.tables);
    } else {
      const entries = readdirSync(this.databaseDirectory, {
        withFileTypes: true
      });

      for (const entry of entries) {
        if (!entry.isFile()) continue;
        if (this.shouldSkipDirectoryEntry(entry.name)) continue;

        const loaded = await this.loadTable(entry.name, false, plaintextTables);
        if (loaded) this.state.tableNames.add(entry.name);
      }

      await this.persistManifest();
    }

    if (this.encryptionKey && plaintextTables.size > 0) {
      // Re-encrypt the migrated tables immediately rather than "on the next
      // write": an encryption-at-rest guarantee that only holds for future
      // writes is not a guarantee. Flush directly — this code runs inside
      // start(), so the re-entrant flush()/ensureReady() path would
      // deadlock by re-entering loadExistingTables.
      for (const tableName of plaintextTables) await this.markDirty(tableName);
      await Promise.all(
        Array.from(this.state.dirtyTables.keys()).map((tableName) =>
          this.enqueueFlush(tableName)
        )
      );
      // stdout (not console.warn) so the mikro-vs-node conformance twin
      // sees an identical line on both engines. Fixed format: sorted
      // names, count — deterministic by construction.
      console.log(
        `[pikodb] migrated ${plaintextTables.size} plaintext table(s) to encrypted storage: ${Array.from(plaintextTables).sort().join(',')}`
      );
      await this.persistManifest();
    }
  }

  private async readManifest(): Promise<SerializedManifest | undefined> {
    if (!existsSync(this.manifestPath())) return undefined;

    const raw = await readFile(this.manifestPath());

    let parsed: any;
    if (isEncryptedBuffer(raw)) {
      if (!this.encryptionKey)
        throw new DecryptionError(
          'The PikoDB manifest is encrypted but no encryptionKey was provided. Refusing to open.'
        );
      let decrypted: Buffer;
      try {
        decrypted = decryptBuffer(raw, manifestAad(), this.encryptionKey);
      } catch {
        throw new DecryptionError(
          'The PikoDB manifest could not be decrypted: wrong encryption key, or the manifest was tampered with. Refusing to open.'
        );
      }
      parsed = JSON.parse(decrypted.toString('utf8'));
    } else {
      parsed = JSON.parse(raw.toString('utf8'));
    }

    // v1 manifests (pre-encryption PikoDB) are accepted on read; all new
    // manifests are written as v2 — which pre-encryption releases refuse to
    // open rather than silently loading an empty database.
    if (
      (parsed?.format !== MANIFEST_FORMAT &&
        parsed?.format !== MANIFEST_FORMAT_V1) ||
      !Array.isArray(parsed.tables)
    )
      throw new Error('Invalid PikoDB manifest');

    return {
      format: MANIFEST_FORMAT,
      tables: parsed.tables
    };
  }

  private shouldSkipDirectoryEntry(file: string): boolean {
    return (
      file.startsWith('.') ||
      file.includes('.tmp.') ||
      file.includes('.corrupt.')
    );
  }

  private async getExistingTable(
    tableName: string
  ): Promise<Map<string, DatabaseRecord<any>> | undefined> {
    const loadedTable = this.state.data.get(tableName);
    if (loadedTable) return loadedTable;

    if (!this.state.tableNames.has(tableName)) return undefined;

    const loaded = await this.loadTable(tableName, true);
    return loaded ? this.state.data.get(tableName) : undefined;
  }

  private async getOrCreateTable(
    tableName: string
  ): Promise<Map<string, DatabaseRecord<any>>> {
    // A dirty entry with `before === undefined` means the table is being
    // created by the current batch: it has no durable counterpart and must
    // not be treated as a lazily loaded known table.
    const dirtyEntry = this.state.dirtyTables.get(tableName);
    if (!dirtyEntry || dirtyEntry.before !== undefined) {
      const existing = await this.getExistingTable(tableName);
      if (existing) return existing;
    }

    const inMemory = this.state.data.get(tableName);
    if (inMemory) return inMemory;

    const table = new Map<string, DatabaseRecord<any>>();
    this.state.data.set(tableName, table);
    return table;
  }

  /**
   * Runs a mutating operation for one table and, in write-through mode
   * (the default), resolves only after a disk commit covering the mutation
   * has completed. Concurrent mutations on the same table are coalesced into
   * a single atomic commit, so each `write` call costs one in-memory update
   * plus its amortized share of one serialize + one atomic file write.
   */
  private async commitMutation<T>(
    tableName: string,
    durable: boolean,
    mutate: () => Promise<T>
  ): Promise<T> {
    const ticket = this.state.ticketSeq++;

    const result = await this.runTableOperation(tableName, async () => {
      const value = await mutate();

      if (this.commitDelay > 0 && durable) {
        // Deferred mode, per-write durability requested: commit inline,
        // in queue order, instead of waiting for the debounce timer.
        if (this.state.dirtyTables.has(tableName))
          await this.flushTable(tableName);
      }

      return value;
    });

    if (this.commitDelay === 0) {
      await this.awaitCoveringFlush(tableName, ticket);
    }

    return result;
  }

  /**
   * Marks a table as having pending uncommitted mutations. Takes a rollback
   * snapshot (shallow copy of the live records) when this is the first
   * mutation of the current flush batch, loading the table first if it is
   * only lazily present. Tables that did not exist are registered here.
   *
   * In deferred mode this also (re)arms the debounce timer, so cleanup
   * sweeps triggered by reads are eventually flushed even if no further
   * write arrives.
   */
  private async markDirty(tableName: string): Promise<void> {
    if (!this.state.dirtyTables.has(tableName)) {
      if (
        this.state.tableNames.has(tableName) &&
        !this.state.data.has(tableName)
      ) {
        await this.loadTable(tableName, true);
      }

      const existing = this.state.data.get(tableName);

      if (!existing && !this.state.tableNames.has(tableName)) {
        this.state.dirtyTables.set(tableName, { before: undefined });
        this.state.tableNames.add(tableName);
      } else {
        this.state.dirtyTables.set(tableName, {
          before: new Map(existing ?? [])
        });
      }
    }

    if (this.commitDelay > 0) this.scheduleDeferredFlush();
  }

  /**
   * Lazily removes expired records from an in-memory table and marks it
   * dirty so the next coalesced flush persists the cleanup. Returns the
   * number of records swept.
   */
  private async sweepExpired(
    tableName: string,
    table: Map<string, DatabaseRecord<any>>
  ): Promise<number> {
    const expiredKeys: string[] = [];

    for (const [key, record] of table.entries()) {
      if (this.isExpired(record)) expiredKeys.push(key);
    }

    if (expiredKeys.length === 0) return 0;

    await this.markDirty(tableName);
    for (const key of expiredKeys) table.delete(key);

    return expiredKeys.length;
  }

  /**
   * Builds the next record for a key write, bumping the version and keeping
   * the dictionary hash consistent with the active dictionary.
   */
  private buildNextRecord<T>(
    currentRecord: DatabaseRecord<any> | undefined,
    value: T,
    options: NormalizedWriteOptions,
    timestamp: number = Date.now()
  ): DatabaseRecord {
    const dictionary = this.getDictionary(options.dictionaryName);

    return {
      value: cloneJsonValue(value) as JsonValue,
      version: (currentRecord?.version || 0) + 1,
      timestamp,
      expiration: options.expiration,
      dictionaryName: options.dictionaryName,
      dictionaryHash: dictionary?.hash
    };
  }

  /**
   * Waits for the flush that will contain this operation's mutation. A flush
   * job covers every mutation enqueued before it, so any flush whose ticket
   * is greater than ours includes our change; if none exists yet we enqueue
   * one at the tail of the table's queue, which covers us and any mutations
   * already queued ahead of it.
   */
  private async awaitCoveringFlush(
    tableName: string,
    ticket: number
  ): Promise<void> {
    const existing = this.state.flushJobs.get(tableName);
    if (existing && existing.ticket > ticket) {
      await existing.promise;
      return;
    }

    if (!this.state.dirtyTables.has(tableName)) return;

    await this.enqueueFlush(tableName, ticket);
  }

  private enqueueFlush(tableName: string, afterTicket?: number): Promise<void> {
    const existing = this.state.flushJobs.get(tableName);
    if (
      existing &&
      (afterTicket === undefined || existing.ticket > afterTicket)
    ) {
      return existing.promise;
    }

    const ticket = this.state.ticketSeq++;
    const promise: Promise<void> = this.runTableOperation(tableName, () =>
      this.flushTable(tableName)
    ).finally(() => {
      const job = this.state.flushJobs.get(tableName);
      if (job && job.ticket === ticket) this.state.flushJobs.delete(tableName);
    });
    // Idle- or timer-triggered flushes may have no caller awaiting this
    // promise; writers observe failures through their own await.
    promise.catch(() => undefined);
    this.state.flushJobs.set(tableName, { promise, ticket });
    return promise;
  }

  /**
   * Commits one coalesced batch: serializes the table once, performs one
   * atomic write (and a manifest write only when the table name set changed),
   * and clears the dirty flag. On failure, memory (and, best effort, the
   * table file) is rolled back to the start of the batch and the failure is
   * propagated to the awaiting operations.
   */
  /**
   * Encrypt a serialized table payload when a key is configured, and pick a
   * restrictive file mode for the table file. Plaintext mode is unchanged.
   */
  private maybeEncryptTable(
    buffer: Buffer,
    tableName: string
  ): { buffer: Buffer; mode?: number } {
    if (!this.encryptionKey) return { buffer };
    return {
      buffer: encryptBuffer(buffer, tableAad(tableName), this.encryptionKey),
      mode: 0o600
    };
  }

  private async flushTable(tableName: string): Promise<void> {
    const entry = this.state.dirtyTables.get(tableName);
    if (!entry) return;

    const table = this.state.data.get(tableName);
    if (!table) {
      this.state.dirtyTables.delete(tableName);
      return;
    }

    try {
      const serialized = serializeTable(table, (name) =>
        this.getDictionary(name)
      );
      const { buffer, mode } = this.maybeEncryptTable(serialized, tableName);
      await atomicWriteFile(
        this.tablePath(tableName),
        buffer,
        this.useFsync,
        mode
      );
      this.state.dirtyTables.delete(tableName);

      if (this.manifestNeedsWrite()) await this.persistManifest();
    } catch (error) {
      await this.revertTable(tableName, entry);
      throw error;
    }
  }

  /**
   * Restores the pre-batch state after a failed commit: memory goes back to
   * the rollback snapshot, batch-created tables disappear entirely, and the
   * table file is rewritten (or removed) so a crash immediately after a
   * failed write cannot resurrect the rejected batch.
   */
  private async revertTable(
    tableName: string,
    entry: DirtyTable
  ): Promise<void> {
    this.state.dirtyTables.delete(tableName);

    if (entry.before === undefined) {
      this.state.data.delete(tableName);
      this.state.tableNames.delete(tableName);
      await unlink(this.tablePath(tableName)).catch(() => undefined);
      return;
    }

    this.state.data.set(tableName, entry.before);
    this.state.tableNames.add(tableName);

    try {
      const serialized = serializeTable(entry.before, (name) =>
        this.getDictionary(name)
      );
      const { buffer, mode } = this.maybeEncryptTable(serialized, tableName);
      await atomicWriteFile(
        this.tablePath(tableName),
        buffer,
        this.useFsync,
        mode
      );
    } catch {
      // Best effort: memory now holds the last durable state even if the
      // rollback write could not be persisted.
    }
  }

  private scheduleDeferredFlush(): void {
    if (this.state.flushTimer) return;

    const timer: ReturnType<typeof setTimeout> = setTimeout(() => {
      this.state.flushTimer = undefined;
      void this.flushDirtyTables().catch(() => undefined);
    }, this.commitDelay);

    if (typeof timer.unref === 'function') timer.unref();

    this.state.flushTimer = timer;
  }

  private cancelDeferredFlush(): void {
    const timer = this.state.flushTimer;
    if (!timer) return;

    clearTimeout(timer);
    this.state.flushTimer = undefined;
  }

  private async flushDirtyTables(): Promise<void> {
    const dirtyTables = Array.from(this.state.dirtyTables.keys());
    await Promise.all(
      dirtyTables.map((tableName) => this.enqueueFlush(tableName))
    );
  }

  private manifestNeedsWrite(): boolean {
    if (this.state.tableNames.size !== this.state.persistedTableNames.size)
      return true;

    for (const tableName of this.state.tableNames) {
      if (!this.state.persistedTableNames.has(tableName)) return true;
    }

    return false;
  }

  private async loadTable(
    tableName: string,
    knownTable: boolean,
    plaintextSink?: Set<string>
  ): Promise<boolean> {
    const filePath = this.tablePath(tableName);

    if (!existsSync(filePath)) {
      if (knownTable) throw new Error(`Table file is missing: ${tableName}`);
      return false;
    }

    const buffer = await readFile(filePath);
    const encrypted = isEncryptedBuffer(buffer);

    // Failures here are never "skip the table": a file carrying the
    // encryption header is ours, and being unable to open it means a wrong
    // key or tampering — abort, and never move the file aside.
    const payload = encrypted
      ? (() => {
          if (!this.encryptionKey)
            throw new DecryptionError(
              `Table "${tableName}" is encrypted but no encryptionKey was provided to this PikoDB instance. Refusing to load it.`
            );
          return decryptBuffer(buffer, tableAad(tableName), this.encryptionKey);
        })()
      : buffer;

    try {
      if (payload.length === 0) {
        this.state.data.set(tableName, new Map());
        if (!encrypted && plaintextSink) plaintextSink.add(tableName);
        return true;
      }

      const tableData = deserializeTable(payload, tableName, (name) =>
        this.getDictionary(name)
      );
      this.state.data.set(tableName, tableData);
      if (!encrypted && plaintextSink) plaintextSink.add(tableName);
      return true;
    } catch (error) {
      if (!knownTable) return false;

      const corruptPath = `${filePath}.corrupt.${Date.now()}`;
      await rename(filePath, corruptPath).catch(() => undefined);

      throw new Error(
        `Failed to load table "${tableName}". Corrupt file moved to "${corruptPath}": ${formatError(error)}`
      );
    }
  }

  private async persistManifest(): Promise<void> {
    const manifest: SerializedManifest = {
      format: MANIFEST_FORMAT,
      tables: Array.from(this.state.tableNames).sort()
    };

    let buffer: Buffer = Buffer.from(JSON.stringify(manifest), 'utf8');
    if (this.encryptionKey)
      buffer = encryptBuffer(buffer, manifestAad(), this.encryptionKey);

    await atomicWriteFile(
      this.manifestPath(),
      buffer,
      this.useFsync,
      this.encryptionKey ? 0o600 : undefined
    );

    this.state.persistedTableNames = new Set(this.state.tableNames);
  }

  private runTableOperation<T>(
    tableName: string,
    operation: () => Promise<T>
  ): Promise<T> {
    const previous = this.state.tableQueues.get(tableName) ?? Promise.resolve();
    let release!: () => void;
    const current = new Promise<void>((resolveRelease) => {
      release = resolveRelease;
    });
    const queued = previous.catch(() => undefined).then(() => current);

    this.state.tableQueues.set(tableName, queued);

    return previous
      .catch(() => undefined)
      .then(operation)
      .finally(() => {
        this.finishTableOperation(tableName, queued, release);
      });
  }

  /**
   * Releases one operation's hold on the table queue. When the queue goes
   * idle, write-through mode commits anything left dirty (pending mutations
   * or lazy expiry cleanups) in one coalesced atomic write.
   */
  private finishTableOperation(
    tableName: string,
    queued: Promise<void>,
    release: () => void
  ): void {
    release();

    if (this.state.tableQueues.get(tableName) !== queued) return;

    this.state.tableQueues.delete(tableName);

    if (this.commitDelay === 0 && this.state.dirtyTables.has(tableName)) {
      void this.enqueueFlush(tableName);
    }
  }

  private isExpired(record: DatabaseRecord): boolean {
    if (record.expiration === null) return false;
    return Date.now() >= record.expiration;
  }

  private getDictionary(name: string): ProcessedDictionary;
  private getDictionary(name?: string): ProcessedDictionary | undefined;
  private getDictionary(name?: string): ProcessedDictionary | undefined {
    if (!name) return undefined;

    const dictionary = this.state.dictionaries.get(name);
    if (!dictionary) {
      throw new Error(
        `Dictionary "${name}" not found. Available dictionaries: ${
          Array.from(this.state.dictionaries.keys()).join(', ') || 'none'
        }`
      );
    }

    return dictionary;
  }

  private tablePath(tableName: string): string {
    return join(this.databaseDirectory, tableName);
  }

  private manifestPath(): string {
    return join(this.databaseDirectory, MANIFEST_FILE);
  }

  private lockPath(): string {
    return join(this.databaseDirectory, LOCK_FILE);
  }
}
