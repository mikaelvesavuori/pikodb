import type { DatabaseRecord, WriteEntry, WriteOptions } from '../interfaces';
import type { PikoDB } from './PikoDB';

export class PikoTable<T = any> {
  constructor(
    private readonly database: PikoDB,
    private readonly tableName: string
  ) {}

  write(
    key: string,
    value: T,
    options?: number | WriteOptions,
    dictionaryName?: string
  ): Promise<boolean> {
    return this.database.write(
      this.tableName,
      key,
      value,
      options,
      dictionaryName
    );
  }

  writeMany(entries: Iterable<WriteEntry<T>>): Promise<boolean> {
    return this.database.writeMany(this.tableName, entries);
  }

  get(key: string): Promise<T | undefined> {
    return this.database.get<T>(this.tableName, key) as Promise<T | undefined>;
  }

  getRecord(key: string): Promise<DatabaseRecord<T> | undefined> {
    return this.database.getRecord<T>(this.tableName, key);
  }

  has(key: string): Promise<boolean> {
    return this.database.has(this.tableName, key);
  }

  update(
    key: string,
    updater: (current: T | undefined) => T,
    options?: WriteOptions
  ): Promise<boolean> {
    return this.database.update(this.tableName, key, updater, options);
  }

  compareAndSwap(
    key: string,
    expectedValue: T | undefined,
    nextValue: T,
    options?: WriteOptions
  ): Promise<boolean> {
    return this.database.compareAndSwap(
      this.tableName,
      key,
      expectedValue,
      nextValue,
      options
    );
  }

  delete(key: string): Promise<boolean> {
    return this.database.delete(this.tableName, key);
  }

  deleteMany(keys: Iterable<string>): Promise<number> {
    return this.database.deleteMany(this.tableName, keys);
  }

  size(): Promise<number> {
    return this.database.getTableSize(this.tableName);
  }

  keys(): Promise<string[]> {
    return this.database.keys(this.tableName);
  }

  values(): Promise<T[]> {
    return this.database.values<T>(this.tableName);
  }

  entries(): Promise<[string, T][]> {
    return this.database.entries<T>(this.tableName);
  }

  cleanupExpired(): Promise<number> {
    return this.database.cleanupExpired(this.tableName);
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<[string, T]> {
    // Mikro's profile prices asyncgen yield-star out (loud refusal); this
    // delegation is behavior-identical and keeps pikodb runnable there.
    for await (const entry of this.database.iterate<T>(this.tableName))
      yield entry;
  }
}
