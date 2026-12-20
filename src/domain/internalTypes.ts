import type { FileHandle } from 'node:fs/promises';

import type { ProcessedDictionary } from '../interfaces/Dictionary';
import type { DatabaseRecord } from '../interfaces';
import type { MANIFEST_FORMAT } from './constants';

/**
 * Tracks the in-memory state of one table with pending (not yet flushed) mutations.
 * `before` is the table state at the start of the current flush batch, used to
 * roll memory (and, best effort, disk) back if the batch fails to persist.
 */
export interface DirtyTable {
  before: Map<string, DatabaseRecord<any>> | undefined;
}

/**
 * A pending or running table flush. `ticket` is a monotonically increasing
 * operation counter: a flush covers exactly those mutations whose queue slot
 * was enqueued before the flush itself, i.e. all mutations with a lower
 * ticket value. Mutating operations await the flush whose ticket is greater
 * than their own, which preserves the guarantee that a resolved write is on
 * disk while letting concurrent writes share one atomic commit.
 */
export interface FlushJob {
  promise: Promise<void>;
  ticket: number;
}

export interface SharedDatabaseState {
  data: Map<string, Map<string, DatabaseRecord<any>>>;
  tableNames: Set<string>;
  tableQueues: Map<string, Promise<void>>;
  dictionaries: Map<string, ProcessedDictionary>;
  lockHandle?: FileHandle;
  refCount: number;
  loaded: boolean;
  dirtyTables: Map<string, DirtyTable>;
  flushJobs: Map<string, FlushJob>;
  persistedTableNames: Set<string>;
  ticketSeq: number;
  flushTimer?: ReturnType<typeof setTimeout>;
  /**
   * The encryption key this directory is open with in this process, if any.
   * Shared so every instance on the same directory agrees on it — a missing
   * or mismatched key is a hard error, never a silent downgrade.
   */
  encryptionKey?: Buffer;
}

export interface NormalizedWriteOptions {
  expiration: number | null;
  dictionaryName?: string;
  durable: boolean;
}

export interface SerializedManifest {
  format: typeof MANIFEST_FORMAT;
  tables: string[];
}
