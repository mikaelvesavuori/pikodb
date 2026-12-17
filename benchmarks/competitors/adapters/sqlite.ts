import { join } from 'node:path';
import type { Adapter, Durability, KvInstance } from '../contract.js';

/**
 * better-sqlite3: synchronous C binding over SQLite, used idiomatically:
 * prepared statements, WAL journaling, bulk work inside transactions.
 *
 * fast = WAL + synchronous=NORMAL (the common production default).
 * safe = WAL + synchronous=FULL (fsync on commit).
 */
export const sqliteAdapter: Adapter = {
  name: 'better-sqlite3',
  moduleLabel: 'better-sqlite3',
  notes: {
    fast: 'WAL, synchronous=NORMAL',
    safe: 'WAL, synchronous=FULL',
    default: ''
  },
  modes: ['fast', 'safe'],

  async probe() {
    try {
      await import('better-sqlite3');
      return true;
    } catch {
      return false;
    }
  },

  async create(mode: Durability, directory: string): Promise<KvInstance> {
    const filePath = join(directory, 'kv.sqlite');
    const { default: Database } = await import('better-sqlite3');

    let db: any;
    let insertStmt: any;
    let getStmt: any;
    let countStmt: any;

    const open = () => {
      db = new Database(filePath);
      db.pragma('journal_mode = WAL');
      db.pragma(mode === 'safe' ? 'synchronous = FULL' : 'synchronous = NORMAL');
      db.exec(
        'CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)'
      );
      insertStmt = db.prepare('INSERT OR REPLACE INTO kv (key, value) VALUES (?, ?)');
      getStmt = db.prepare('SELECT value FROM kv WHERE key = ?');
      countStmt = db.prepare('SELECT COUNT(*) AS count FROM kv');
    };
    open();

    return {
      async seed(entries) {
        const insertAll = db.transaction((rows: [string, unknown][]) => {
          for (const [key, value] of rows)
            insertStmt.run(key, JSON.stringify(value));
        });
        for (let offset = 0; offset < entries.length; offset += 10_000) {
          insertAll(entries.slice(offset, offset + 10_000));
        }
      },

      async put(key, value) {
        insertStmt.run(key, JSON.stringify(value));
      },

      async get(key) {
        const row = getStmt.get(key);
        return row ? JSON.parse(row.value) : undefined;
      },

      async count() {
        return countStmt.get().count;
      },

      async close() {
        db.close();
        db = undefined;
      },

      async reopen() {
        db.close();
        open();
      }
    };
  }
};
