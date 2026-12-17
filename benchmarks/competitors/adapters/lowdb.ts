import { join } from 'node:path';
import type { Adapter, Durability, KvInstance } from '../contract.js';

/**
 * lowdb v8: pure-JS JSONL database - writes append one JSON Patch line per
 * update; the file is compacted back to a single line on close. This is the
 * append-only log + replay architecture, in JavaScript, so it runs only in
 * 'fast' mode with its single persistence contract.
 */
export const lowdbAdapter: Adapter = {
  name: 'lowdb',
  moduleLabel: 'lowdb',
  notes: {
    fast: 'JSONL append-only patch log; compacts on close (v8)',
    safe: 'n/a (single persistence contract)',
    default: ''
  },
  modes: ['fast'],

  async probe() {
    try {
      await import('lowdb');
      return true;
    } catch {
      return false;
    }
  },

  async create(_mode: Durability, directory: string): Promise<KvInstance> {
    const filePath = join(directory, 'lowdb.jsonl');
    const { open } = await import('lowdb');

    let db: any;

    const openDb = () => {
      db = open(filePath, {});
    };
    openDb();

    return {
      async seed(entries) {
        for (let offset = 0; offset < entries.length; offset += 1000) {
          const slice = entries.slice(offset, offset + 1000);
          db.update((draft: Record<string, unknown>) => {
            for (const [key, value] of slice) draft[key] = value;
          });
        }
      },

      async put(key, value) {
        db.update((draft: Record<string, unknown>) => {
          draft[key] = value;
        });
      },

      async get(key) {
        return db.data[key];
      },

      async count() {
        return Object.keys(db.data).length;
      },

      async close() {
        db.close();
        db = undefined;
      },

      async reopen() {
        db.close();
        openDb();
      }
    };
  }
};
