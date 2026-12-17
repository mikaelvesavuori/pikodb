import { join } from 'node:path';
import type { Adapter, Durability, KvInstance } from '../contract.js';

/**
 * lmdb (kriszyp's lmdb-js): native LMDB mmap B+tree binding.
 * Values are stored as JSON strings so serialization cost is comparable to
 * the other adapters. Bulk seed uses one synchronous transaction (the
 * idiomatic path); single writes use the awaited put API, which resolves at
 * commit boundaries.
 */
export const lmdbAdapter: Adapter = {
  name: 'lmdb',
  moduleLabel: 'lmdb',
  notes: {
    fast: 'default engine settings; awaited writes resolve at commit boundaries',
    safe: 'n/a (single persistence contract)',
    default: ''
  },
  modes: ['fast'],

  async probe() {
    try {
      await import('lmdb');
      return true;
    } catch {
      return false;
    }
  },

  async create(_mode: Durability, directory: string): Promise<KvInstance> {
    const { open } = await import('lmdb');

    let db: any;

    const openDb = () => {
      db = open({
        path: join(directory, 'lmdb'),
        name: 'kv',
        mapSize: 2 * 1024 * 1024 * 1024
      });
    };
    openDb();

    return {
      async seed(entries) {
        db.transactionSync(() => {
          for (const [key, value] of entries)
            db.putSync(key, JSON.stringify(value));
        });
      },

      async put(key, value) {
        await db.put(key, JSON.stringify(value));
      },

      async get(key) {
        const raw = db.get(key);
        return raw === undefined ? undefined : JSON.parse(raw);
      },

      async count() {
        let total = 0;
        for (const _entry of db.getRange({})) total++;
        return total;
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
