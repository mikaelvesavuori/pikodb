import { PikoDB } from '../../../src/index.ts';
import type { Adapter, Durability, KvInstance } from '../contract.js';

/**
 * PikoDB: in-memory Map + coalesced atomic table snapshots (JSON).
 *
 * fast = default write-through with group commit, no fsync.
 * safe = durableWrites (fsync per coalesced commit).
 */
export const pikodbAdapter: Adapter = {
  name: 'PikoDB',
  moduleLabel: 'pikodb (local)',
  notes: {
    fast: 'write-through, coalesced commits, no fsync',
    safe: 'write-through, coalesced commits, fsync per commit',
    default: ''
  },
  modes: ['fast', 'safe'],

  async probe() {
    return true;
  },

  async create(mode: Durability, directory: string): Promise<KvInstance> {
    const openDb = () =>
      new PikoDB({
        databaseDirectory: directory,
        durableWrites: mode === 'safe'
      });

    let db = openDb();
    await db.start();

    return {
      async seed(entries) {
        for (let offset = 0; offset < entries.length; offset += 1000) {
          const slice = entries.slice(offset, offset + 1000);
          const ok = await db.writeMany(
            'kv',
            slice.map(([key, value]) => ({ key: String(key), value }))
          );
          if (!ok) throw new Error('PikoDB seed writeMany failed');
        }
      },

      async put(key, value) {
        const ok = await db.write('kv', key, value);
        if (!ok) throw new Error('PikoDB write failed');
      },

      async get(key) {
        return db.get('kv', key);
      },

      async count() {
        return db.getTableSize('kv');
      },

      async close() {
        await db.close();
      },

      async reopen() {
        await db.close();
        db = openDb();
        await db.start();
      }
    };
  }
};
