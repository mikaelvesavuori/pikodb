import type { Adapter, Durability, KvInstance } from '../contract.js';

/**
 * classic-level: the maintained LevelDB binding (LSM, log + compaction).
 * Used idiomatically: batch() for bulk, per-op put/get otherwise.
 * LevelDB has one persistence contract (its own WAL handling), so it runs
 * only in 'fast' mode.
 */
export const levelAdapter: Adapter = {
  name: 'classic-level (LevelDB)',
  moduleLabel: 'classic-level',
  notes: {
    fast: 'default engine settings (LSM WAL per engine policy)',
    safe: 'n/a (single persistence contract)',
    default: ''
  },
  modes: ['fast'],

  async probe() {
    try {
      await import('classic-level');
      return true;
    } catch {
      return false;
    }
  },

  async create(_mode: Durability, directory: string): Promise<KvInstance> {
    const { ClassicLevel } = await import('classic-level');

    let db: any;

    const open = async () => {
      db = new ClassicLevel(directory, { valueEncoding: 'json' });
      await db.open();
    };
    await open();

    return {
      async seed(entries) {
        for (let offset = 0; offset < entries.length; offset += 10_000) {
          await db.batch(
            entries.slice(offset, offset + 10_000).map(([key, value]) => ({
              type: 'put',
              key: String(key),
              value
            }))
          );
        }
      },

      async put(key, value) {
        await db.put(key, value);
      },

      async get(key) {
        try {
          return await db.get(key);
        } catch {
          return undefined;
        }
      },

      async count() {
        let total = 0;
        for await (const _key of db.keys()) total++;
        return total;
      },

      async close() {
        await db.close();
        db = undefined;
      },

      async reopen() {
        await db.close();
        await open();
      }
    };
  }
};
