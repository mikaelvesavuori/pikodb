/**
 * Shared contract for all benchmark adapters. Every engine is benchmarked
 * through the same tiny KV surface, driven by identical workloads on the same
 * machine in the same process.
 */

export type Durability = 'fast' | 'safe';

export interface OpPlan {
  /** Awaited single-key writes, one at a time. */
  sequential: number;
  /** Single-key writes issued concurrently (Promise.all). */
  burst: number;
  /** Interleaved concurrent reads and writes. */
  mixed: number;
  /** Concurrent random single-key reads. */
  reads: number;
}

export const DEFAULT_PLAN: OpPlan = {
  sequential: 100,
  burst: 1000,
  mixed: 500,
  reads: 5000
};

export const VALUE_PAYLOAD = 'x'.repeat(64);

export function makeValue(id: number): { id: number; payload: string } {
  return { id, payload: VALUE_PAYLOAD };
}

export interface KvInstance {
  /** Bulk-load records using the engine's idiomatic batch path. */
  seed(entries: [string, unknown][]): Promise<void>;
  /** One single-key write, the engine's idiomatic per-op path. */
  put(key: string, value: unknown): Promise<void>;
  /** One single-key read. */
  get(key: string): Promise<unknown>;
  /** Count all stored keys (used for the restart-scan metric). */
  count(): Promise<number>;
  /** Close all handles. Must fully release state so a reopen hits disk. */
  close(): Promise<void>;
  /** Reopen the same directory cold (same process, fresh handles). */
  reopen(): Promise<void>;
}

export interface Adapter {
  name: string;
  /** npm package probed; if it cannot be imported, the adapter is skipped. */
  moduleLabel: string;
  /** One-line note on what its persistence configuration means. */
  notes: Record<Durability | 'default', string>;
  modes: Durability[];
  /** Per-engine op clamps (e.g. O(table) persistence models). */
  plan?: Partial<OpPlan>;
  /** Skip sizes above this record count. */
  maxRecords?: number;
  probe(): Promise<boolean>;
  create(mode: Durability, directory: string): Promise<KvInstance>;
}
