/**
 * Write-path benchmark for PikoDB.
 *
 * Compares the default write-through mode (with coalesced commits) against
 * the deferred mode (`commitDelay`) for sequential and concurrent writes on
 * small and large tables, plus read throughput.
 *
 * Run with: npm run bench
 */
import { rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

import { PikoDB } from '../src/index.js';

const ROOT = join(tmpdir(), `pikodb-bench-${Date.now()}`);
const TABLE = 'bench';

interface Result {
  label: string;
  ops: number;
  ms: number;
}

function createDb(name: string, commitDelay?: number): PikoDB {
  return new PikoDB({
    databaseDirectory: join(ROOT, name),
    commitDelay
  });
}

async function seed(db: PikoDB, records: number): Promise<void> {
  for (let batch = 0; batch < records; batch += 1000) {
    const entries = Array.from(
      { length: Math.min(1000, records - batch) },
      (_, i) => ({
        key: `seed-${batch + i}`,
        value: { id: batch + i, payload: 'x'.repeat(64) }
      })
    );
    await db.writeMany(TABLE, entries);
  }
}

async function sequentialWrites(db: PikoDB, count: number): Promise<void> {
  for (let i = 0; i < count; i++) {
    await db.write(TABLE, `key-${i}`, { id: i, payload: 'y'.repeat(64) });
  }
}

async function concurrentWrites(db: PikoDB, count: number): Promise<void> {
  await Promise.all(
    Array.from({ length: count }, (_, i) =>
      db.write(TABLE, `key-${i}`, { id: i, payload: 'y'.repeat(64) })
    )
  );
}

async function randomReads(db: PikoDB, count: number, keys: number): Promise<void> {
  await Promise.all(
    Array.from({ length: count }, () =>
      db.get(TABLE, `key-${Math.floor(Math.random() * keys)}`)
    )
  );
}

async function measure(label: string, ops: number, fn: () => Promise<void>): Promise<Result> {
  const start = process.hrtime.bigint();
  await fn();
  const ms = Number(process.hrtime.bigint() - start) / 1e6;
  return { label, ops, ms };
}

function printRow(result: Result): void {
  const opsPerSecond = Math.round((result.ops / result.ms) * 1000);
  console.log(
    `| ${result.label.padEnd(62)} | ${String(result.ops).padStart(7)} | ${result.ms
      .toFixed(0)
      .padStart(7)} ms | ${String(opsPerSecond).padStart(10)} |`
  );
}

async function benchTableSize(
  size: number,
  sequentialOps: number,
  concurrentOps: number,
  readOps: number
): Promise<Result[]> {
  const results: Result[] = [];

  const writeThrough = createDb(`writeThrough-${size}`);
  await writeThrough.start();
  await seed(writeThrough, size);
  await writeThrough.flush();
  await writeThrough.close();

  const deferred = createDb(`deferred-${size}`, 20);
  await deferred.start();
  await seed(deferred, size);

  const wt = createDb(`writeThrough-${size}`);
  await wt.start();
  results.push(
    await measure(
      `writeThrough: ${sequentialOps} sequential writes (${size} recs)`,
      sequentialOps,
      () => sequentialWrites(wt, sequentialOps)
    ),
    await measure(
      `writeThrough: ${concurrentOps} concurrent writes (${size} recs)`,
      concurrentOps,
      () => concurrentWrites(wt, concurrentOps)
    ),
    await measure(
      `writeThrough: ${readOps} random reads (${size} recs)`,
      readOps,
      () => randomReads(wt, readOps, concurrentOps)
    )
  );
  await wt.close();

  results.push(
    await measure(
      `deferred(20ms): ${sequentialOps} sequential writes (${size} recs)`,
      sequentialOps,
      () => sequentialWrites(deferred, sequentialOps)
    ),
    await measure(
      `deferred(20ms): ${concurrentOps} concurrent writes (${size} recs)`,
      concurrentOps,
      () => concurrentWrites(deferred, concurrentOps)
    )
  );

  await deferred.flush();
  await deferred.close();
  return results;
}

async function main(): Promise<void> {
  console.log('PikoDB write-path benchmark: write-through vs deferred\n');
  console.log('| Scenario                                                          |     ops |    time |     ops/s |');
  console.log('|-------------------------------------------------------------------|---------|---------|-----------|');

  const small = await benchTableSize(1_000, 200, 1_000, 5_000);
  for (const result of small) printRow(result);
  console.log('|-------------------------------------------------------------------|---------|---------|-----------|');

  const large = await benchTableSize(20_000, 100, 1_000, 5_000);
  for (const result of large) printRow(result);

  rmSync(ROOT, { recursive: true, force: true });
}

void main().catch((error) => {
  console.error(error);
  rmSync(ROOT, { recursive: true, force: true });
  process.exitCode = 1;
});
