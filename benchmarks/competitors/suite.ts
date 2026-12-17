/**
 * PikoDB comparative benchmark suite (dev-only, opt-in third-party deps).
 *
 * Run: npm run bench:competitors
 * Engines whose npm package is not installed are skipped gracefully.
 *
 * Methodology (see README.md in this directory before quoting numbers):
 * - Identical KV workloads through a per-engine idiomatic adapter.
 * - Two durability configurations where the engine supports them.
 * - p50-style wall-clock measurement per phase; restart phases are latency.
 */
import { mkdirSync, rmSync } from 'node:fs';
import { cpus, tmpdir } from 'node:os';
import { join } from 'node:path';

import {
  DEFAULT_PLAN,
  makeValue,
  type Adapter,
  type Durability,
  type KvInstance,
  type OpPlan
} from './contract.js';
import { pikodbAdapter } from './adapters/pikodb.js';
import { lowdbAdapter } from './adapters/lowdb.js';
import { sqliteAdapter } from './adapters/sqlite.js';
import { levelAdapter } from './adapters/level.js';
import { lmdbAdapter } from './adapters/lmdb.js';

const SIZES = [1_000, 20_000, 100_000];
const ADAPTERS: Adapter[] = [
  pikodbAdapter,
  lowdbAdapter,
  sqliteAdapter,
  levelAdapter,
  lmdbAdapter
];

const ROOT = join(tmpdir(), `pikodb-competitors-${Date.now()}`);

interface PhaseResult {
  ms: number;
}

function measured(fn: () => Promise<void>): Promise<PhaseResult> {
  const start = process.hrtime.bigint();
  return fn().then(() => ({ ms: Number(process.hrtime.bigint() - start) / 1e6 }));
}

function resolvePlan(adapter: Adapter): OpPlan {
  return { ...DEFAULT_PLAN, ...adapter.plan };
}

function opsPerSecond(ops: number, ms: number): string {
  if (ms <= 0) return 'inf';
  return String(Math.round((ops / ms) * 1000));
}

function cell(ops: number, result: PhaseResult): string {
  return `${opsPerSecond(ops, result.ms)} ops/s`;
}

async function runWorkloads(
  instance: KvInstance,
  size: number,
  plan: OpPlan
): Promise<{
  seed: PhaseResult;
  sequential: PhaseResult;
  burst: PhaseResult;
  mixed: PhaseResult;
  reads: PhaseResult;
  restartRead: PhaseResult;
  restartScan: PhaseResult;
}> {
  const entries: [string, unknown][] = Array.from(
    { length: size },
    (_, i) => [`seed-${i}`, makeValue(i)]
  );

  const seed = await measured(() => instance.seed(entries));

  const sequential = await measured(async () => {
    for (let i = 0; i < plan.sequential; i++)
      await instance.put(`w-${i}`, makeValue(i));
  });

  const burst = await measured(() =>
    Promise.all(
      Array.from({ length: plan.burst }, (_, i) =>
        instance.put(`b-${i}`, makeValue(i))
      )
    )
  );

  const mixed = await measured(() =>
    Promise.all(
      Array.from({ length: plan.mixed }, (_, i) =>
        i % 3 === 2
          ? instance.put(`m-${i % size}`, makeValue(i))
          : instance.get(`seed-${Math.floor(Math.random() * size)}`)
      )
    )
  );

  const reads = await measured(() =>
    Promise.all(
      Array.from({ length: plan.reads }, () =>
        instance.get(`seed-${Math.floor(Math.random() * size)}`)
      )
    )
  );

  const restartRead = await measured(async () => {
    await instance.reopen();
    const value = await instance.get('seed-0');
    if (value === undefined) throw new Error('restartRead sanity check failed');
  });

  const restartScan = await measured(async () => {
    await instance.reopen();
    const total = await instance.count();
    if (total < size) throw new Error(`restartScan sanity check failed: ${total} < ${size}`);
  });

  return {
    seed,
    sequential,
    burst,
    mixed,
    reads,
    restartRead,
    restartScan
  };
}

interface Row {
  adapter: string;
  mode: Durability;
  size: number;
  plan: OpPlan;
  results: Awaited<ReturnType<typeof runWorkloads>>;
}

async function main(): Promise<void> {
  console.log('PikoDB comparative benchmark suite');
  console.log(
    `node ${process.version} | ${process.platform} ${process.arch} | ${cpus()[0]?.model ?? 'unknown cpu'}`
  );
  console.log(
    `Values: { id: number, payload: 64 chars } | sequential ops reduced to 25 at 100k records (per-op cost sampling)\n`
  );

  const available: Adapter[] = [];
  for (const adapter of ADAPTERS) {
    if (await adapter.probe()) {
      available.push(adapter);
    } else {
      console.log(
        `skipping ${adapter.name}: "${adapter.moduleLabel}" is not installed (npm install inside benchmarks/competitors/)`
      );
    }
  }
  console.log();

  const rows: Row[] = [];

  for (const adapter of available) {
    for (const mode of adapter.modes) {
      const plan = resolvePlan(adapter);

      for (const size of SIZES) {
        if (adapter.maxRecords !== undefined && size > adapter.maxRecords) {
          console.log(
            `skipping ${adapter.name} (${mode}) at ${size.toLocaleString()} records: adapter budget`
          );
          continue;
        }

        const directory = join(
          ROOT,
          `${adapter.name.replace(/[^a-z0-9]+/gi, '-')}-${mode}-${size}`
        );
        rmSync(directory, { recursive: true, force: true });
        // PikoDB creates its own directory in the constructor; every other
        // engine expects the parent of its data file to exist.
        mkdirSync(directory, { recursive: true });

        const instance = await adapter.create(mode, directory);
        const perSizePlan: OpPlan = {
          ...plan,
          sequential: size >= 100_000 ? Math.min(plan.sequential, 25) : plan.sequential
        };

        let results: Awaited<ReturnType<typeof runWorkloads>>;
        try {
          results = await runWorkloads(instance, size, perSizePlan);
        } finally {
          await instance.close().catch(() => undefined);
          rmSync(directory, { recursive: true, force: true });
        }

        rows.push({ adapter: adapter.name, mode, size, plan: perSizePlan, results });
      }
    }
  }

  console.log('\n## Throughput (ops/s; higher is better)\n');
  console.log(
    `| Engine | Mode | Records | Bulk seed | Seq writes | Burst writes | Mixed R/W | Reads |`
  );
  console.log(`|--------|------|--------:|----------:|-----------:|-------------:|----------:|------:|`);
  for (const row of rows) {
    const { results, plan } = row;
    console.log(
      `| ${row.adapter} | ${row.mode} | ${row.size.toLocaleString()} | ${results.seed.ms.toFixed(0)} ms | ${cell(plan.sequential, results.sequential)} | ${cell(plan.burst, results.burst)} | ${cell(plan.mixed, results.mixed)} | ${cell(plan.reads, results.reads)} |`
    );
  }

  console.log('\n## Cold restart (ms; lower is better)\n');
  console.log(`| Engine | Mode | Records | Reopen + 1 read | Reopen + full scan |`);
  console.log(`|--------|------|--------:|----------------:|-------------------:|`);
  for (const row of rows) {
    const { results } = row;
    console.log(
      `| ${row.adapter} | ${row.mode} | ${row.size.toLocaleString()} | ${results.restartRead.ms.toFixed(0)} ms | ${results.restartScan.ms.toFixed(0)} ms |`
    );
  }

  console.log('\nEngine persistence configurations:');
  const seen = new Set<string>();
  for (const adapter of available) {
    for (const mode of adapter.modes) {
      const label = `${adapter.name} (${mode})`;
      if (seen.has(label)) continue;
      seen.add(label);
      console.log(`  - ${label}: ${adapter.notes[mode]}`);
    }
  }
  console.log(
    '\nReproduce: npm install && npm run bench:competitors (from the repo root).'
  );
  console.log(
    'Methodology and caveats: benchmarks/competitors/README.md - read it before quoting.'
  );

  rmSync(ROOT, { recursive: true, force: true });
}

void main().catch((error) => {
  console.error(error);
  rmSync(ROOT, { recursive: true, force: true });
  process.exitCode = 1;
});
