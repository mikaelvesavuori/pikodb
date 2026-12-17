/**
 * Footprint benchmark (dev-only): how much memory and disk each engine
 * demands to hold the same dataset.
 *
 * Run: npm run bench:footprint
 *
 * Each engine runs in a fresh child process (so RSS numbers are not
 * contaminated by the previous engine). Every engine loads the same 100,000
 * records (bulk path), settles, and reports:
 *  - RSS delta from "engine imported" to "dataset resident"
 *  - on-disk size of the database directory holding those records
 *
 * Caveats before quoting: JS engines' heap numbers include V8 garbage that
 * has not been collected unless --expose-gc settles it (we try); native
 * engines use mmap/page-cache so part of their RSS is file-backed and
 * evictable. This measures "what the process demands on this machine", not
 * theoretical minimums. Read it as a magnitude comparison, not a knife-edge.
 */
import { spawnSync } from 'node:child_process';
import { mkdirSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const RECORDS = 100_000;

interface FootprintResult {
  engine: string;
  available: boolean;
  rssBaselineMb?: number;
  rssLoadedMb?: number;
  rssDeltaMb?: number;
  heapUsedMb?: number;
  dataDirKb?: number;
  error?: string;
}

function walkDu(directory: string): number {
  let total = 0;
  const stack = [directory];
  while (stack.length > 0) {
    const current = stack.pop();
    if (!current) continue;
    const stats = statSync(current);
    if (stats.isDirectory()) {
      const entries = readdirSync(current, { withFileTypes: true });
      for (const entry of entries) {
        if (entry.name === '.DS_Store') continue;
        stack.push(join(current, entry.name));
      }
    } else {
      total += stats.size;
    }
  }
  return Math.round(total / 1024);
}

async function probeChild(adapterName: string): Promise<void> {
  const { makeValue } = await import('./contract.js');
  const adapters = await import('./adapters/index.js');
  const adapter = adapters.allAdapters.find((a: { name: string }) => a.name === adapterName);
  if (!adapter || !(await adapter.probe())) {
    console.log(JSON.stringify({ engine: adapterName, available: false }));
    return;
  }

  const directory = join(
    tmpdir(),
    `pikodb-footprint-${adapterName.replace(/[^a-z0-9]+/gi, '-')}-${Date.now()}`
  );
  rmSync(directory, { recursive: true, force: true });
  mkdirSync(directory, { recursive: true });

  const settle = async () => {
    await new Promise((resolve) => setTimeout(resolve, 250));
    for (let i = 0; i < 4; i++) {
      if (typeof globalThis.gc === 'function') globalThis.gc();
      await new Promise((resolve) => setTimeout(resolve, 750));
    }
  };

  await settle();
  const baseline = process.memoryUsage();

  const instance = await adapter.create('fast', directory);
  let entries: [string, unknown][] | undefined = Array.from(
    { length: RECORDS },
    (_, i) => [`seed-${i}`, makeValue(i)]
  );
  await instance.seed(entries);
  entries = undefined; // drop the probe's copy so only engine-resident data remains
  const sanity = await instance.get('seed-0');
  if (sanity === undefined) throw new Error('footprint sanity check failed');

  await settle();
  const loaded = process.memoryUsage();
  const dataDirKb = walkDu(directory);

  await instance.close().catch(() => undefined);
  rmSync(directory, { recursive: true, force: true });

  const mb = (bytes: number) =>
    Math.round((bytes / (1024 * 1024)) * 10) / 10;

  console.log(
    JSON.stringify({
      engine: adapterName,
      available: true,
      rssBaselineMb: mb(baseline.rss),
      rssLoadedMb: mb(loaded.rss),
      rssDeltaMb: mb(loaded.rss - baseline.rss),
      heapUsedMb: mb(loaded.heapUsed),
      dataDirKb
    })
  );
}

function runChild(adapterName: string): FootprintResult {
  const script = fileURLToPath(import.meta.url);
  const result = spawnSync(
    process.execPath,
    ['--import', 'tsx', script, adapterName],
    {
      env: { ...process.env, NODE_OPTIONS: '--expose-gc' },
      encoding: 'utf8'
    }
  );
  const line = (result.stdout || '')
    .trim()
    .split('\n')
    .find((candidate) => candidate.startsWith('{'));
  if (!line) {
    return {
      engine: adapterName,
      available: false,
      error: (result.stderr || result.stdout || 'no output').trim().slice(0, 200)
    };
  }
  return JSON.parse(line) as FootprintResult;
}

async function main(): Promise<void> {
  const arg = process.argv[2];
  const adaptersModule = await import('./adapters/index.js');

  if (arg) {
    await probeChild(arg);
    return;
  }

  console.log(
    `PikoDB footprint benchmark - ${RECORDS.toLocaleString()} records resident, fresh process per engine`
  );
  console.log(
    `node ${process.version} | ${process.platform} ${process.arch}\n`
  );

  const results: FootprintResult[] = [];
  for (const adapter of adaptersModule.allAdapters) {
    process.stderr.write(`measuring ${adapter.name}...\n`);
    results.push(runChild(adapter.name));
  }

  console.log('\n| Engine | RSS delta (load peak) | Live heap after GC | Data on disk |');
  console.log('|--------|----------------------:|-------------------:|-------------:|');
  for (const r of results) {
    if (!r.available) {
      const reason = r.error ? ` - ${r.error}` : 'not installed';
      console.log(`| ${r.engine} | skipped${reason ? '' : ''} | | |`);
      if (r.error) process.stderr.write(`  ${r.engine}: ${r.error}\n`);
      continue;
    }
    console.log(
      `| ${r.engine} | +${r.rssDeltaMb} MB (baseline ${r.rssBaselineMb} MB) | ${r.heapUsedMb} MB | ${r.dataDirKb} KB |`
    );
  }

  console.log(
    '\nMemory semantics differ between engines: native stores keep part of their\n' +
      'working set in mmap/file-backed pages the OS can evict; the V8 heap\n' +
      'cannot. Use these numbers for magnitude, and re-run on your target\n' +
      'hardware before making claims (npm run bench:footprint).'
  );
}

void main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
