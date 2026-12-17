# Comparative benchmarks (dev-only)

Opt-in benchmark suite comparing PikoDB against four embedded-database
archetypes. Nothing in this directory ships with the `pikodb` package or is
required to develop PikoDB - the third-party engines live in this folder's
own `package.json` and must be installed deliberately.

## Run

```bash
npm install            # inside benchmarks/competitors/
npm run bench:competitors   # from the repo root
```

Engines that are not installed (or fail to build) are skipped with a notice;
the suite always exits with the rows it could measure.

## Competing engines

| Engine | Archetype | What the comparison shows |
|--------|-----------|---------------------------|
| PikoDB | In-memory Map + coalesced JSON table snapshots | Home team, measured like everyone else |
| lowdb v8 | JSONL append-only patch log (pure JS), compacts on close | The append-only + replay architecture ChatGPT pitched, as a real library |
| better-sqlite3 | Native SQL engine (WAL) | How much throughput a full C engine buys |
| classic-level (LevelDB) | Native LSM log+compaction KV | The same append-only pitch with a C++ LSM engine behind it |
| lmdb | Native mmap B+tree | The practical ceiling for persistent reads |

Deliberately excluded: RocksDB (no maintained Node binding), Redis
(client-server, not embedded), TinyBase (reactive tabular in-memory store, a
category error for this comparison).

## Methodology - read before quoting numbers

1. **Identical surface, idiomatic engines.** Every adapter exposes the same
   six operations (bulk seed, put, get, count, close, reopen) and each engine
   is driven the way its own documentation recommends: SQLite uses prepared
   statements inside transactions with WAL; LevelDB uses `batch()` for bulk;
   lowdb uses its write-per-change API; LMDB uses its async-commit default.
   Adapters are ~60 lines each in `adapters/` - audit them, that's the point.
2. **Equal durability contracts.** Engines are run in `fast` and (where the
   engine supports two real durability contracts) `safe` modes, and every
   row is labeled. Comparing PikoDB's no-fsync mode against SQLite's
   `synchronous=FULL` would be malpractice; the suite does not do it.
3. **Serialization is normalized to the engine's native path.** PikoDB and
   lowdb persist JSON natively; the SQLite and LMDB adapters store JSON
   strings (no fancier encoding), classic-level uses its `json` value
   encoding.
4. **Wall-clock phases, no warm-up theatrics.** Bulk seed, awaited sequential
   writes, concurrent write burst, mixed read/write, concurrent random reads,
   plus two cold-restart phases (reopen + one read, and reopen + full scan).
   At 100k records, sequential-write sampling drops to 25 ops because each
   snapshot-model commit is O(table); ops/s stays comparable since it is a
   rate.
5. **Same process, same machine, warm FS cache for restart phases.**
   "Cold restart" means cold handles and cold in-process state - the OS page
   cache is warm for every engine equally, in-process, which is the
   realistic serverless-restart scenario.

## How to interpret (i.e., the rows that will not favor us)

- better-sqlite3 will beat PikoDB on bulk insert and likely on large-table
  write throughput. It is a C engine with a transactional WAL; that is what
  it is for.
- lmdb will beat everyone on reads. mmap B+tree zero-copy reads are the
  ceiling.
- PikoDB should lead (or tie) on: cold restart against the LSM store,
  anything involving concurrent single-key writes, and - the claim the
  library actually makes - delivered functionality per byte of dependency
  (zero native deps, one small pure-JS package).
- lowdb v8 is itself an append-only log: per-write cost is one appended
  patch line, and a *clean* close compacts the file first (which is what
  the restart phases measure). Its rows do not describe the old
  whole-file-rewrite lowdb, and they no longer describe old PikoDB either -
  group commit made that model obsolete here too.

Read the read columns as contracts, not just costs:

- PikoDB `get()` returns a deep clone: two mutating objects - your original
  and the thing you read back - can never corrupt the database. That
  isolation is paid on every read and is priced into its rows.
- lowdb returns a live read-only internal view (a Proxy over its own
  state); its spectacular read numbers are real but buy you zero-copy
  internals instead of isolated values.
- lmdb's sequential-write column measures an `await`ed `put` per write,
  which resolves at commit boundaries (~4 ms). Concurrent writes coalesce
  (see its burst column); a driver using `putSync` inside transactions will
  see considerably more.
- better-sqlite3 is synchronous by design, so its "concurrent" burst is
  sequential synchronous execution; that is its real single-thread ceiling.

Numbers from this suite are reproducible with two commands on a declared
machine; that is the only claim being made. If a row matters to your
decision, run it yourself before believing anyone - including us.

## Footprint (space, disk, hardware)

`npm run bench:footprint` measures how much memory and disk each engine
demands to hold the same 100,000-record dataset, one fresh process per
engine. Static sizes below were measured on 2026-12-08 with the versions in
`package.json`; re-run both this suite and `npm pack --dry-run <pkg>` to
verify on your machine.

### Size of what you ship

| Engine | Published tarball | Installed (node_modules) | Engine code to audit |
|--------|-----------------:|-------------------------:|--------------------:|
| PikoDB | **34.6 kB** | **~156 kB**, **0 dependencies** | **~2,200 lines** TypeScript |
| lowdb | 15.0 kB | 96 kB, 0 dependencies | ~900 lines JavaScript |
| lmdb | 626.2 kB | ~5.6 MB | ~43,000 lines C/C++ |
| classic-level (LevelDB) | 2.4 MB | ~6.9 MB | ~24,000 lines C++ (+ JS) |
| better-sqlite3 (SQLite) | 11.6 MB | **~29 MB** | ~271,000 lines C (+ C++/JS) |

The PikoDB engine minifies + gzips to **6.8 kB** (published build, no
tree-shaking; an esbuild bundle importing only `PikoDB` measures **6.3 kB**,
because unused exports drop and type imports erase). There is no build step,
no prebuild matrix, and nothing native that can break on a Node or OS
upgrade.

### Memory and data on disk (100k records resident)

From a typical `bench:footprint` run (Apple M4 Pro, Node 24):

| Engine | RSS delta (load peak) | Live heap after GC | Data on disk |
|--------|----------------------:|-------------------:|-------------:|
| PikoDB | +389 MB | 33.6 MB | 14.0 MB |
| lowdb | +100 MB | 27.7 MB | 10.0 MB |
| better-sqlite3 | +53 MB | 7.4 MB | 18.1 MB |
| classic-level (LevelDB) | +59 MB | 7.7 MB | 3.3 MB |
| lmdb | +65 MB | 8.2 MB | 21.3 MB |

How to read this without fooling yourself:

- PikoDB stores the dataset **in the JavaScript heap by design** - that is
  why its reads are pure-memory Map lookups. Its live heap (33.6 MB for
  ~10 MB of raw data) is the honest cost of that architecture; native
  engines keep their data in C++/page-cache space the OS can reclaim, which
  makes their "live heap" columns look smaller to a Node-side measurement.
- The RSS "load peak" for the JS engines includes V8 garbage from deep
  cloning during bulk import that has been collected but whose pages V8
  does not return to the OS promptly. If you bulk-load inside a tight
  memory budget, chunk it (`writeMany` per chunk); the live-heap column is
  the steady state.
- LevelDB's 3.3 MB on disk is snappy compressing a deliberately repetitive
  benchmark payload; realistic data compresses less. PikoDB's 14.0 MB is
  plain JSON - reducible with dictionary compression, and readable with
  `cat`.

### Import cost (the consumer's side of the story)

Measured against the real published package (`examples/import-cost.ts` in
the repo root area is the reproduction file; Node 24, Apple M4 Pro):

| Metric | Value |
|---|---:|
| `import 'pikodb'` in a fresh Node process | ~5 ms |
| RSS over a bare Node process to hold the imported engine | ~+5 MB |
| esbuild bundle of the example, minified + gzipped | ~6.3 kB (tree-shaken) |
| Type-only imports (`import type {...}`) | erased by the bundler |

Reproduce: `npm install pikodb`, then `npx tsx examples/import-cost.ts` to
run it, `npx esbuild examples/import-cost.ts --bundle --minify --format=esm
--platform=node | gzip | wc -c` to weigh it, and
`node -e "const t=performance.now(); import('pikodb').then(()=>console.log(performance.now()-t))"`
to time the import.
