# PikoDB

**A reliable, simple, fast, no-frills key-value database for Node.js**

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)

---

- **Ultra-light footprint (~6.8 kB gzipped)** with zero runtime dependencies
- **Zero configuration** - works out of the box
- **Group commits** - atomic, ordered table commits with concurrent writes coalesced into one disk write
- **Write-through by default** - every resolved write is on disk; opt into deferred commits with `commitDelay`
- **Multiple named dictionaries** - flexible compression for different data types
- **Strict JSON storage** - values read back exactly as they persist
- **Item versioning** - automatic version tracking
- **Item expiration** - automatic cleanup of expired records
- **Concurrent operation safety** - serializes table writes and guards database directories with a lock file
- **Batch and atomic helpers** - `writeMany`, `deleteMany`, `update`, and `compareAndSwap`
- **Convenient table helpers** - typed table handles, keys, values, entries, async iteration, export/import, and stats
- **Simple architecture** - memory + disk, that's it
- **153 tests** covering crash paths, concurrency, rollback, and corruption quarantine

PikoDB is a pure-JavaScript, zero-dependency engine that serves flat isolated reads upwards of a million operations per second no matter how large the table grows, commits concurrent writes in one atomic batch, and restarts from a 100,000-record table in about 75 ms with no recovery code — a table file is always either the complete old state or the complete new one.

_Want to get started right away? Then go to the [API Reference](#api-reference)._

## Installation

```bash
npm install pikodb
```

## Quick Start

```typescript
import { PikoDB } from 'pikodb';

// Create database instance
const db = new PikoDB({ databaseDirectory: './data' });

// Start the database
await db.start();

// Write data (immediately persisted to disk)
await db.write('users', 'user1', {
  name: 'Alice',
  email: 'alice@example.com',
  age: 30
});

// Read a specific value
const user = await db.get('users', 'user1');
console.log(user); // { name: 'Alice', email: 'alice@example.com', age: 30 }

// Read all values from a table
const allUsers = await db.get('users');
console.log(allUsers); // [['user1', {...}]]

// Atomic update
await db.update('users', 'user1', (user = {
  name: 'Alice',
  email: 'alice@example.com',
  age: 0
}) => ({
  ...user,
  age: user.age + 1
}));

// Delete a value
await db.delete('users', 'user1');

// Always close when done
await db.close();
```

## Design

### Design Goals

PikoDB is built on three architectural pillars: **reliability**, **simplicity**, and **performance**.

- **Simplicity**: No WAL files, no checkpoint complexity, no buffer races. The architecture is straightforward: memory + disk.
- **Reliability**: Completed writes are committed to disk in table order. Failed writes are not published to memory (memory and, best effort, the table file are rolled back), and corrupt known table files are quarantined instead of silently overwritten.
- **Performance**: Fast in-memory reads with efficient disk I/O. Concurrent writes are coalesced into a single atomic commit per batch, so 1,000 concurrent writes to a 20,000-record table cost one serialize + one file write instead of 1,000. Optional dictionary compression and batch writes reduce storage and write amplification further.

### Implementation Details

- A **database** is just a directory containing files (tables).
- Each **table** is a JSON file stored on disk with a small PikoDB format marker — or AES-256-GCM ciphertext when you opt into encryption at rest (see below).
- The database directory has a manifest and lock file managed by PikoDB (the manifest is encrypted with the same key when encryption is enabled).
- Tables are loaded into memory as JavaScript `Map` objects for fast access.
- All write operations use **atomic writes** (temp file → rename).
- Records include automatic versioning and optional expiration timestamps.
- Optional **dictionary compression** reduces storage size by mapping long keys to short keys.

### Why PikoDB?

**It's probably all you need.** Small to medium datasets per table - up to about 100k records - read-heavy workloads, multi-tenant apps with many small tables, and serverless or development environments where zero configuration matters. One caveat that follows from the architecture: tables load eagerly at `start()`, so very large tables do have some real startup latency.

**Explicit durability contracts.** Three modes - write-through by default (a resolved write is on disk), `durableWrites` (fsync per commit), and `commitDelay` (durable at flush points, for throughput) - each documented with exactly what it guarantees and what a crash can cost. Nothing is implied or left to OS-cache ambiguity.

**Group commit mechanics.** Concurrent writes to a table serialize in call order and commit as one batch: 1,000 concurrent writes to a 20,000-record table cost one serialize and one atomic file write, not 1,000. A commit that fails rolls memory back and the rejected writes return `false` - failed writes are never published.

**A simple crash story.** A table file is always the complete old state or the complete new one, by construction of the atomic rename. No WAL to replay, no checkpoints, no compaction machinery, no recovery code path - if the process dies mid-write, the next `start()` loads the last completed snapshot. (Writes may sit in OS cache briefly; for power-loss durability use `durableWrites`, for raw write throughput use `commitDelay` - see Durability & Crash Safety.)

**You can audit it.** The library consists of about 2,200 lines of TypeScript (zero dependencies, zero native code), and table files you can read with `cat` — unless you enable encryption at rest (see below), in which case, audit the key management instead. The same engine also runs byte-identically under the [mikro runtime](https://github.com/mikaelvesavuori/mikro) - the conformance gate diffs the transcripts - which opens deployments Node's native surface cannot reach.

### What PikoDB is not

- **Not SQL, and never will be.**
- **Not the raw write-throughput leader at scale.** SQLite and LevelDB will ingest harder. If a single table takes millions of hot writes, use them; that's what they're for. PikoDB's sequential awaited writes are O(table) per commit by design; `writeMany` and `commitDelay` are the high-throughput paths.
- **Not a range-query engine.** Keys iterate in insertion order; there are no cursors or ordered scans. LevelDB, LMDB, and SQLite own that.
- **Not a multi-key transaction engine.** The atomicity unit is the table — everything within a table is serialized and atomic, and nothing spans tables.

PikoDB's niche is Node environments where a native build is a deployment liability — think of serverless, edge-adjacent, lean containers, Electron — plus dev tools, small-to-medium services, caches with explicit contracts, and any state a human should be able to read with `cat`. If you need to trust your storage layer without becoming a database engineer, this is the database that fits in your head.

### Performance and benchmarks

PikoDB ships a comparative benchmark suite against well-known similar alternatives like lowdb, better-sqlite3 (SQLite), classic-level (LevelDB), and lmdb (LMDB).

The below is from a typical run of `npm run bench:competitors` (methodology and caveats: `benchmarks/competitors/README.md`):

- **Reads hold ~600,000–750,000 ops/s flat** from 1,000 to 100,000 records, with every returned value a deep clone so caller mutations can never corrupt the database. Table growth doesn't slow reads down: hash-map lookups stay O(1) while tree-structured engines sag as they deepen. At 100,000 records, PikoDB reads measure ahead of better-sqlite3's.
- **With durability contracts matched, everyone waits on the same disk.** In fsync-per-commit mode, PikoDB's write throughput lands in the same room as SQLite's `synchronous=FULL`.
- **1,000 concurrent writes to a 20,000-record table commit in ~9 ms** — one serialized batch, one atomic file write.
- **Cold restart from 100,000 records: ~75 ms**, parsing one snapshot. No log replay, because there is no log.
- **Off Node, the numbers hold.** PikoDB runs unchanged under the mikro runtime, and the table below measures every tier of the same workload on both engines. One rule up front: no timing counts until `npm run test:mikro` has confirmed that the two runtimes print the same bytes.

#### PikoDB on Mikro

If you want to use PikoDB with the [mikro](https://github.com/mikaelvesavuori/mikro) runtime, the below performance specs are from a set of runs using a Apple M4 Pro on December 17, 2026. Each side ran the battery five times, and the two engines printed identical output in all ten runs. To rerun them, just use `make piko-bench`.

| PikoDB tier                             |     Node 26 | Mikro v0.1.0 |            Ratio |
|-----------------------------------------|------------:|-------------:|-----------------:|
| JSON parse, 200 records                 |  89.5 µs/op |  106.5 µs/op |     1.19x slower |
| JSON round-trip, 200 records            | 118.0 µs/op |  352.7 µs/op |     2.99x slower |
| SHA-256, 256 bytes (dictionary hashing) |  0.44 µs/op |   0.61 µs/op |     1.39x slower |
| Deferred writes, 10k (`commitDelay`)    |   2.4 µs/op |   22.6 µs/op |      9.4x slower |
| KV lookups, 200 hits                    |   1.0 µs/op |   11.9 µs/op |     11.8x slower |
| Regex-heavy TTL scans                   |  0.03 µs/op |    2.5 µs/op |       84x slower |
| Write-through, 250 commits              |   588 µs/op |    728 µs/op |     1.24x slower |
| Reopen cycles, 25 round-trips           |     5.08 ms |      5.72 ms |     1.13x slower |
| Boot → first durable record             |     43.5 ms |      10.4 ms | **~4.2x faster** |

The six CPU-centric rows pay the interpreter's bill (that is what no JIT costs), while the disk-bound rows - the ones a deployed tool actually lives on - run at par. For pure boot speed, Mikro wins.

This is pretty cool, since Mikro is a pure-JS engine with zero dependencies running within the V8-vs-C constant factor of engines with decades and megabytes of head start, while handing out guarantees most of them don't offer. Where a native engine is faster, it's physics or a different contract. You can find the per-engine adapters in `benchmarks/competitors/adapters/`.

### Footprint and import cost

| Metric                                    |                                                                                                                    Value |
|-------------------------------------------|-------------------------------------------------------------------------------------------------------------------------:|
| Lands in `node_modules`                   |                                                          **~156 kB**, 7 files, **zero dependencies**, no install scripts |
| Published tarball                         |                                                                                        34.6 kB (`npm pack`'s own number) |
| `import 'pikodb'` in a fresh Node process |                                                                                                                  ~3–5 ms |
| RSS to hold the imported engine           |                                                                                          ~+5 MB over a bare Node process |
| Bundled with esbuild, minified + gzipped  |                                                     **~6.3 kB** (~6.8 kB for the whole published build, no tree-shaking) |
| Tree-shaking                              | Drops what you don't import - a bundle importing only `PikoDB` contains no `PikoTable`; type-only imports erase entirely |

For comparison: the native comparison engines install at ~29 MB (better-sqlite3), ~6.9 MB (classic-level), and ~5.6 MB (lmdb). Also, holding the same 100,000-record dataset costs each engine a different amount of memory and disk; `npm run bench:footprint` prints out how those numbers look on your machine.

### Data Model

PikoDB stores strict JSON data: strings, finite numbers, booleans, null, arrays, and plain objects. Values are cloned on write and read, so mutating your original object or a returned object does not mutate the database.

Use ISO strings for dates:

```typescript
await db.write('events', 'launch', {
  at: new Date().toISOString()
});
```

`undefined`, functions, symbols, bigints, sparse arrays, circular objects, `Date` instances, `Map`, `Set`, and class instances are rejected because they do not round-trip as stable JSON.

## Dictionary Compression

PikoDB includes optional dictionary-based compression to reduce storage size. This feature:

- **Compacts metadata** (`value`, `version`, `timestamp`, `expiration`, `dictionaryName`) on disk.
- **Optionally compresses user data** if you provide a dictionary.
- **Supports multiple named dictionaries** for different data types.
- **Works recursively** on nested objects and arrays.
- **Transparent** - you always read/write with original keys.
- **Auto-generates inverse mapping** - provide deflate OR inflate, not both.
- **Detects unsafe mappings** - duplicate mappings and runtime key collisions fail instead of losing fields.

### Compression Savings

Real-world examples:

| Data Type                       | Records | Without Compression | With Compression | Savings |
|---------------------------------|---------|---------------------|------------------|---------|
| Large objects (component specs) | 1       | 1,942 bytes         | 1,742 bytes      | 10.30%  |
| Small metrics                   | 1       | 112 bytes           | 104 bytes        | 7.14%   |
| Batch metrics                   | 1,000   | 110,781 bytes       | 102,781 bytes    | 7.22%   |

**Note**: Everyone gets metadata compaction. Dictionary compression adds additional savings on user data and stores a small dictionary fingerprint so changed mappings are detected.

### Compression Best Practices

```typescript
// ✅ Good: Simple, logical abbreviations
{
  deflate: {
    sensor: 's',
    temperature: 't',
    humidity: 'h',
    timestamp: 'ts'
  }
}

// ✅ Good: Nested keys compressed recursively
{
  deflate: {
    metadata: 'm',
    location: 'l',
    building: 'b'
  }
}
// Input:  { metadata: { location: { building: 'A' } } }
// On disk: { m: { l: { b: 'A' } } }

// ⚠️ Avoid: Keys that exist in your data
// If your data has an "s" field, don't use "s" as compression target
```

### Performance Impact

| Operation              | Impact            | Notes                                 |
|------------------------|-------------------|---------------------------------------|
| **Writes**             | 30-80% slower     | Recursive key transformation overhead |
| **Reads (individual)** | 20-70% **faster** | Smaller files = faster disk I/O       |
| **Reads (bulk)**       | Similar or faster | I/O savings offset decompression      |
| **Storage**            | 10-25% smaller    | Varies by data structure              |

**✅ When to use compression:**

- Read-heavy workloads (individual reads get 20-70% faster)
- Storage-constrained environments
- Metrics/telemetry data (repetitive structures)
- Archival data (write once, read many)

**⚠️ When to skip compression:**

- Write-heavy workloads (writes get 30-80% slower)
- Real-time systems where write latency matters
- Small datasets where storage isn't a concern

## Durability & Crash Safety

### Default Behavior (Fast Writes)

PikoDB uses atomic file operations to ensure **no corruption**, but writes may remain in the OS page cache briefly:

```typescript
const db = new PikoDB({ databaseDirectory: './data' });
// durableWrites: false (default)
```

**Safety guarantees:**

- ✅ **No corruption** - atomic rename ensures consistency
- ✅ **Crash safe** - process/VM crashes won't corrupt data
- ✅ **Fast writes** - no durability overhead
- ⚠️ **Power loss window** - last 5-30 seconds of writes may be lost on power failure

**When to use:**

- ✅ Development and testing
- ✅ Batch jobs and VM workloads (jobs can retry)
- ✅ Caches and non-critical data
- ✅ Applications with external backups

### Maximum Durability (Durable Writes)

For guaranteed persistence against power loss:

```typescript
const db = new PikoDB({
  databaseDirectory: './data',
  durableWrites: true  // Force writes to physical storage
});
```

**How it works:**

1. Writes data to temp file
2. Forces data to physical disk (fsync)
3. Atomically renames temp file to final file
4. Forces directory entry to disk (when supported)

With group commit, the fsync is paid once per coalesced batch instead of once per write, so `durableWrites` also benefits from batching.

**Safety guarantees:**

- ✅ **Maximum durability** - survives power loss
- ✅ **Zero data loss** - every completed write is on disk
- ✅ **No corruption** - atomic rename still ensures consistency
- ❌ **Slower writes** - 10-100x slower depending on storage

**When to use:**

- ✅ Financial transactions
- ✅ Critical audit logs
- ✅ Medical records
- ✅ Any data that cannot be recreated

### Deferred Commits (commitDelay)

For maximum write throughput, opt into durable-at-flush-points semantics instead of durable-per-write:

```typescript
const db = new PikoDB({
  databaseDirectory: './data',
  commitDelay: 10 // Flush pending batches at most every 10 ms
});
```

**How it works:**

1. Writes update the in-memory table immediately and resolve right away
2. A debounced timer flushes all dirty tables in batches
3. `flush()` and `close()` force outstanding batches to disk
4. A per-write `{ durable: true }` option forces an immediate commit for that write

**Contract - read this before enabling:**

- Reads always see the latest written values (memory is the source of truth).
- A write that resolved as `true` is **not yet guaranteed to be on disk**; it becomes durable at the next flush point, at most `commitDelay` milliseconds later.
- A crash may lose the last un-flushed batch - never a partial or corrupt one, because each flush is still a single atomic write.
- Flush errors revert memory to the last durable state and surface on the next operation against the affected table.
- The flush timer does not keep the process alive: call `close()` or `flush()` before exiting, or the trailing batch is lost.

**When to use:**

- ✅ High-volume write workloads (ingest pipelines, metrics, caching)
- ✅ Workloads where losing the last few milliseconds of writes is acceptable
- ❌ Financial transactions or audit trails (use the default or `durableWrites`)

**Benchmarks.** Measured on an Apple M4 Pro; `npm run bench` reruns them on your machine:

| Scenario                                  | One commit per op | Default (write-through) | `commitDelay`        |
|-------------------------------------------|-------------------|-------------------------|----------------------|
| 1,000 concurrent writes, 20k-record table | ~6.3 s (~160 ops/s) | ~9 ms (~115k ops/s)     | ~2 ms (~635k ops/s)  |
| 100 sequential writes, 20k-record table   | ~0.53 s           | ~0.63 s                 | ~1 ms                |
| 5,000 random reads, 20k-record table      | —                 | ~5 ms (~920k ops/s)     | —                    |

**Trade-off comparison:**

| Feature                | Default (fast)             | Durable writes        | Deferred (commitDelay)       |
|------------------------|----------------------------|-----------------------|------------------------------|
| Corruption protection  | ✅ Yes                      | ✅ Yes                 | ✅ Yes                        |
| Process crash safety   | ✅ Yes                      | ✅ Yes                 | ⚠️ Last batch may be lost    |
| VM termination safety  | ✅ Yes                      | ✅ Yes                 | ⚠️ Un-flushed batch lost     |
| Power loss safety      | ⚠️ Partial (OS dependent)  | ✅ Yes                 | ⚠️ Un-flushed batch lost     |
| Resolved write on disk | ✅ Yes                      | ✅ Yes                 | ❌ At flush points            |
| Write performance      | ✅ Fast (coalesced commits) | ❌ 10-100x slower      | ✅ Fastest                    |
| Suitable for           | Jobs, caches, dev/test     | Financial, audit logs | Ingest, metrics, high volume |

### Crash Scenarios

**Process crash (kill -9, exception):**

- Both modes: ✅ No corruption, completed writes safe
- Data loss: Only in-flight writes (microseconds)

**VM shutdown (docker stop, orchestrator kill):**

- Both modes: ✅ No corruption
- Default mode: ⚠️ Last 5-30 seconds may be lost (OS dependent)
- Durable writes: ✅ All writes safe

**Power loss / kernel panic:**

- Both modes: ✅ No corruption
- Default mode: ⚠️ Last 5-30 seconds may be lost
- Durable writes: ✅ All writes safe (filesystem dependent)

**Recommendation**: Use default mode unless you absolutely cannot lose data or re-run failed operations.

## Encryption at Rest

PikoDB can encrypt **everything it writes to disk** — every table file and the manifest — with AES-256-GCM. Memory keeps the same plaintext representation as before; encryption happens at the serialize/deserialize boundary.

```typescript
const db = new PikoDB({
  databaseDirectory: './data',
  encryptionKey: process.env.PIKODB_ENCRYPTION_KEY // 32 bytes, hex or base64
});
```

Generate a key with `openssl rand -hex 32` (or `openssl rand -base64 32`). **Passphrases are rejected on purpose** — they are silently brute-forceable, so key material must be generated.

**What you get:**

- Table files and the manifest become authenticated ciphertext (`magic || iv || GCM tag || ciphertext`), bound to their logical location — a table file swapped to another table, or a table/manifest swap, fails authentication instead of loading.
- Files are written `0600` (tables and manifest) when encryption is enabled.
- **One-way, transparent migration.** On the first `start()` with a key, plaintext tables on disk are loaded and rewritten encrypted in place (atomic rename, so a crash leaves either the old or the new file — never a torn one). The migration is immediate, not "on the next write", and is logged to stdout.
- **Fail-closed everywhere.** A wrong key, a tampered ciphertext, or a missing key on an encrypted directory refuses to boot with a clear error. It never falls back to plaintext, never deletes or quarantines data, and never silently loads partial results.
- TTLs, dictionary compression, batch writes, `commitDelay`, `durableWrites`, export/import all work unchanged (exports are decrypted JSON by design — they are for moving data, and they are yours to protect).
- Identical behavior on the [mikro runtime](https://github.com/mikaelvesavuori/mikro) — the conformance twin gate runs the encrypted battery under both node and mikro, byte-for-byte.

**What this does not buy you:**

- **Nothing against a running process.** In-memory data is plaintext; this is at-rest protection for backups, snapshots and leaked copies of the directory.
- **Nothing if the key lives in the same place as the data.** A `PIKODB_ENCRYPTION_KEY` checked into the same repo as `./data`, or a keyfile inside the data directory, protects the data from exactly nothing. Keep the key in a secrets manager, the environment, or a permission-restricted file outside the directory.
- **No recovery.** A lost key means the data is unreadable. There is no recovery mechanism, backdoor, or reset beyond restoring from a backup made with the same key.
- **Metadata.** Table file names on disk are table names. The manifest, however, is encrypted, and pre-encryption PikoDB versions refuse to open v2 manifests rather than misread them.

**Key rotation** is a close-export-reimport-reopen cycle: `exportData()` → set the new key → `importData()`. (A first-class rekey is a possible future addition.)

## API Reference

### Constructor

```typescript
new PikoDB(options: DatabaseOptions)
```

**Options:**

- `databaseDirectory`: Path to database directory (required)
- `dictionaries`: Optional object containing named dictionaries for compression (optional)
- `durableWrites`: Enable durable writes for maximum durability (optional, default: false)
- `commitDelay`: Debounce window in milliseconds for deferred commits (optional, default: 0 = write-through). With `commitDelay` set, writes resolve immediately and are committed to disk in batches at most this many milliseconds apart; see Deferred Commits above.
- `encryptionKey`: Encrypt all table files and the manifest at rest with AES-256-GCM. Must be exactly 32 bytes, hex- or base64-encoded (e.g. from `openssl rand -hex 32`). Passphrases are rejected. See Encryption at Rest above (optional, default: disabled)

**Examples:**

```typescript
// Basic usage
const db = new PikoDB({
  databaseDirectory: './data'
});

// With multiple named dictionaries
const db = new PikoDB({
  databaseDirectory: './data',
  dictionaries: {
    sensors: { deflate: { sensor: 's', temperature: 't' } },
    users: { deflate: { username: 'u', email: 'e' } }
  }
});

// With durable writes for maximum durability
const db = new PikoDB({
  databaseDirectory: './data',
  durableWrites: true  // Slower writes, but survives power loss
});

// With deferred commits for maximum write throughput
const db = new PikoDB({
  databaseDirectory: './data',
  commitDelay: 10 // Durability at flush points instead of per-write
});

// All options combined
const db = new PikoDB({
  databaseDirectory: './data',
  dictionaries: {
    metrics: { deflate: { sensor: 's', temperature: 't' } }
  },
  durableWrites: true,
  encryptionKey: process.env.PIKODB_ENCRYPTION_KEY
});
```

### start()

Initialize the database by loading existing tables from disk.

```typescript
await db.start(): Promise<void>
```

**Example:**

```typescript
await db.start(); // Loads existing tables from disk
```

### write()

Write a key-value pair to a table. The promise resolves once the write (plus any concurrently pending writes on the same table) is committed atomically to disk - unless `commitDelay` is set, in which case it resolves immediately and becomes durable at the next flush point.

```typescript
await db.write(
  tableName: string,
  key: string,
  value: any,
  expirationOrOptions?: number | WriteOptions,
  dictionaryName?: string
): Promise<boolean>
```

**Parameters:**

- `tableName`: The table to write to
- `key`: The key to store the value under
- `value`: The value to store (strict JSON data)
- `expirationOrOptions`: Optional expiration timestamp, or `{ expirationTimestamp, ttl, dictionaryName, durable }`
- `dictionaryName`: Optional dictionary name to use for compression

**Returns:** `true` if write succeeded, `false` otherwise

**Examples:**

```typescript
// Simple write
await db.write('users', 'user1', { name: 'Alice', age: 30 });

// Write with expiration (1 hour from now)
const oneHour = Date.now() + (60 * 60 * 1000);
await db.write('sessions', 'session123', { userId: 'user1' }, oneHour);

// Write with a TTL
await db.write('cache', 'homepage', { html: '...' }, { ttl: '5m' });

// Write with specific dictionary
await db.write('sensors', 'sensor1', {
  sensor: 'DHT22',
  temperature: 23.5
}, undefined, 'sensorDict');

// Write nested objects (compression applies recursively if dictionary configured)
await db.write('sensors', 'sensor1', {
  sensor: 'DHT22',
  metadata: {
    location: 'warehouse',
    building: 'A'
  }
}, undefined, 'sensorDict');
```

### get()

Read a value by key, or all values if no key specified.

```typescript
await db.get(tableName: string, key?: string): Promise<any>
```

**Parameters:**

- `tableName`: The table to read from
- `key`: Optional key to retrieve a specific value

**Returns:** The value for the key, or array of `[key, value]` pairs if no key specified

**Examples:**

```typescript
// Get a specific value
const user = await db.get('users', 'user1');
console.log(user); // { name: 'Alice', age: 30 }

// Get all values from a table
const allUsers = await db.get('users');
console.log(allUsers); // [['user1', {...}], ['user2', {...}]]

// Returns undefined if key doesn't exist
const missing = await db.get('users', 'nonexistent'); // undefined

// Expired records return undefined and are auto-cleaned
const expired = await db.get('sessions', 'old-session'); // undefined (if expired)
```

### delete()

Delete a key from a table. The promise resolves once the deletion (plus any concurrently pending writes on the same table) is committed atomically to disk - unless `commitDelay` is set.

```typescript
await db.delete(tableName: string, key: string): Promise<boolean>
```

**Parameters:**

- `tableName`: The table to delete from
- `key`: The key to delete

**Returns:** `true` if deletion succeeded, `false` if key didn't exist

**Examples:**

```typescript
// Delete a key
const deleted = await db.delete('users', 'user1');
console.log(deleted); // true if existed, false otherwise

// Deleting an expired key returns false
await db.delete('sessions', 'expired-session'); // false
```

### writeMany()

Write many records to one table in a single coalesced atomic commit.

```typescript
await db.writeMany('users', [
  { key: 'user1', value: { name: 'Alice' } },
  { key: 'user2', value: { name: 'Bob' }, ttl: '1h' }
]);
```

### deleteMany()

Delete many keys from one table in a single coalesced atomic commit.

```typescript
const deleted = await db.deleteMany('users', ['user1', 'user2']);
```

### update()

Atomically read, transform, and write one key.

```typescript
await db.update('counters', 'visits', (current = { count: 0 }) => ({
  count: current.count + 1
}));
```

### compareAndSwap()

Write a value only when the current value matches what you expect.

```typescript
const changed = await db.compareAndSwap(
  'settings',
  'theme',
  { value: 'light' },
  { value: 'dark' }
);
```

### getRecord(), has(), keys(), values(), entries()

Convenience helpers for common table workflows:

```typescript
const exists = await db.has('users', 'user1');
const record = await db.getRecord('users', 'user1'); // includes version/timestamp
const keys = await db.keys('users');
const values = await db.values('users');
const entries = await db.entries('users');
```

### table()

Create a typed table handle when you work with the same table repeatedly.

```typescript
const users = db.table<{ name: string; age: number }>('users');

await users.write('user1', { name: 'Alice', age: 30 });
const alice = await users.get('user1');

for await (const [id, user] of users) {
  console.log(id, user.name);
}
```

### getTableSize()

Get the number of keys in a table.

```typescript
await db.getTableSize(tableName: string): Promise<number>
```

**Parameters:**

- `tableName`: The table to get the size of

**Returns:** The number of non-expired keys in the table

**Example:**

```typescript
await db.write('users', 'user1', { name: 'Alice' });
await db.write('users', 'user2', { name: 'Bob' });
const size = await db.getTableSize('users'); // 2
```

### listTables()

List all known table names from the manifest/current process state.

```typescript
db.listTables(): string[]
```

**Returns:** Array of table names

**Example:**

```typescript
await db.write('users', 'user1', { name: 'Alice' });
await db.write('products', 'prod1', { name: 'Widget' });
const tables = db.listTables(); // ['users', 'products']
```

### deleteTable()

Delete an entire table and its disk file.

```typescript
await db.deleteTable(tableName: string): Promise<boolean>
```

**Parameters:**

- `tableName`: The table to delete

**Returns:** `true` if deletion succeeded

**Example:**

```typescript
await db.deleteTable('old-sessions');
const tables = db.listTables(); // 'old-sessions' no longer in list
```

### cleanupExpired()

Clean up expired records from a table.

```typescript
await db.cleanupExpired(tableName: string): Promise<number>
```

**Parameters:**

- `tableName`: The table to clean up

**Returns:** The number of expired records removed

**Example:**

```typescript
const removed = await db.cleanupExpired('sessions');
console.log(`Removed ${removed} expired sessions`);
```

### cleanupAllExpired()

Clean up expired records from all tables.

```typescript
await db.cleanupAllExpired(): Promise<number>
```

**Returns:** The total number of expired records removed across all tables

**Example:**

```typescript
const totalRemoved = await db.cleanupAllExpired();
console.log(`Removed ${totalRemoved} expired records total`);
```

### flush()

Force persistence of all pending changes to disk. In write-through mode there are normally no pending changes; with `commitDelay` it commits the outstanding batch immediately, ahead of the debounce timer.

```typescript
await db.flush(): Promise<void>
```

**Example:**

```typescript
await db.flush(); // Commit all dirty tables to disk now
```

### close()

Close the database by flushing all pending data to disk and releasing the directory lock.

```typescript
await db.close(): Promise<void>
```

Writes are committed before they resolve by default, but `close()` is required to flush deferred (`commitDelay`) batches and to release the lock so other processes can open the database.

**Example:**

```typescript
const db = new PikoDB({ databaseDirectory: './data' });
await db.start();
// ... use the database ...
await db.close(); // Always close when done
```

### exportData(), importData(), stats()

Export/import is useful for backups, fixtures, and migrations.

```typescript
const snapshot = await db.exportData();

const restored = new PikoDB({ databaseDirectory: './restored-data' });
await restored.importData(snapshot);

const stats = await restored.stats();
console.log(stats); // { tables: 1, records: 2, dictionaries: 0 }
```

### addDictionary()

Add a new dictionary for compression after database instantiation.

```typescript
db.addDictionary(name: string, dictionary: Dictionary): void
```

**Parameters:**

- `name`: The name to identify this dictionary
- `dictionary`: The dictionary configuration (provide either deflate or inflate)

**Throws:** If a dictionary with the same name already exists with a different mapping. Dictionary names are intentionally immutable so older records cannot be decoded with a new mapping.

**Example:**

```typescript
const db = new PikoDB({ databaseDirectory: './data' });
await db.start();

// Add a dictionary for sensor data
db.addDictionary('sensors', {
  deflate: {
    sensor: 's',
    temperature: 't',
    humidity: 'h'
  }
});

// Use the dictionary when writing
await db.write('readings', 'r1', { sensor: 'DHT22', temperature: 23.5 }, undefined, 'sensors');
```

### removeDictionary()

Remove a dictionary by name.

```typescript
db.removeDictionary(name: string): boolean
```

**Parameters:**

- `name`: The name of the dictionary to remove

**Returns:** `true` if dictionary was removed, `false` if it didn't exist.

**Throws:** If loaded records still reference the dictionary.

**Example:**

```typescript
db.removeDictionary('sensors');
```

### listDictionaries()

List all available dictionary names.

```typescript
db.listDictionaries(): string[]
```

**Returns:** Array of dictionary names

**Example:**

```typescript
const dictionaries = db.listDictionaries();
console.log(dictionaries); // ['sensors', 'users', 'metrics']
```

## Item Expiration

Expiration is a write option:

```typescript
// Expire in 1 minute
const oneMinute = Date.now() + (60 * 1000);
await db.write('sessions', 'session123', { userId: 'user1' }, oneMinute);

// Expire in 1 hour
const oneHour = Date.now() + (60 * 60 * 1000);
await db.write('cache', 'temp-data', { value: 'cached' }, oneHour);

// Expire in 1 day
const oneDay = Date.now() + (24 * 60 * 60 * 1000);
await db.write('tokens', 'token123', { token: 'xyz' }, oneDay);
```

Expired items are automatically cleaned up when:

- Reading (returns `undefined` and removes expired item)
- Calling `cleanupExpired()` or `cleanupAllExpired()`
- Calling `getTableSize()` (counts only non-expired items)

## Item Versioning

PikoDB automatically tracks item versions:

```typescript
const tableName = 'users';
const key = 'user1';

// First write - version 1
await db.write(tableName, key, { name: 'John' });

// Second write - version 2
await db.write(tableName, key, { name: 'Jane' });

// Third write - version 3
await db.write(tableName, key, { name: 'Sam' });

// When retrieved, version will be 3
const user = await db.get(tableName, key);
// Returns the value, version is tracked internally
```

Versioning is automatic and handled internally. Every update increments the version number.

## TypeScript Support

PikoDB is written in TypeScript and includes full type definitions:

```typescript
import { PikoDB, type DatabaseOptions, type DatabaseRecord, type Dictionary } from 'pikodb';

const options: DatabaseOptions = {
  databaseDirectory: './data',
  dictionaries: {
    metrics: {
      deflate: {
        sensor: 's',
        temperature: 't'
      }
    }
  }
};

const db = new PikoDB(options);
const record: DatabaseRecord<{ sensor: string; temperature: number }> | undefined =
  await db.getRecord('metrics', 'reading1');
```

**Available Types:**

- `PikoDB` - The main database class
- `DatabaseOptions` - Configuration options for the database
- `DatabaseRecord` - Internal record structure with value, version, timestamp, and expiration
- `Dictionary` - Dictionary configuration for compression (deflate or inflate mappings)

## Testing

```bash
npm test
```

PikoDB includes 153 tests across 17 files, covering:

- Basic operations (read, write, delete)
- Concurrent operations
- Failed-write rollback and lock behavior
- Batch and convenience APIs
- Export/import and package smoke scenarios
- Expiration handling
- Dictionary compression
- Input validation and security
- Durable writes options
- Edge cases and error handling
- Performance benchmarks

### Mikro compatibility

Beyond the node test suite, PikoDB's critical paths are also bundled and run under **both node and the [mikro](https://github.com/mikaelvesavuori/mikro) runtime**, and the output of the two must match byte for byte, with node as the reference. Any difference fails the gate:

```bash
npm run test:mikro
```

It covers the group-commit write path, `compareAndSwap`, `batch`, TTL
sweeps, typed `PikoTable` iteration, dictionary compression, the
corruption quarantine, and — via a separate seed/verify phase across
processes — a true cold load from disk. Mikro is a private sibling
repository, so set `MIKRO_BIN` (e.g. `MIKRO_BIN=../mikro/build/mikro`);
CI runs this job too (or skips it with a warning if `MIKRO_TOKEN` is not
configured).

Note for table iteration under mikro: `PikoTable`'s async iterator
delegates with `for await … yield` rather than asyncgen `yield*` — the
two are behavior-identical, and the form keeps PikoDB runnable under
mikro's frozen language profile.

## Contributing

PRs are welcome. For anything beyond a small fix, open an issue first so we can align on the approach — see `CONTRIBUTING.md`.

## License

MIT. See `LICENSE` file for details.

## Related Projects

- [MikroDB](https://github.com/mikaelvesavuori/mikrodb)
