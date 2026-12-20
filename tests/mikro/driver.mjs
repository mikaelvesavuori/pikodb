// Mikro-conformance driver for pikodb.
//
// This file is APPENDED to the esbuild bundle of src/index.ts (with the
// bundle's `export {...}` tail stripped) by tests/mikro/twin.mjs, and the
// result is executed under BOTH node and mikro. It is written in plain
// JavaScript in mikro's frozen subset: no imports of its own (imports would
// land mid-file, which is a SyntaxError), no test framework, no node:assert.
// `PikoDB` is the binding the stripped bundle provides at top level.
//
// Every row prints exactly one line of deterministic JSON; the twin runner
// byte-diffs the two transcripts, so node is the oracle and any divergence —
// or any loud refusal from mikro — fails the gate.
//
// Phases (selected via PIKODB_PHASE):
//   full    (default) — the whole battery in one process
//   seed              — write two fixture tables for the cold-load rows
//   verify            — a COLD process reads them back (real disk load)
//   corrupt           — start() must throw the corruption-quarantine error
//
// PIKODB_DB_DIR must point at a scratch directory. The runner rm -rf's and
// recreates it before every engine run.

const dir = process.env.PIKODB_DB_DIR;
const phase = process.env.PIKODB_PHASE || 'full';
if (!dir) throw new Error('PIKODB_DB_DIR is required');

const json = (value) => JSON.stringify(value);

async function full() {
  const db = new PikoDB({ databaseDirectory: dir });
  await db.start();

  console.log('tables:', json(db.listTables()));

  // write → get round-trip
  await db.write('users', 'alice', { name: 'Alice', n: 42 });
  await db.write('users', 'bob', { name: 'Bob', n: 7 });
  console.log('get alice:', json(await db.get('users', 'alice')));
  console.log('get missing:', json(await db.get('users', 'missing')));
  console.log('has alice:', json(await db.has('users', 'alice')));
  console.log('size:', json(await db.table('users').size()));

  // writeMany — the group-commit coalescing path
  await db.writeMany('users', [
    { key: 'w1', value: { v: 1 } },
    { key: 'w2', value: { v: 2 } },
    { key: 'w3', value: { v: 3 } }
  ]);
  console.log('writeMany size:', json(await db.table('users').size()));

  // update() — atomic transform in the table's operation queue
  await db.update('users', 'alice', (cur) => ({
    name: cur.name,
    n: cur.n + 1
  }));
  console.log('update alice:', json(await db.get('users', 'alice')));

  // compareAndSwap — missing-key success, mismatch refusal, match success
  const casNew = await db.compareAndSwap('users', 'caskey', undefined, {
    v: 'first'
  });
  const casMiss = await db.compareAndSwap(
    'users',
    'caskey',
    { v: 'wrong' },
    { v: 'nope' }
  );
  const casHit = await db.compareAndSwap(
    'users',
    'caskey',
    { v: 'first' },
    { v: 'second' }
  );
  console.log('cas:', json([casNew, casMiss, casHit]));
  console.log('cas-final:', json(await db.get('users', 'caskey')));

  // batch across two tables
  const batched = await db.batch([
    { type: 'write', tableName: 'batch_a', key: 'a1', value: { t: 'a' } },
    { type: 'write', tableName: 'batch_b', key: 'b1', value: { t: 'b' } },
    { type: 'delete', tableName: 'batch_a', key: 'a1' }
  ]);
  console.log('batch:', json(batched));
  console.log('batch a1:', json(await db.get('batch_a', 'a1')));
  console.log('batch b1:', json(await db.get('batch_b', 'b1')));

  // TTL with an absolute past timestamp — deterministically expired, no timers.
  // Sweep BEFORE any read so cleanupAllExpired's own counter is exercised
  // (a read would lazily GC first and report 0).
  await db.write('ttl', 'gone-a', { dead: true }, { expirationTimestamp: 1 });
  await db.write('ttl', 'gone-b', { dead: true }, { expirationTimestamp: 1 });
  console.log('ttl sweep:', json(await db.cleanupAllExpired()));
  console.log('expired get:', json(await db.get('ttl', 'gone-a')));
  console.log('ttl size after sweep:', json(await db.table('ttl').size()));

  // keys (sorted for a stable print) and deletes
  console.log('keys users:', json((await db.keys('users')).sort()));
  await db.delete('users', 'bob');
  console.log('deleted bob:', json(await db.get('users', 'bob')));
  console.log('deleteMany:', json(await db.deleteMany('users', ['w1', 'w2'])));
  console.log('deleteMany size:', json(await db.table('users').size()));

  // typed table API + getRecord (volatile timestamp masked out)
  const users = db.table('users');
  console.log('table get alice:', json(await users.get('alice')));
  const rec = await users.getRecord('alice');
  console.log(
    'record:',
    json({ value: rec.value, version: rec.version, expiration: rec.expiration })
  );

  // for await iteration (async generator protocol)
  const iterated = [];
  for await (const [k, v] of users) iterated.push([k, v]);
  console.log('iterate:', json(iterated));

  // dictionary (compression) round-trip + deterministic hash metadata
  db.addDictionary('fox', {
    deflate: { 'the quick brown fox': '~fox~' }
  });
  await users.write('token', 'the quick brown fox the quick brown fox', {
    dictionaryName: 'fox'
  });
  const token = await users.get('token');
  const tokenRec = await users.getRecord('token');
  console.log('dictionary:', json(token));
  console.log(
    'dictionary-record:',
    json({
      dictionaryName: tokenRec.dictionaryName,
      dictionaryHash: tokenRec.dictionaryHash
    })
  );

  // stats() across all tables (Promise.all over getTableSize)
  console.log('stats:', json(await db.stats()));

  // 50-way concurrent burst — the coalesced group-commit path under pressure
  await Promise.all(
    Array.from({ length: 50 }, (_, i) => users.write(`burst:${i}`, { i }))
  );
  console.log('burst size:', json(await users.size()));

  // In-process close → reopen. Note: this shares the process-level state
  // registry (pikodb keeps it static), so the cross-process COLD load —
  // the real disk proof — is covered by the seed/verify phases.
  // db2 is given the same dictionaries (cold start needs them to read
  // dictionary-tagged records), via the constructor path.
  await db.close();
  const db2 = new PikoDB({
    databaseDirectory: dir,
    dictionaries: { fox: { deflate: { 'the quick brown fox': '~fox~' } } }
  });
  await db2.start();
  console.log(
    'reopen in-process alice:',
    json(await db2.get('users', 'alice'))
  );
  await db2.close();

  console.log('full: done');
}

async function seed() {
  const db = new PikoDB({ databaseDirectory: dir });
  await db.start();
  await db.write('users', 'alice', { name: 'Alice', n: 42 });
  await db.write('fruits', 'apple', { color: 'red' });
  await db.close();
  console.log('seed: done');
}

async function verify() {
  const db = new PikoDB({ databaseDirectory: dir });
  await db.start();
  console.log('verify tables:', json(db.listTables().sort()));
  console.log('verify users:', json(await db.get('users', 'alice')));
  console.log('verify fruits:', json(await db.get('fruits', 'apple')));
  await db.close();
  console.log('verify: done');
}

async function corrupt() {
  const db = new PikoDB({ databaseDirectory: dir });
  try {
    await db.start();
    console.log('corrupt: start unexpectedly succeeded');
  } catch (error) {
    const message = error?.message ? String(error.message) : String(error);
    console.log('corrupt: threw:', true);
    console.log('corrupt: marker:', message.includes('Corrupt file moved to'));
  }
  console.log('corrupt: done');
}

const encKey = 'a'.repeat(64);
const encKeyWrong = 'b'.repeat(64);

// The encryption battery: the same logical operations as `full`, executed on an
// encrypted database. Transcripts print values only (never ciphertext), so
// node and mikro byte-match.
async function encFull() {
  const db = new PikoDB({ databaseDirectory: dir, encryptionKey: encKey });
  await db.start();

  await db.write('users', 'alice', { name: 'Alice', n: 42 });
  await db.write('users', 'bob', { name: 'Bob', n: 7 });
  const alice = await db.get('users', 'alice');
  console.log('enc get alice:', json(alice));

  await db.update('users', 'alice', (cur) => ({ ...cur, n: cur.n + 1 }));
  console.log('enc update alice:', json(await db.get('users', 'alice')));

  await db.writeMany('users', [
    { key: 'w1', value: { v: 1 } },
    { key: 'w2', value: { v: 2 } }
  ]);
  console.log('enc writeMany size:', json(await db.table('users').size()));

  const casNew = await db.compareAndSwap('users', 'caskey', undefined, {
    v: 'first'
  });
  console.log('enc cas:', json(casNew));

  await db.batch([
    { type: 'write', tableName: 'enc_a', key: 'a1', value: { t: 'a' } },
    { type: 'write', tableName: 'enc_b', key: 'b1', value: { t: 'b' } }
  ]);
  console.log('enc batch a1:', json(await db.get('enc_a', 'a1')));
  console.log('enc batch b1:', json(await db.get('enc_b', 'b1')));

  await db.write('enc_ttl', 'gone', { dead: true }, { expirationTimestamp: 1 });
  console.log('enc ttl sweep:', json(await db.cleanupAllExpired()));

  db.addDictionary('fox', { deflate: { 'the quick brown fox': '~fox~' } });
  await db.write('enc_dict', 'token', 'the quick brown fox', {
    dictionaryName: 'fox'
  });
  console.log('enc dictionary:', json(await db.get('enc_dict', 'token')));

  await db.write('enc_burst', 'b1', { i: 1 });
  console.log('enc burst:', json(await db.get('enc_burst', 'b1')));

  console.log('enc tables:', json(db.listTables().sort()));
  await db.close();

  const db2 = new PikoDB({
    databaseDirectory: dir,
    encryptionKey: encKey,
    dictionaries: { fox: { deflate: { 'the quick brown fox': '~fox~' } } }
  });
  await db2.start();
  console.log('enc reopen alice:', json(await db2.get('users', 'alice')));
  console.log('enc reopen dict:', json(await db2.get('enc_dict', 'token')));
  await db2.close();

  console.log('enc-full: done');
}

// Cold-process migration: write PLAINTEXT fixture, close, then reopen WITH a
// key — the migration must run during start() and the data must survive.
async function encSeed() {
  const db = new PikoDB({ databaseDirectory: dir });
  await db.start();
  await db.write('users', 'alice', { name: 'Alice', n: 42 });
  await db.write('fruits', 'apple', { color: 'red' });
  await db.close();
  console.log('enc-seed: done');
}

async function encVerify() {
  const db = new PikoDB({ databaseDirectory: dir, encryptionKey: encKey });
  await db.start();
  console.log('enc-verify tables:', json(db.listTables().sort()));
  console.log('enc-verify users:', json(await db.get('users', 'alice')));
  console.log('enc-verify fruits:', json(await db.get('fruits', 'apple')));
  await db.close();
  console.log('enc-verify: done');
}

// The directory after encVerify is fully encrypted; opening it with the WRONG
// key must fail with an error, never a partial/empty load.
async function encWrongKey() {
  const db = new PikoDB({ databaseDirectory: dir, encryptionKey: encKeyWrong });
  try {
    await db.start();
    console.log('enc-wrong-key: start unexpectedly succeeded');
  } catch (error) {
    const message = error?.message ? String(error.message) : String(error);
    console.log('enc-wrong-key: threw:', true);
    console.log(
      'enc-wrong-key: marker:',
      message.includes('decrypt') || message.includes('manifest')
    );
  }
  console.log('enc-wrong-key: done');
}

const run =
  phase === 'seed'
    ? seed
    : phase === 'verify'
      ? verify
      : phase === 'corrupt'
        ? corrupt
        : phase === 'encfull'
          ? encFull
          : phase === 'encseed'
            ? encSeed
            : phase === 'encverify'
              ? encVerify
              : phase === 'encwrongkey'
                ? encWrongKey
                : full;

run().catch((error) => {
  console.log('FATAL:', error?.message ? error.message : String(error));
});
