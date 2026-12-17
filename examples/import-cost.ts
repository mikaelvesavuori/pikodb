/**
 * Minimum realistic usage of PikoDB, kept in the repository as the
 * reproduction file for the documented import-cost numbers:
 *
 *   - `import 'pikodb'` resolves in ~5 ms in a fresh Node process
 *   - ~+5 MB RSS over a bare Node process to hold the imported engine
 *   - esbuild --bundle --minify | gzip of this file lands at ~6.4 kB,
 *     tree-shaken (importing only PikoDB drops PikoTable entirely)
 *
 * Run it: npx tsx examples/import-cost.ts
 */
import { PikoDB } from 'pikodb';

async function main(): Promise<void> {
  const db = new PikoDB({ databaseDirectory: './example-data' });
  await db.start();

  await db.write('demo', 'hello', {
    from: 'dummy',
    at: new Date().toISOString()
  });

  console.log(await db.get('demo', 'hello')); // { from: 'dummy', at: '...' }

  await db.close();
}

void main();
