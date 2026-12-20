// The mikro-vs-node twin runner for pikodb.
//
// Builds the src/index.ts bundle with esbuild (the same recipe the published
// artifact and the mikrojs census gates use), appends the plain-JS driver,
// and executes it under BOTH node and mikro. Transcripts are byte-diffed per
// phase; any divergence — including a loud refusal from mikro — fails the
// gate with the differing lines printed.
//
// Usage:  npm run test:mikro
// Env:    MIKRO_BIN — path to the mikro binary (default: ../mikro/build/mikro)
//
// Scratch files land in build/mikro-conformance/ (gitignored via build/).
// The "full" phase gets a fresh dir per run; seed/verify/corrupt share one
// per-engine dir so the cold-load rows see the seeded data.

import { execFileSync, spawnSync } from 'node:child_process';
import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const buildDir = join(repoRoot, 'build', 'mikro-conformance');
const mikroBin =
  process.env.MIKRO_BIN || resolve(repoRoot, '..', 'mikro', 'build', 'mikro');

if (!existsSync(mikroBin)) {
  console.error(`twin: mikro binary not found at "${mikroBin}".`);
  console.error(
    'twin: build it first (make -C ../mikro) or set MIKRO_BIN=/path/to/mikro'
  );
  process.exit(1);
}

const esbuild = join(repoRoot, 'node_modules', '.bin', 'esbuild');
if (!existsSync(esbuild)) {
  console.error(
    'twin: esbuild not found at node_modules/.bin/esbuild — run npm install first'
  );
  process.exit(1);
}

rmSync(buildDir, { recursive: true, force: true });
mkdirSync(buildDir, { recursive: true });

// Bundle src/index.ts, strip the export tail, append the driver.
const bundleOut = join(buildDir, 'bundle.mjs');
try {
  execFileSync(
    esbuild,
    [
      'src/index.ts',
      '--bundle',
      '--format=esm',
      '--platform=node',
      '--target=node24',
      `--outfile=${bundleOut}`
    ],
    { cwd: repoRoot, stdio: ['ignore', 'pipe', 'inherit'] }
  );
} catch {
  console.error('twin: esbuild failed');
  process.exit(1);
}
const bundle = readFileSync(bundleOut, 'utf8');
const exportAt = bundle.search(/^export \{/m);
if (exportAt === -1) {
  console.error(
    "twin: could not find the bundle's `export {` tail — pikodb build output changed shape?"
  );
  process.exit(1);
}
const driver = readFileSync(
  join(repoRoot, 'tests', 'mikro', 'driver.mjs'),
  'utf8'
);
const smokeOut = join(buildDir, 'smoke.mjs');
writeFileSync(smokeOut, bundle.slice(0, exportAt) + driver);

const engines = [
  { name: 'node', cmd: process.execPath },
  { name: 'mikro', cmd: mikroBin }
];

const runEngine = (engine, phase, dbDir) => {
  rmSync(dbDir, { recursive: true, force: true });
  const result = spawnSync(engine.cmd, [smokeOut], {
    cwd: repoRoot,
    env: { ...process.env, PIKODB_PHASE: phase, PIKODB_DB_DIR: dbDir },
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024
  });
  return {
    stdout: result.stdout ?? '',
    stderr: result.stderr ?? '',
    status: result.status
  };
};

// seed/verify/corrupt share one dir per engine; full gets its own (per engine).
const persistentDir = (engine) => join(buildDir, `.tmp-${engine.name}`);
const fullDir = (engine) => join(buildDir, `.tmp-${engine.name}-full`);
const encPersistentDir = (engine) => join(buildDir, `.tmp-${engine.name}-enc`);
const encFullDir = (engine) => join(buildDir, `.tmp-${engine.name}-encfull`);

let failures = 0;
const check = (phase, outputs) => {
  const [node, mikro] = outputs;
  const nodeFile = join(buildDir, `${phase}-node.txt`);
  const mikroFile = join(buildDir, `${phase}-mikro.txt`);
  writeFileSync(nodeFile, node.stdout);
  writeFileSync(mikroFile, mikro.stdout);

  if (node.stdout === mikro.stdout && node.status === 0 && mikro.status === 0) {
    console.log(`twin: phase ${phase} ok (node ≡ mikro)`);
    return;
  }

  failures++;
  console.error(
    `twin: phase ${phase} DIVERGED (node exit ${node.status}, mikro exit ${mikro.status})`
  );
  const nodeLines = node.stdout.split('\n');
  const mikroLines = mikro.stdout.split('\n');
  const max = Math.max(nodeLines.length, mikroLines.length);
  let shown = 0;
  for (let i = 0; i < max && shown < 10; i++) {
    if (nodeLines[i] !== mikroLines[i]) {
      console.error(`  line ${i + 1}:`);
      console.error(`    node : ${JSON.stringify(nodeLines[i])}`);
      console.error(`    mikro: ${JSON.stringify(mikroLines[i])}`);
      shown++;
    }
  }
  if (mikro.stderr.trim())
    console.error(
      `  mikro stderr: ${mikro.stderr.trim().split('\n').slice(0, 5).join('\n  ')}`
    );
  console.error(`  full transcripts: ${nodeFile} / ${mikroFile}`);
};

// --- full battery (fresh dir per engine)
check(
  'full',
  engines.map((e) => runEngine(e, 'full', fullDir(e)))
);

// The encrypted battery, fresh dir per engine
check(
  'encfull',
  engines.map((e) => runEngine(e, 'encfull', encFullDir(e)))
);

// Cold-process migration: encseed writes plaintext, encverify opens WITH a
// key (migrating on the fly), encwrongkey proves a wrong key cannot open it
check(
  'encseed',
  engines.map((e) => runEngine(e, 'encseed', encPersistentDir(e)))
);

const encVerifyOut = engines.map((e) => {
  const dbDir = encPersistentDir(e);
  const result = spawnSync(e.cmd, [smokeOut], {
    cwd: repoRoot,
    env: { ...process.env, PIKODB_PHASE: 'encverify', PIKODB_DB_DIR: dbDir },
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024
  });
  return {
    stdout: result.stdout ?? '',
    stderr: result.stderr ?? '',
    status: result.status
  };
});
check('encverify', encVerifyOut);

const encWrongKeyOut = engines.map((e) => {
  const dbDir = encPersistentDir(e);
  const result = spawnSync(e.cmd, [smokeOut], {
    cwd: repoRoot,
    env: { ...process.env, PIKODB_PHASE: 'encwrongkey', PIKODB_DB_DIR: dbDir },
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024
  });
  return {
    stdout: result.stdout ?? '',
    stderr: result.stderr ?? '',
    status: result.status
  };
});
check('encwrongkey', encWrongKeyOut);

// --- seed, then cold verify, then corrupt (shared dir per engine)
// seed: dir must be EMPTY for both engines (runner removes it)
check(
  'seed',
  engines.map((e) => runEngine(e, 'seed', persistentDir(e)))
);

// verify: reuse the seeded dirs (no rm!)
const verifyOut = engines.map((e) => {
  const dbDir = persistentDir(e);
  const result = spawnSync(e.cmd, [smokeOut], {
    cwd: repoRoot,
    env: { ...process.env, PIKODB_PHASE: 'verify', PIKODB_DB_DIR: dbDir },
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024
  });
  return {
    stdout: result.stdout ?? '',
    stderr: result.stderr ?? '',
    status: result.status
  };
});
check('verify', verifyOut);

// corrupt: replace the seeded "users" table with garbage, identically in both engines
for (const engine of engines) {
  writeFileSync(
    join(persistentDir(engine), 'users'),
    Buffer.from([0xde, 0xad, 0xbe, 0xef, 0x00, 0x01, 0x02, 0x03])
  );
}
const corruptOut = engines.map((e) => {
  const dbDir = persistentDir(e);
  const result = spawnSync(e.cmd, [smokeOut], {
    cwd: repoRoot,
    env: { ...process.env, PIKODB_PHASE: 'corrupt', PIKODB_DB_DIR: dbDir },
    encoding: 'utf8',
    maxBuffer: 64 * 1024 * 1024
  });
  return {
    stdout: result.stdout ?? '',
    stderr: result.stderr ?? '',
    status: result.status
  };
});
check('corrupt', corruptOut);

// the quarantine rename happens engine-side; verify the artifact exists in both dirs
for (const engine of engines) {
  const quarantined = readdirSync(persistentDir(engine)).filter((f) =>
    f.includes('.corrupt.')
  );
  console.log(
    `runner: quarantine artifact for ${engine.name}: ${quarantined.length >= 1 ? 'present' : 'MISSING'}`
  );
  if (quarantined.length < 1) failures++;
}

if (failures > 0) {
  console.error(`twin: FAIL (${failures} phase(s) diverged)`);
  process.exit(1);
}
console.log('twin: ok (pikodb ≡ node under mikro, all phases)');
