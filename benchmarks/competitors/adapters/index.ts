import type { Adapter } from '../contract.js';
import { pikodbAdapter } from './pikodb.js';
import { lowdbAdapter } from './lowdb.js';
import { sqliteAdapter } from './sqlite.js';
import { levelAdapter } from './level.js';
import { lmdbAdapter } from './lmdb.js';

export const allAdapters: Adapter[] = [
  pikodbAdapter,
  lowdbAdapter,
  sqliteAdapter,
  levelAdapter,
  lmdbAdapter
];
