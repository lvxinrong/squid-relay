#!/usr/bin/env node
// Emit the four RL-005 offline recovery classifications as a readable JSON
// report. It creates local fixtures only and starts no DSH/Proxy process.

import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { buildRecoveryFixtures } from './fixtures.mjs';

const root = path.resolve(
  process.argv[2] ??
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl005-recovery-')))
);
await fs.rm(root, { recursive: true, force: true });
const report = await buildRecoveryFixtures(root);
console.log(JSON.stringify(report, null, 2));
