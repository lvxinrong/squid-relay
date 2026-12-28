#!/usr/bin/env node
// Read-only local mailbox reader for RL-003 Experiment B. Each process opens
// the files fresh, prints a JSON snapshot, and exits. It never writes a
// receipt, starts a client, or reads credentials.

import path from 'node:path';
import { snapshotMailbox } from './mailbox-io.mjs';

function parseArgs(argv) {
  const out = {};
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (!arg.startsWith('--')) continue;
    const key = arg.slice(2);
    const next = argv[index + 1];
    if (next === undefined || next.startsWith('--')) {
      out[key] = 'true';
    } else {
      out[key] = next;
      index += 1;
    }
  }
  return out;
}

const args = parseArgs(process.argv.slice(2));
if (!args['run-dir']) {
  console.error('--run-dir is required');
  process.exit(2);
}
const runDir = path.resolve(args['run-dir']);
const recipient = args.recipient;
if (!recipient) {
  console.error('--recipient is required');
  process.exit(2);
}
const snapshot = await snapshotMailbox(runDir, recipient);
process.stdout.write(`${JSON.stringify(snapshot, null, 2)}\n`);
