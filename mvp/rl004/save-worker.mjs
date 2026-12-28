#!/usr/bin/env node
// Small cross-process helper for RL-004 concurrent mailbox save regression.

import { promises as fs } from 'node:fs';
import path from 'node:path';
import { saveLetterUnique } from '../rl003/mailbox-io.mjs';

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
const letter = JSON.parse(await fs.readFile(args['letter-file'], 'utf8'));
await fs.writeFile(args['ready-file'], `${process.pid}\n`, 'utf8');
for (;;) {
  try {
    await fs.access(args['go-file']);
    break;
  } catch {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
try {
  const result = await saveLetterUnique(path.resolve(args['run-dir']), letter);
  console.log(
    JSON.stringify({
      ok: true,
      created: result.created,
      duplicatePrevented: result.duplicatePrevented,
      fileName: result.fileName,
    })
  );
} catch (error) {
  console.log(
    JSON.stringify({
      ok: false,
      code: error?.code ?? null,
      message: String(error?.message ?? error),
    })
  );
}
