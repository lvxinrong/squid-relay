#!/usr/bin/env node
// Reusable local entry for the RL-006 pilot. `status`, `letters`, `show` and
// `evidence` are read-only. `send-work`/`send-finish` save an explicitly
// addressed letter with a caller-supplied human label; they never judge
// quality, approve/rework/suspend, start/restart a client, or wake anyone.

import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import { PILOT_RECIPIENT } from './config.mjs';
import {
  pilotPendingLetters,
  readPilotLetters,
  readProxyState,
  savePilotLetter,
} from './messenger.mjs';

const sha256 = (text) => createHash('sha256').update(text).digest('hex');
function parseCli(argv) {
  const args = {};
  const positionals = [];
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (!arg.startsWith('--')) {
      positionals.push(arg);
      continue;
    }
    const key = arg.slice(2);
    const next = argv[index + 1];
    if (next === undefined || next.startsWith('--')) args[key] = 'true';
    else {
      args[key] = next;
      index += 1;
    }
  }
  return { args, positionals };
}
async function readIf(filePath, fallback = null) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return fallback;
    throw error;
  }
}
async function listFiles(dir, base = dir) {
  let entries = [];
  try {
    entries = await fs.readdir(dir, { withFileTypes: true });
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const files = [];
  for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) files.push(...(await listFiles(full, base)));
    else files.push(path.relative(base, full));
  }
  return files;
}
function resolveInsidePilot(pilot, relative) {
  if (!relative || path.isAbsolute(relative)) {
    throw new Error('a relative path inside the pilot is required');
  }
  const resolved = path.resolve(pilot, relative);
  if (resolved !== pilot && !resolved.startsWith(`${pilot}${path.sep}`)) {
    throw new Error('path escapes the pilot');
  }
  return resolved;
}

const [command, ...rest] = process.argv.slice(2);
const { args, positionals } = parseCli(rest);
if (!args.pilot) {
  console.error('--pilot is required');
  process.exit(2);
}
const pilot = path.resolve(args.pilot);
const stateDir = args.state
  ? path.resolve(args.state)
  : (() => {
      const sibling = path.resolve(pilot, '..', 'run', 'proxy-runtime');
      return sibling;
    })();
let stateAvailable = false;
try {
  stateAvailable = (await readIf(path.join(stateDir, 'proxy-state.json'))) !== null;
} catch {
  stateAvailable = false;
}
const state = stateAvailable ? await readProxyState(stateDir) : null;

async function statusOutput() {
  const letters = await readPilotLetters(pilot);
  const pending = state
    ? await pilotPendingLetters(pilot, stateDir, PILOT_RECIPIENT)
    : null;
  const files = await listFiles(pilot);
  const reports = {};
  for (const name of ['report.md', 'report-v2.md']) {
    const text = await readIf(path.join(pilot, name));
    reports[name] = text === null
      ? null
      : {
          present: true,
          chars: Array.from(text).length,
          lines: text.split('\n').length,
          sha256: sha256(text),
        };
  }
  const receipts = {};
  for (const name of ['receipt-001.json', 'receipt-002.json', 'close-ack.json']) {
    receipts[name] = (await readIf(path.join(pilot, 'outbox', name))) !== null;
  }
  const reviews = {};
  for (const name of ['review-v1.md', 'review.md']) {
    const text = await readIf(path.join(pilot, name));
    reviews[name] = text === null
      ? null
      : {
          present: true,
          chars: Array.from(text).length,
          scriptedDisclaimer:
            text.includes('脚本演练') &&
            text.includes('不是老墨/院长的真实验收'),
        };
  }
  return {
    mode: 'rl006-pilot-status',
    reader: { pid: process.pid, writesPerformed: false },
    pilot: pilot,
    pilotFiles: files,
    letters: letters.letters.map((record) => ({
      fileName: record.fileName,
      letterId: record.envelope.letterId,
      kind: record.envelope.kind,
      taskId: record.envelope.taskId,
      round: record.envelope.round,
      material: record.envelope.material,
      consumed: state
        ? (state.consumedLetterIds ?? []).includes(record.envelope.letterId)
        : 'unknown-without-state',
    })),
    invalidLetters: letters.invalid,
    pendingLetters: pending
      ? pending.map((letter) => letter.letterId)
      : 'unknown-without-state',
    reports,
    receipts,
    reviews,
    evidenceFileCount: (await listFiles(path.join(pilot, 'evidence'))).length,
    proxyState: state
      ? {
          source: path.join(stateDir, 'proxy-state.json'),
          receiveCount: state.receiveCount,
          consumedLetterIds: state.consumedLetterIds,
          finished: state.finished,
          tasks: state.tasks ?? {},
        }
      : null,
    scriptedVsHuman: {
      reviewFilesAreScriptedRehearsal:
        reviews['review-v1.md']?.scriptedDisclaimer === true &&
        reviews['review.md']?.scriptedDisclaimer === true,
      realSuperiorAcceptanceInPilot: 'not recorded; formal acceptance belongs to the board review.md',
      note:
        'Human decisions sent through this CLI are recorded with sender "human:<by>" in messenger-log.jsonl; this CLI never creates a review file.',
    },
    automaticActions: [],
  };
}

try {
  if (command === 'status') {
    console.log(JSON.stringify(await statusOutput(), null, 2));
  } else if (command === 'letters') {
    const letters = await readPilotLetters(pilot);
    const pending = state
      ? await pilotPendingLetters(pilot, stateDir, PILOT_RECIPIENT)
      : null;
    console.log(
      JSON.stringify(
        {
          reader: { pid: process.pid, writesPerformed: false },
          letters: letters.letters.map((record) => ({
            fileName: record.fileName,
            envelope: record.envelope,
            consumed: state
              ? (state.consumedLetterIds ?? []).includes(record.envelope.letterId)
              : 'unknown-without-state',
          })),
          invalid: letters.invalid,
          pendingLetterIds: pending
            ? pending.map((letter) => letter.letterId)
            : 'unknown-without-state',
          proxyStateSource: stateAvailable ? stateDir : null,
        },
        null,
        2
      )
    );
  } else if (command === 'show') {
    const relative = args.file ?? positionals.join(' ');
    const target = resolveInsidePilot(pilot, relative);
    const text = await readIf(target);
    if (text === null) throw new Error(`file not found in pilot: ${relative}`);
    process.stdout.write(text);
    if (!text.endsWith('\n')) process.stdout.write('\n');
  } else if (command === 'evidence') {
    const files = await listFiles(path.join(pilot, 'evidence'));
    const items = [];
    for (const relative of files) {
      const text = await readIf(path.join(pilot, 'evidence', relative));
      items.push({
        path: `evidence/${relative}`,
        bytes: Buffer.byteLength(text, 'utf8'),
        sha256: sha256(text),
      });
    }
    console.log(JSON.stringify({ pilot, evidence: items }, null, 2));
  } else if (command === 'send-work' || command === 'send-finish') {
    if (!args.by) throw new Error('--by "<name or role>" is required for human sends');
    if (!args['letter-id']) throw new Error('--letter-id is required');
    if (!args['task-id']) throw new Error('--task-id is required');
    if (!args.material) throw new Error('--material is required');
    const round = Number(args.round);
    if (!Number.isInteger(round) || round < 1) {
      throw new Error('--round must be a positive integer');
    }
    const recipient = args.recipient ?? PILOT_RECIPIENT;
    const letter =
      command === 'send-work'
        ? {
            kind: 'work',
            taskId: args['task-id'],
            round,
            letterId: args['letter-id'],
            material: args.material,
            recipient,
          }
        : {
            kind: 'finish',
            taskId: args['task-id'],
            round,
            letterId: args['letter-id'],
            material: args.material,
            recipient,
            decision: args.decision,
          };
    if (command === 'send-finish' && !args.decision) {
      throw new Error('--decision "<explicit decision text>" is required');
    }
    const saved = await savePilotLetter({
      pilotDir: pilot,
      letter,
      sender: `human:${args.by}（人工；非脚本）`,
      tempDir: stateAvailable ? stateDir : null,
    });
    console.log(
      JSON.stringify(
        {
          saved,
          senderLog: `human:${args.by}（人工；非脚本）`,
          note:
            'A letter was saved into pilot/inbox. This CLI did not start/restart any employee, Proxy or DSH; if the Proxy is not running the letter stays pending. It did not judge quality or approve/rework/suspend.',
          automaticActions: [],
        },
        null,
        2
      )
    );
  } else {
    console.error(
      'usage: pilot-cli.mjs status|letters|show|evidence|send-work|send-finish --pilot <dir> [options]'
    );
    process.exitCode = 2;
  }
} catch (error) {
  console.error(String(error?.message ?? error));
  process.exitCode = 1;
}
