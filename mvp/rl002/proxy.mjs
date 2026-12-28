#!/usr/bin/env node
// RL-002 MCP stdio Proxy. It exposes receive(), returns each saved letter at
// most once, and returns only the four envelope fields. It never reads the
// blackboard, never writes a receipt, and never calls a model.

import { promises as fs } from 'node:fs';
import path from 'node:path';
import { McpServer } from '@modelcontextprotocol/server';
import { StdioServerTransport } from '@modelcontextprotocol/server/stdio';
import {
  consumeLetter,
  envelopeHasOnlyAllowedFields,
  normalizeEnvelope,
  selectNextLetter,
} from './relay-core.mjs';

const runDir = process.env.RELAY_RUN_DIR;
if (!runDir) {
  console.error('RELAY_RUN_DIR is required');
  process.exit(2);
}

const runtimeDir = path.join(runDir, 'runtime');
const eventsPath = path.join(runtimeDir, 'proxy-events.jsonl');
const statePath = path.join(runtimeDir, 'proxy-state.json');
const waitingPath = path.join(runtimeDir, 'proxy-waiting.json');
const inboxDir = path.join(runDir, 'mailbox', 'inbox');
const maxWaitMs = Number(process.env.RELAY_MAX_WAIT_MS ?? 180_000);
const expectedLetters = Number(process.env.RELAY_EXPECTED_LETTERS ?? 2);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function appendEvent(event) {
  const record = {
    ts: new Date().toISOString(),
    epochMs: Date.now(),
    pid: process.pid,
    ...event,
  };
  await fs.appendFile(eventsPath, `${JSON.stringify(record)}\n`, 'utf8');
}

async function writeAtomic(filePath, content) {
  const tmp = `${filePath}.tmp-${process.pid}-${Date.now()}`;
  const handle = await fs.open(tmp, 'w', 0o600);
  try {
    await handle.writeFile(content, 'utf8');
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fs.rename(tmp, filePath);
}

async function readJsonIf(filePath) {
  try {
    return JSON.parse(await fs.readFile(filePath, 'utf8'));
  } catch (error) {
    if (error?.code === 'ENOENT') return null;
    throw error;
  }
}

async function loadState() {
  const stored = await readJsonIf(statePath);
  if (!stored) {
    return { receiveCount: 0, consumedLetterIds: [] };
  }
  return {
    ...stored,
    receiveCount: Number.isInteger(stored.receiveCount)
      ? stored.receiveCount
      : 0,
    consumedLetterIds: Array.isArray(stored.consumedLetterIds)
      ? stored.consumedLetterIds
      : [],
  };
}

async function saveState(state) {
  await writeAtomic(statePath, `${JSON.stringify(state, null, 2)}\n`);
}

async function writeWaiting(state) {
  await writeAtomic(waitingPath, `${JSON.stringify(state, null, 2)}\n`);
}

async function scanInbox() {
  let names = [];
  try {
    names = (await fs.readdir(inboxDir))
      .filter((name) => name.endsWith('.json'))
      .sort();
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
    return { records: [], invalid: [] };
  }
  const records = [];
  const invalid = [];
  for (const fileName of names) {
    const filePath = path.join(inboxDir, fileName);
    try {
      const raw = await fs.readFile(filePath, 'utf8');
      const parsed = JSON.parse(raw);
      const envelope = normalizeEnvelope(parsed);
      const stat = await fs.stat(filePath);
      records.push({
        fileName,
        envelope,
        fileMtimeEpoch: stat.mtimeMs,
        fileBytes: Buffer.byteLength(raw),
        onlyAllowedFields: envelopeHasOnlyAllowedFields(parsed),
      });
    } catch (error) {
      invalid.push({
        fileName,
        error: String(error?.message ?? error).slice(0, 200),
      });
    }
  }
  return { records, invalid };
}

function selectNext(scan, state) {
  const next = selectNextLetter(
    scan.records.map((record) => record.envelope),
    state.consumedLetterIds
  );
  if (!next) return null;
  return {
    envelope: next,
    record: scan.records.find(
      (record) => record.envelope.letterId === next.letterId
    ),
  };
}

let receiveQueue = Promise.resolve();

async function handleReceive(_args, extra) {
  const callId = String(extra?.requestId ?? `receive-${Date.now()}`);
  const callStartEpoch = Date.now();
  const signal = extra?.signal;

  let state = await loadState();
  const receiveIndex = state.receiveCount + 1;
  state = { ...state, receiveCount: receiveIndex };
  await saveState(state);
  await appendEvent({
    event: 'receive_call',
    callId,
    receiveIndex,
    callStartEpoch,
  });

  if (!Number.isInteger(expectedLetters) || receiveIndex > expectedLetters) {
    await appendEvent({
      event: 'receive_after_expected_end',
      callId,
      receiveIndex,
      expectedLetters,
    });
    throw new Error(
      `receive() called ${receiveIndex} times; only ${expectedLetters} letters are expected`
    );
  }

  const scanAtCall = await scanInbox();
  const nextAtCall = selectNext(scanAtCall, state);

  if (nextAtCall) {
    const { envelope, record } = nextAtCall;
    await appendEvent({
      event: 'pre_saved_letter_found',
      callId,
      receiveIndex,
      envelope,
      fileName: record?.fileName ?? null,
      letterPresentAtCall: true,
      letterFileMtimeEpoch: record?.fileMtimeEpoch ?? null,
      envelopeOnlyAllowedFields: record?.onlyAllowedFields ?? null,
      callStartEpoch,
    });
    state = consumeLetter(state, envelope);
    await saveState(state);
    const returnedAtEpoch = Date.now();
    await appendEvent({
      event: 'letter_consumed',
      callId,
      receiveIndex,
      envelope,
      fileName: record?.fileName ?? null,
      letterPresentAtCall: true,
      consumedAtEpoch: returnedAtEpoch,
    });
    await appendEvent({
      event: 'tool_return',
      callId,
      receiveIndex,
      returned: envelope,
      returnedAtEpoch,
      waitedMs: returnedAtEpoch - callStartEpoch,
    });
    await writeWaiting({
      state: 'returned',
      receiveIndex,
      callId,
      letterId: envelope.letterId,
      letterPresentAtCall: true,
      returnedAtEpoch,
      waitedMs: returnedAtEpoch - callStartEpoch,
    });
    return { content: [{ type: 'text', text: JSON.stringify(envelope) }] };
  }

  const waitStartEpoch = Date.now();
  await appendEvent({
    event: 'wait_started',
    callId,
    receiveIndex,
    waitStartEpoch,
  });
  await writeWaiting({
    state: 'waiting',
    receiveIndex,
    callId,
    pid: process.pid,
    epochMs: waitStartEpoch,
    iso: new Date(waitStartEpoch).toISOString(),
  });

  const deadline = waitStartEpoch + maxWaitMs;
  try {
    while (Date.now() < deadline) {
      if (signal?.aborted) {
        await appendEvent({
          event: 'receive_aborted',
          callId,
          receiveIndex,
          elapsedMs: Date.now() - waitStartEpoch,
        });
        await writeWaiting({
          state: 'aborted',
          receiveIndex,
          callId,
          epochMs: Date.now(),
          elapsedMs: Date.now() - waitStartEpoch,
        });
        throw new Error('receive() was cancelled before a letter arrived');
      }

      const scan = await scanInbox();
      const next = selectNext(scan, state);
      if (next) {
        const { envelope, record } = next;
        state = consumeLetter(state, envelope);
        await saveState(state);
        const returnedAtEpoch = Date.now();
        await appendEvent({
          event: 'letter_consumed',
          callId,
          receiveIndex,
          envelope,
          fileName: record?.fileName ?? null,
          letterPresentAtCall: false,
          envelopeOnlyAllowedFields: record?.onlyAllowedFields ?? null,
          consumedAtEpoch: returnedAtEpoch,
        });
        await appendEvent({
          event: 'tool_return',
          callId,
          receiveIndex,
          returned: envelope,
          returnedAtEpoch,
          waitedMs: returnedAtEpoch - waitStartEpoch,
        });
        await writeWaiting({
          state: 'returned',
          receiveIndex,
          callId,
          letterId: envelope.letterId,
          returnedAtEpoch,
          waitedMs: returnedAtEpoch - waitStartEpoch,
        });
        return { content: [{ type: 'text', text: JSON.stringify(envelope) }] };
      }
      await sleep(100);
    }

    await appendEvent({
      event: 'receive_timeout',
      callId,
      receiveIndex,
      waitedMs: Date.now() - waitStartEpoch,
    });
    await writeWaiting({
      state: 'timeout',
      receiveIndex,
      callId,
      epochMs: Date.now(),
      waitedMs: Date.now() - waitStartEpoch,
    });
    throw new Error('receive() timed out before a letter arrived');
  } catch (error) {
    await appendEvent({
      event: 'receive_error',
      callId,
      receiveIndex,
      name: error?.name ?? 'Error',
      message: String(error?.message ?? error).slice(0, 300),
      elapsedMs: Date.now() - waitStartEpoch,
    });
    throw error;
  }
}

function receive(args, extra) {
  const run = receiveQueue.then(() => handleReceive(args, extra));
  receiveQueue = run.catch(() => {});
  return run;
}

const server = new McpServer({
  name: 'squid-relay-mcp-rl002',
  version: '0.1.0',
});

server.registerTool(
  'receive',
  {
    title: 'Wait for the next relay letter',
    description:
      'Return the next saved squid-relay letter envelope, waiting if necessary. ' +
      'Only taskId, round, letterId, and material are returned. Each consumed ' +
      'letter is never returned twice. Call with an empty object.',
    inputSchema: {},
  },
  receive
);

process.on('SIGTERM', async () => {
  try {
    await appendEvent({ event: 'proxy_signal', signal: 'SIGTERM' });
  } finally {
    process.exit(0);
  }
});

process.on('uncaughtException', async (error) => {
  try {
    await appendEvent({
      event: 'proxy_uncaught',
      message: String(error?.message ?? error).slice(0, 300),
    });
  } finally {
    process.exit(1);
  }
});

await appendEvent({
  event: 'proxy_started',
  maxWaitMs,
  expectedLetters,
  inboxDir,
});
await server.connect(new StdioServerTransport());
