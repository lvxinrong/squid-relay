#!/usr/bin/env node
// RL-003 MCP stdio Proxy. It returns saved letters for one recipient, skips
// old/duplicate/expired/other-recipient letters, returns each letter once, and
// stops delivering after a finish decision. It does not know a total number of
// letters and never puts a count in rules or tool returns.

import { promises as fs } from 'node:fs';
import path from 'node:path';
import { McpServer } from '@modelcontextprotocol/server';
import { StdioServerTransport } from '@modelcontextprotocol/server/stdio';
import {
  applyDelivery,
  dedupeLettersByLetterId,
  envelopeHasOnlyAllowedFields,
  normalizeTaskBindings,
  normalizeEnvelope,
  selectNextDeliverable,
  validateCandidate,
} from './relay-core.mjs';

const runDir = process.env.RELAY_RUN_DIR;
const recipient = process.env.RELAY_RECIPIENT;
if (!runDir || !recipient) {
  console.error('RELAY_RUN_DIR and RELAY_RECIPIENT are required');
  process.exit(2);
}

const runtimeDir = process.env.RELAY_RUNTIME_DIR
  ? path.resolve(process.env.RELAY_RUNTIME_DIR)
  : path.join(runDir, 'runtime');
const eventsPath = path.join(runtimeDir, 'proxy-events.jsonl');
const statePath = path.join(runtimeDir, 'proxy-state.json');
const waitingPath = path.join(runtimeDir, 'proxy-waiting.json');
const bindingsPath = path.join(runtimeDir, 'task-bindings.json');
const inboxDir = process.env.RELAY_INBOX_DIR
  ? path.resolve(process.env.RELAY_INBOX_DIR)
  : path.join(runDir, 'mailbox', 'inbox');
const maxWaitMs = Number(process.env.RELAY_MAX_WAIT_MS ?? 120_000);
const maxReceiveCalls = Number(process.env.RELAY_MAX_RECEIVE_CALLS ?? 12);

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
  const state = stored
    ? {
        ...stored,
        receiveCount: Number.isInteger(stored.receiveCount)
          ? stored.receiveCount
          : 0,
        consumedLetterIds: Array.isArray(stored.consumedLetterIds)
          ? stored.consumedLetterIds
          : [],
        maxDeliveredWorkRound: Number.isInteger(stored.maxDeliveredWorkRound)
          ? stored.maxDeliveredWorkRound
          : 0,
        finished: stored.finished === true,
        tasks:
          stored.tasks && typeof stored.tasks === 'object' ? stored.tasks : {},
        bindings:
          stored.bindings && typeof stored.bindings === 'object'
            ? stored.bindings
            : {},
        requireBindings: stored.requireBindings === true,
      }
    : {
        receiveCount: 0,
        consumedLetterIds: [],
        maxDeliveredWorkRound: 0,
        finished: false,
        tasks: {},
        bindings: {},
        requireBindings: false,
      };
  const rawBindings = await readJsonIf(bindingsPath);
  if (rawBindings !== null) {
    state.bindings = normalizeTaskBindings(rawBindings, recipient);
    state.requireBindings = true;
  }
  return state;
}

async function saveState(state) {
  await writeAtomic(statePath, `${JSON.stringify(state, null, 2)}\n`);
}

async function writeWaiting(state) {
  await writeAtomic(waitingPath, `${JSON.stringify(state, null, 2)}\n`);
}

// RL-007: the superior may authorize the current round's finish or the next
// revision while the employee is already blocked in one long receive() call.
// Re-read the binding file before each selection instead of trusting only the
// snapshot loaded at call start. The file is replaced atomically by the
// superior's CLI; an invalid update is logged and never silently delivered.
async function refreshBindings(state, callId, receiveIndex, signature) {
  let rawBindings;
  try {
    rawBindings = await readJsonIf(bindingsPath);
  } catch (error) {
    await appendEvent({
      event: 'bindings_reload_error',
      callId,
      receiveIndex,
      message: String(error?.message ?? error).slice(0, 300),
    });
    return { state, signature, changed: false };
  }
  if (rawBindings === null) return { state, signature, changed: false };
  let bindings;
  try {
    bindings = normalizeTaskBindings(rawBindings, recipient);
  } catch (error) {
    await appendEvent({
      event: 'bindings_reload_error',
      callId,
      receiveIndex,
      message: String(error?.message ?? error).slice(0, 300),
    });
    return { state, signature, changed: false };
  }
  const nextSignature = JSON.stringify(bindings);
  if (nextSignature === signature) {
    if (state.requireBindings === true) return { state, signature, changed: false };
  }
  await appendEvent({
    event: 'bindings_reloaded',
    callId,
    receiveIndex,
    tasks: Object.values(bindings).map((task) => ({
      taskId: task.taskId,
      workRounds: Object.keys(task.workRounds).map(Number).sort((a, b) => a - b),
      finishRound: task.finish?.round ?? null,
    })),
  });
  return {
    state: { ...state, bindings, requireBindings: true },
    signature: nextSignature,
    changed: true,
  };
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
  const letters = scan.records.map((record) => record.envelope);
  const next = selectNextDeliverable(letters, state, recipient);
  if (!next) return null;
  return {
    envelope: next,
    record: scan.records.find(
      (record) => record.envelope.letterId === next.letterId
    ),
  };
}

async function logIgnoredLetters(scan, state, callId, receiveIndex, seen) {
  const deduped = dedupeLettersByLetterId(
    scan.records.map((record) => record.envelope)
  );
  for (const letter of deduped) {
    const validation = validateCandidate(letter, state, recipient);
    if (validation.deliverable) continue;
    if (!validation.reason || validation.reason === 'already_consumed') continue;
    const key = `${letter.letterId}:${validation.reason}`;
    if (seen.has(key)) continue;
    seen.add(key);
    const record = scan.records.find(
      (candidate) => candidate.envelope.letterId === letter.letterId
    );
    await appendEvent({
      event: 'letter_rejected',
      callId,
      receiveIndex,
      reason: validation.reason,
      letterId: letter.letterId,
      kind: letter.kind,
      taskId: letter.taskId,
      round: letter.round,
      recipient: letter.recipient,
      material: letter.material,
      decision: letter.decision ?? null,
      checks: validation.checks,
      fileName: record?.fileName ?? null,
    });
  }
  for (const item of scan.invalid) {
    const key = `invalid:${item.fileName}`;
    if (seen.has(key)) continue;
    seen.add(key);
    await appendEvent({
      event: 'invalid_letter_envelope',
      callId,
      receiveIndex,
      fileName: item.fileName,
      error: item.error,
    });
  }
}

let receiveQueue = Promise.resolve();

async function handleReceive(_args, extra) {
  const callId = String(extra?.requestId ?? `receive-${Date.now()}`);
  const callStartEpoch = Date.now();
  const signal = extra?.signal;

  let state = await loadState();
  const receiveIndex = state.receiveCount + 1;
  state = { ...state, receiveCount: receiveIndex };
  let bindingSignature = JSON.stringify(state.bindings ?? {});
  await saveState(state);
  await appendEvent({
    event: 'receive_call',
    callId,
    receiveIndex,
    callStartEpoch,
  });

  if (!Number.isInteger(maxReceiveCalls) || receiveIndex > maxReceiveCalls) {
    await appendEvent({
      event: 'receive_limit_reached',
      callId,
      receiveIndex,
    });
    // Do not expose a fixed mailbox size or script count to the employee.
    throw new Error('relay temporarily unavailable');
  }

  const seenIgnored = new Set();
  let refreshed = await refreshBindings(
    state,
    callId,
    receiveIndex,
    bindingSignature
  );
  state = refreshed.state;
  bindingSignature = refreshed.signature;
  const scanAtCall = await scanInbox();
  await logIgnoredLetters(scanAtCall, state, callId, receiveIndex, seenIgnored);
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
    state = applyDelivery(state, envelope);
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
      kind: envelope.kind,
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

      refreshed = await refreshBindings(
        state,
        callId,
        receiveIndex,
        bindingSignature
      );
      state = refreshed.state;
      bindingSignature = refreshed.signature;
      const scan = await scanInbox();
      await logIgnoredLetters(scan, state, callId, receiveIndex, seenIgnored);
      const next = selectNext(scan, state);
      if (next) {
        const { envelope, record } = next;
        state = applyDelivery(state, envelope);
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
          kind: envelope.kind,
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
  name: 'squid-relay-mcp-rl003',
  version: '0.1.0',
});

server.registerTool(
  'receive',
  {
    title: 'Wait for the next relay letter',
    description:
      'Return the next saved relay letter addressed to this recipient. A letter ' +
      'may be a work letter or a finish decision. Letters already consumed, ' +
      'duplicated, expired, or addressed to another recipient are ignored. ' +
      'Call with an empty object.',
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
  recipient,
  inboxDir,
});
await server.connect(new StdioServerTransport());
