#!/usr/bin/env node
// Sanitize and independently check one RL-002 formal run. The script never
// copies the credential store, raw DSH session files, raw session IDs, or
// assistant prose.

import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  computeSecondLetterReleaseEpoch,
  envelopeHasOnlyAllowedFields,
  validateReceipt,
} from './relay-core.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const sha256 = (text) => createHash('sha256').update(text).digest('hex');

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

async function readIf(filePath, fallback = null) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return fallback;
    throw error;
  }
}

async function readJsonIf(filePath, fallback = null) {
  const text = await readIf(filePath);
  return text === null ? fallback : JSON.parse(text);
}

async function readJsonlIf(filePath) {
  const text = await readIf(filePath, '');
  return text
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => JSON.parse(line));
}

async function writeText(filePath, text) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(filePath, text, 'utf8');
}

async function writeJson(filePath, value) {
  await writeText(filePath, `${JSON.stringify(value, null, 2)}\n`);
}

async function writeJsonl(filePath, rows) {
  await writeText(
    filePath,
    rows.length ? `${rows.map((row) => JSON.stringify(row)).join('\n')}\n` : ''
  );
}

function compactTimelineEvent(source, record) {
  const base = { epochMs: record.epochMs, source, event: record.event };
  const fields = [
    'childPid',
    'exitCode',
    'exitSignal',
    'phase',
    'callId',
    'tool',
    'status',
    'receiveIndex',
    'letterId',
    'sequence',
    'round',
    'path',
    'waitedMs',
    'elapsedMs',
    'elapsedSinceTimerStartMs',
    'elapsedSinceWaitStartMs',
    'requiredMs',
    'valid',
    'reason',
    'envelope',
    'markerInEnvelope',
    'sessionRef',
    'returned',
    'receiptDeadlineEpoch',
    'conditionDeadlineEpoch',
    'timerStartEpoch',
    'minDelayMs',
  ];
  for (const field of fields) {
    if (record[field] !== undefined) base[field] = record[field];
  }
  return base;
}

function canonicalJson(value) {
  if (Array.isArray(value)) return value.map(canonicalJson);
  if (value && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) {
      out[key] = canonicalJson(value[key]);
    }
    return out;
  }
  return value;
}

function sameJson(left, right) {
  return JSON.stringify(canonicalJson(left)) === JSON.stringify(canonicalJson(right));
}

const args = parseArgs(process.argv.slice(2));
if (!args['run-dir'] || !args['out-dir']) {
  console.error('--run-dir and --out-dir are required');
  process.exit(2);
}

const runDir = path.resolve(args['run-dir']);
const realRunDir = await fs.realpath(runDir);
const outDir = path.resolve(args['out-dir']);
const artifactsDir = path.join(outDir, 'artifacts');
const runtimeDir = path.join(runDir, 'runtime');

const replacements = [
  [realRunDir, '<RUN_DIR>'],
  [runDir, '<RUN_DIR>'],
];

function cleanText(text) {
  if (typeof text !== 'string') return text;
  let out = text;
  for (const [from, to] of replacements) out = out.split(from).join(to);
  return out
    .replace(/sk-[A-Za-z0-9_-]{16,}/g, '<REDACTED_KEY>')
    .replace(/(Bearer\s+)[A-Za-z0-9._-]{16,}/g, '$1<REDACTED>')
    .replace(/(x-dsh-auth-token["':\s]+)[^\s"',}]+/gi, '$1<REDACTED>');
}

function cleanDeep(value) {
  if (typeof value === 'string') return cleanText(value);
  if (Array.isArray(value)) return value.map(cleanDeep);
  if (value && typeof value === 'object') {
    const out = {};
    for (const [key, item] of Object.entries(value)) out[key] = cleanDeep(item);
    return out;
  }
  return value;
}

const runConfig = await readJsonIf(path.join(runtimeDir, 'run-config.json'), {});
const trialResult = await readJsonIf(
  path.join(runtimeDir, 'trial-result.json'),
  {}
);
const launchEvents = await readJsonlIf(
  path.join(runtimeDir, 'launch-events.jsonl')
);
const proxyEvents = await readJsonlIf(
  path.join(runtimeDir, 'proxy-events.jsonl')
);
const messengerEvents = await readJsonlIf(
  path.join(runtimeDir, 'messenger-events.jsonl')
);
const dshObservedRaw = await readJsonlIf(
  path.join(runtimeDir, 'dsh-events-observed.jsonl')
);
const messengerResult = await readJsonIf(
  path.join(runtimeDir, 'messenger-result.json'),
  null
);
const proxyState = await readJsonIf(
  path.join(runtimeDir, 'proxy-state.json'),
  null
);
const proxyWaiting = await readJsonIf(
  path.join(runtimeDir, 'proxy-waiting.json'),
  null
);
const promptText = await readIf(path.join(runDir, 'prompt.txt'), '');
const taskV1 = await readIf(path.join(runDir, 'blackboard', 'task.v1.md'), '');
const taskV2 = await readIf(path.join(runDir, 'blackboard', 'task.v2.md'), '');
const letter1Text = await readIf(
  path.join(runDir, 'mailbox', 'inbox', 'letter-001.json'),
  ''
);
const letter2Text = await readIf(
  path.join(runDir, 'mailbox', 'inbox', 'letter-002.json'),
  ''
);
const receipt1Text = await readIf(
  path.join(runDir, 'mailbox', 'outbox', 'receipt-001.json'),
  ''
);
const receipt2Text = await readIf(
  path.join(runDir, 'mailbox', 'outbox', 'receipt-002.json'),
  ''
);
const overlayText = await readIf(path.join(runDir, 'dsh-mcp-overlay.yml'), '');
const dshStderr = await readIf(path.join(runtimeDir, 'dsh-stderr.log'), '');

const inboxFiles = (
  await fs.readdir(path.join(runDir, 'mailbox', 'inbox'))
).filter((name) => name.endsWith('.json'));
const outboxFiles = (
  await fs.readdir(path.join(runDir, 'mailbox', 'outbox'))
).filter((name) => name.endsWith('.json'));
const blackboardFiles = (
  await fs.readdir(path.join(runDir, 'blackboard'))
).filter((name) => name.endsWith('.md'));

let envelope1 = null;
let envelope2 = null;
let receipt1 = null;
let receipt2 = null;
try {
  envelope1 = JSON.parse(letter1Text);
} catch {}
try {
  envelope2 = JSON.parse(letter2Text);
} catch {}
try {
  receipt1 = JSON.parse(receipt1Text);
} catch {}
try {
  receipt2 = JSON.parse(receipt2Text);
} catch {}

const markerA = taskV1.match(/^标记：(.+)$/m)?.[1]?.trim() ?? null;
const markerB = taskV2.match(/^标记：(.+)$/m)?.[1]?.trim() ?? null;
const markerASha256 = markerA ? sha256(markerA) : null;
const markerBSha256 = markerB ? sha256(markerB) : null;
const taskId = runConfig.taskId ?? 'RL-002-R1';
const sessionAlias = runConfig.sessionAlias ?? 'employee-rl001';

const expectedLetter1 = {
  taskId,
  round: 1,
  letterId: `${taskId}-L001`,
  material: 'blackboard/task.v1.md',
};
const expectedLetter2 = {
  taskId,
  round: 2,
  letterId: `${taskId}-L002`,
  material: 'blackboard/task.v2.md',
};
const expectedReceipt1 = {
  ...expectedLetter1,
  materialVersion: 1,
  marker: markerA,
  sessionAlias,
};
const expectedReceipt2 = {
  ...expectedLetter2,
  materialVersion: 2,
  marker: markerB,
  sessionAlias,
};
const receipt1Check = validateReceipt(receipt1, expectedReceipt1);
const receipt2Check = validateReceipt(receipt2, expectedReceipt2);
const crossRoundCheck = validateReceipt(receipt1, expectedReceipt2);

const dshObserved = dshObservedRaw.map((record) => ({
  epochMs: record.observedAtEpoch,
  observedAt: record.observedAt,
  event: record.event,
}));
const rawSessionIds = new Set();
for (const record of dshObserved) {
  if (record.event?.sessionId) rawSessionIds.add(String(record.event.sessionId));
}
const rawSessionId =
  dshObserved.find((record) => record.event?.type === 'session')?.event
    ?.sessionId ?? null;
const sessionRef = rawSessionId
  ? `session-sha256:${sha256(String(rawSessionId)).slice(0, 16)}`
  : null;

const toolByCallId = new Map();
const dshEvents = [];
for (const record of dshObserved) {
  const event = record.event;
  if (event?.type === 'session') {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'session',
      sessionRef,
      cwd: cleanText(String(event.cwd ?? '')),
    });
  } else if (event?.type === 'final') {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'final',
      sessionRef,
      reason: event.reason ?? null,
      text:
        typeof event.text === 'string' ? event.text.slice(0, 100) : undefined,
    });
  } else if (event?.type === 'tool_call') {
    toolByCallId.set(event.callId, event.tool);
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'tool_call',
      callId: event.callId,
      tool: event.tool,
      input: cleanDeep(event.input ?? {}),
    });
  } else if (event?.type === 'tool_result') {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'tool_result',
      callId: event.callId,
      tool: toolByCallId.get(event.callId) ?? null,
      status: event.status,
      result:
        typeof event.result === 'string'
          ? cleanText(event.result)
          : cleanDeep(event.result),
    });
  } else if (
    event?.type === 'status' &&
    (event.phase === 'turn_start' || event.phase === 'turn_end')
  ) {
    dshEvents.push({
      observedAt: record.observedAt,
      observedAtEpoch: record.epochMs,
      type: 'status',
      phase: event.phase,
      turn: event.turn,
      reason: event.reason ?? null,
    });
  }
}

const toolTrace = dshEvents
  .filter((event) => event.type === 'tool_call')
  .map((call) => {
    const result = dshEvents.find(
      (event) => event.type === 'tool_result' && event.callId === call.callId
    );
    return {
      tool: call.tool,
      callId: call.callId,
      status: result?.status ?? 'missing',
      observedAtEpoch: call.observedAtEpoch,
    };
  });
const nonCompletedToolResults = dshEvents
  .filter(
    (event) =>
      event.type === 'tool_result' &&
      event.status !== undefined &&
      event.status !== 'completed'
  )
  .map((event) => ({
    tool: event.tool,
    callId: event.callId,
    status: event.status,
    resultPreview:
      typeof event.result === 'string'
        ? event.result.slice(0, 400)
        : cleanDeep(event.result),
  }));

const sessionEvent = dshEvents.find((event) => event.type === 'session');
const finalEvent = dshEvents.find((event) => event.type === 'final');
const receiveCalls = dshEvents
  .filter(
    (event) =>
      event.type === 'tool_call' && event.tool === 'mcp__relay__receive'
  )
  .sort((left, right) => left.observedAtEpoch - right.observedAtEpoch);
const receiveResults = receiveCalls.map((call) =>
  dshEvents.find(
    (event) => event.type === 'tool_result' && event.callId === call.callId
  )
);
const parsedReceiveResults = receiveResults.map((result) => {
  try {
    return result ? JSON.parse(result.result) : null;
  } catch {
    return null;
  }
});
const readCalls = dshEvents.filter(
  (event) => event.type === 'tool_call' && event.tool === 'read'
);
const writeCalls = dshEvents.filter(
  (event) => event.type === 'tool_call' && event.tool === 'write'
);
function findRead(round) {
  const suffix = `blackboard/task.v${round}.md`;
  const call = readCalls.find(
    (event) =>
      typeof event.input?.file_path === 'string' &&
      event.input.file_path.endsWith(suffix)
  );
  return {
    call,
    result: call
      ? dshEvents.find(
          (event) =>
            event.type === 'tool_result' && event.callId === call.callId
        )
      : null,
  };
}
function findWrite(round) {
  const suffix = `mailbox/outbox/receipt-00${round}.json`;
  const call = writeCalls.find(
    (event) =>
      typeof event.input?.file_path === 'string' &&
      event.input.file_path.endsWith(suffix)
  );
  return {
    call,
    result: call
      ? dshEvents.find(
          (event) =>
            event.type === 'tool_result' && event.callId === call.callId
        )
      : null,
  };
}
const read1 = findRead(1);
const read2 = findRead(2);
const write1 = findWrite(1);
const write2 = findWrite(2);
let writtenReceipt1 = null;
let writtenReceipt2 = null;
try {
  writtenReceipt1 = JSON.parse(write1.call?.input?.content ?? '');
} catch {}
try {
  writtenReceipt2 = JSON.parse(write2.call?.input?.content ?? '');
} catch {}

const waitStartedEvents = proxyEvents.filter(
  (event) => event.event === 'wait_started'
);
const waitStarted2 = waitStartedEvents.find(
  (event) => event.receiveIndex === 2
);
const proxyReceiveCalls = proxyEvents.filter(
  (event) => event.event === 'receive_call'
);
const proxyToolReturns = proxyEvents.filter(
  (event) => event.event === 'tool_return'
);
const preSavedLetter = proxyEvents.find(
  (event) =>
    event.event === 'pre_saved_letter_found' && event.receiveIndex === 1
);
const proxyReturn1 = proxyToolReturns.find(
  (event) => event.receiveIndex === 1
);
const proxyReturn2 = proxyToolReturns.find(
  (event) => event.receiveIndex === 2
);
const boardV1 = messengerEvents.find((event) => event.event === 'board_v1_written');
const boardV2 = messengerEvents.find((event) => event.event === 'board_v2_written');
const letterSavedEvents = messengerEvents
  .filter((event) => event.event === 'letter_saved')
  .sort((left, right) => left.sequence - right.sequence);
const letter1Saved = letterSavedEvents.find((event) => event.sequence === 1);
const letter2Saved = letterSavedEvents.find((event) => event.sequence === 2);
const receipt1Verified = messengerEvents.find(
  (event) => event.event === 'receipt1_verified'
);
const receipt2Verified = messengerEvents.find(
  (event) => event.event === 'receipt2_verified'
);
const receive2WaitObserved = messengerEvents.find(
  (event) => event.event === 'receive2_wait_observed'
);
const conditionsMet = messengerEvents.find(
  (event) => event.event === 'conditions_met'
);
const secondWaitElapsed = messengerEvents.find(
  (event) => event.event === 'second_wait_elapsed'
);
const clientSpawned = launchEvents.find(
  (event) => event.event === 'client_spawned'
);
const letter1SavedObserved = launchEvents.find(
  (event) => event.event === 'letter1_saved_observed'
);
const credentialsRemoved = launchEvents.find(
  (event) => event.event === 'credentials_copy_removed'
);
const clientTimeoutEvent = launchEvents.find(
  (event) => event.event === 'client_timeout'
);
const timeoutEvents = [
  ...launchEvents.filter((event) =>
    ['client_timeout', 'client_exited_before_messenger_result'].includes(
      event.event
    )
  ),
  ...messengerEvents.filter((event) =>
    ['condition_timeout', 'receipt2_timeout', 'messenger_error'].includes(
      event.event
    )
  ),
  ...proxyEvents.filter((event) =>
    ['receive_timeout', 'receive_aborted', 'receive_error'].includes(
      event.event
    )
  ),
];

const receipt1VerifiedEpoch = receipt1Verified?.receiptSeenAtEpoch ?? null;
const receipt2VerifiedEpoch =
  receipt2Verified?.receipt2SeenAtEpoch ??
  receipt2Verified?.receipt2VerifiedEpoch ??
  null;
const secondWaitStartEpoch =
  waitStarted2?.waitStartEpoch ?? receive2WaitObserved?.waitStartEpoch ?? null;
const minDelayMs =
  Number(runConfig.minDelayMs) ||
  Number(messengerResult?.requiredMinDelayMs) ||
  0;
const timerStartEpoch =
  receipt1VerifiedEpoch !== null && secondWaitStartEpoch !== null
    ? Math.max(receipt1VerifiedEpoch, secondWaitStartEpoch)
    : null;
const expectedReleaseEpoch =
  timerStartEpoch !== null && minDelayMs > 0
    ? computeSecondLetterReleaseEpoch({
        receipt1VerifiedEpoch,
        secondWaitStartEpoch,
        minDelayMs,
      })
    : null;

const firstLetterPreSavedBeforeClient =
  Boolean(letter1Saved) &&
  Boolean(clientSpawned) &&
  Boolean(letter1SavedObserved) &&
  letter1Saved.savedAtEpoch < clientSpawned.epochMs &&
  letter1SavedObserved.epochMs <= clientSpawned.epochMs;
const firstReceiveFromPreSaved =
  Boolean(preSavedLetter) &&
  preSavedLetter.letterPresentAtCall === true &&
  preSavedLetter.envelope?.letterId === expectedLetter1.letterId &&
  Number.isFinite(preSavedLetter.letterFileMtimeEpoch) &&
  preSavedLetter.letterFileMtimeEpoch < preSavedLetter.callStartEpoch &&
  !waitStartedEvents.some((event) => event.receiveIndex === 1) &&
  receiveCalls.length === 2 &&
  receiveResults[0]?.status === 'completed' &&
  sameJson(parsedReceiveResults[0], expectedLetter1);
const oldLetterNotReconsumed =
  receiveCalls.length === 2 &&
  parsedReceiveResults[1] &&
  parsedReceiveResults[1].letterId === expectedLetter2.letterId &&
  preSavedLetter &&
  proxyReturn2?.returned?.letterId === expectedLetter2.letterId &&
  proxyEvents.some(
    (event) =>
      event.event === 'letter_consumed' &&
      event.receiveIndex === 2 &&
      event.envelope?.letterId === expectedLetter2.letterId
  ) &&
  !proxyEvents.some((event) => event.event === 'receive_after_expected_end');
const exactlyTwoLettersSaved =
  letterSavedEvents.length === 2 &&
  letterSavedEvents[0]?.sequence === 1 &&
  letterSavedEvents[1]?.sequence === 2 &&
  new Set(letterSavedEvents.map((event) => event.letterId)).size === 2 &&
  inboxFiles.length === 2 &&
  sameJson(envelope1, expectedLetter1) &&
  sameJson(envelope2, expectedLetter2);
const envelopesOnlyAllowedFields =
  envelopeHasOnlyAllowedFields(envelope1) &&
  envelopeHasOnlyAllowedFields(envelope2) &&
  envelopeHasOnlyAllowedFields(parsedReceiveResults[0]) &&
  envelopeHasOnlyAllowedFields(parsedReceiveResults[1]) &&
  envelopeHasOnlyAllowedFields(proxyReturn1?.returned) &&
  envelopeHasOnlyAllowedFields(proxyReturn2?.returned);
const eachLetterReturnedOnce =
  proxyToolReturns.length === 2 &&
  proxyToolReturns[0]?.receiveIndex === 1 &&
  proxyToolReturns[1]?.receiveIndex === 2 &&
  proxyToolReturns[0]?.returned?.letterId === expectedLetter1.letterId &&
  proxyToolReturns[1]?.returned?.letterId === expectedLetter2.letterId &&
  proxyState?.receiveCount === 2 &&
  JSON.stringify(proxyState?.consumedLetterIds) ===
    JSON.stringify([expectedLetter1.letterId, expectedLetter2.letterId]) &&
  proxyReceiveCalls.length === 2;
const receipt1Matches =
  receipt1Check.valid &&
  sameJson(writtenReceipt1, receipt1) &&
  write1.result?.status === 'completed';
const receipt2Matches =
  receipt2Check.valid &&
  sameJson(writtenReceipt2, receipt2) &&
  write2.result?.status === 'completed';
const receipt1WrittenBeforeSecondReceive =
  Boolean(write1.result) &&
  Boolean(receiveCalls[1]) &&
  write1.result.observedAtEpoch <= receiveCalls[1].observedAtEpoch;
const firstReadCorrect =
  read1.result?.status === 'completed' &&
  markerA !== null &&
  read1.result.result.includes(markerA) &&
  receiveResults[0]?.status === 'completed' &&
  read1.call.observedAtEpoch >= receiveResults[0].observedAtEpoch;
const secondReadCorrect =
  read2.result?.status === 'completed' &&
  markerB !== null &&
  read2.result.result.includes(markerB) &&
  receiveResults[1]?.status === 'completed' &&
  read2.call.observedAtEpoch >= receiveResults[1].observedAtEpoch;
const readWriteOrder =
  receiveCalls.length === 2 &&
  Boolean(read1.call) &&
  Boolean(read1.result) &&
  Boolean(write1.call) &&
  Boolean(write1.result) &&
  Boolean(read2.call) &&
  Boolean(read2.result) &&
  Boolean(write2.call) &&
  Boolean(write2.result) &&
  receiveCalls[0].observedAtEpoch <= receiveResults[0].observedAtEpoch &&
  receiveResults[0].observedAtEpoch <= read1.call.observedAtEpoch &&
  read1.call.observedAtEpoch <= read1.result.observedAtEpoch &&
  read1.result.observedAtEpoch <= write1.call.observedAtEpoch &&
  write1.call.observedAtEpoch <= write1.result.observedAtEpoch &&
  write1.result.observedAtEpoch <= receiveCalls[1].observedAtEpoch &&
  receiveCalls[1].observedAtEpoch <= receiveResults[1].observedAtEpoch &&
  receiveResults[1].observedAtEpoch <= read2.call.observedAtEpoch &&
  read2.call.observedAtEpoch <= read2.result.observedAtEpoch &&
  read2.result.observedAtEpoch <= write2.call.observedAtEpoch &&
  write2.call.observedAtEpoch <= write2.result.observedAtEpoch;
const conditionsOk =
  Boolean(conditionsMet) &&
  conditionsMet.receipt1VerifiedEpoch === receipt1VerifiedEpoch &&
  conditionsMet.secondWaitStartEpoch === secondWaitStartEpoch &&
  conditionsMet.timerStartEpoch === timerStartEpoch &&
  conditionsMet.minDelayMs === minDelayMs &&
  conditionsMet.releaseEpoch === expectedReleaseEpoch &&
  minDelayMs >= 30_000;
const thirtySecondGate =
  Boolean(boardV2) &&
  Boolean(letter2Saved) &&
  timerStartEpoch !== null &&
  expectedReleaseEpoch !== null &&
  boardV2.markerGeneratedAtEpoch >= expectedReleaseEpoch &&
  boardV2.writtenAtEpoch >= expectedReleaseEpoch &&
  letter2Saved.savedAtEpoch >= boardV2.writtenAtEpoch &&
  proxyReturn2?.returnedAtEpoch >= letter2Saved.savedAtEpoch &&
  proxyReturn2?.waitedMs >= minDelayMs &&
  Boolean(secondWaitElapsed) &&
  secondWaitElapsed.elapsedSinceTimerStartMs >= minDelayMs;
const secondReceiveWaitingEvidence =
  Boolean(waitStarted2) &&
  waitStarted2.receiveIndex === 2 &&
  waitStarted2.waitStartEpoch === secondWaitStartEpoch &&
  Boolean(receive2WaitObserved) &&
  receive2WaitObserved.waitStartEpoch === secondWaitStartEpoch &&
  receive2WaitObserved.proxyCallId === waitStarted2.callId &&
  waitStarted2.callId === proxyReturn2?.callId;
const bothReceiptsVerifiedByMessenger =
  Boolean(receipt1Verified) &&
  Boolean(receipt2Verified) &&
  Boolean(messengerResult) &&
  messengerResult.valid === true &&
  messengerResult.reason === 'both_receipts_verified' &&
  Object.values(messengerResult.receiptChecks?.first ?? {}).every(Boolean) &&
  Object.values(messengerResult.receiptChecks?.second ?? {}).every(Boolean) &&
  messengerResult.receiptsDistinct === true &&
  messengerResult.markersDistinct === true &&
  crossRoundCheck.valid === false;
const markerLeakChecks = {
  markerAInPrompt: markerA !== null && promptText.includes(markerA),
  markerBInPrompt: markerB !== null && promptText.includes(markerB),
  markerAInLetter1: markerA !== null && letter1Text.includes(markerA),
  markerAInLetter2: markerA !== null && letter2Text.includes(markerA),
  markerBInLetter1: markerB !== null && letter1Text.includes(markerB),
  markerBInLetter2: markerB !== null && letter2Text.includes(markerB),
  markerAInTaskV2: markerA !== null && taskV2.includes(markerA),
  markerBInTaskV1: markerB !== null && taskV1.includes(markerB),
  markerAInReceiveResults:
    markerA !== null &&
    JSON.stringify(parsedReceiveResults).includes(markerA),
  markerBInReceiveResults:
    markerB !== null &&
    JSON.stringify(parsedReceiveResults).includes(markerB),
  markerAInProxyEvents:
    markerA !== null && JSON.stringify(proxyEvents).includes(markerA),
  markerBInProxyEvents:
    markerB !== null && JSON.stringify(proxyEvents).includes(markerB),
  markerAInMessengerEvents:
    markerA !== null && JSON.stringify(messengerEvents).includes(markerA),
  markerBInMessengerEvents:
    markerB !== null && JSON.stringify(messengerEvents).includes(markerB),
};
const noMarkerLeak =
  markerA !== null &&
  markerB !== null &&
  markerA !== markerB &&
  Object.values(markerLeakChecks).every((value) => !value) &&
  taskV1.includes(`标记：${markerA}`) &&
  taskV2.includes(`标记：${markerB}`);
const sameSession =
  rawSessionIds.size === 1 &&
  Boolean(sessionEvent) &&
  Boolean(finalEvent) &&
  sessionEvent.sessionRef === finalEvent.sessionRef &&
  trialResult.sessionCount === 1;
const oneClientOnePrompt =
  launchEvents.filter((event) => event.event === 'client_spawned').length ===
    1 &&
  trialResult.initialPromptCount === 1 &&
  runConfig.client?.initialPromptCount === 1;
const clientCompleted =
  trialResult.clientExit?.code === 0 &&
  finalEvent?.reason?.kind === 'completed';
const deadlinesConfiguredAndNotHit =
  Number(runConfig.minDelayMs) >= 30_000 &&
  Number(runConfig.conditionTimeoutMs) > 0 &&
  Number(runConfig.receiptTimeoutMs) > 0 &&
  Number(runConfig.clientTimeoutMs) > 0 &&
  trialResult.clientTimeoutHit === false &&
  timeoutEvents.length === 0 &&
  clientTimeoutEvent === undefined;
const noInnerApprovalPolicy =
  runConfig.client?.approvalPolicy === 'never' &&
  runConfig.client?.permissionMode === 'workspace-write' &&
  /reconnect:\s*\n\s*enabled:\s*false/.test(overlayText);
const credentialsCopyRemoved = Boolean(credentialsRemoved);
const exactBoardFiles = blackboardFiles.length === 2 &&
  blackboardFiles.includes('task.v1.md') &&
  blackboardFiles.includes('task.v2.md');
const exactOutboxFiles = outboxFiles.length === 2 &&
  outboxFiles.includes('receipt-001.json') &&
  outboxFiles.includes('receipt-002.json');

const primaryChecks = {
  realMode: runConfig.mode === 'real' && trialResult.mode === 'real',
  firstLetterPreSavedBeforeClient,
  firstReceiveFromPreSaved,
  oldLetterNotReconsumed,
  exactlyTwoLettersSaved,
  envelopesOnlyAllowedFields,
  eachLetterReturnedOnce,
  receipt1WrittenBeforeSecondReceive,
  firstReadCorrect,
  secondReadCorrect,
  readWriteOrder,
  receipt1Matches,
  receipt2Matches,
  secondReceiveWaitingEvidence,
  conditionsOk,
  thirtySecondGate,
  bothReceiptsVerifiedByMessenger,
  noMarkerLeak,
  sameSession,
  oneClientOnePrompt,
  clientCompleted,
  deadlinesConfiguredAndNotHit,
  exactBoardFiles,
  exactOutboxFiles,
  noInnerApprovalPolicy,
  credentialsCopyRemoved,
};
const outcome = Object.values(primaryChecks).every(Boolean)
  ? 'pass'
  : 'not-pass';

const verification = {
  generatedAt: new Date().toISOString(),
  mode: 'real',
  outcome,
  taskId,
  sessionAlias,
  sessionRef,
  letters: {
    expected: [expectedLetter1, expectedLetter2],
    saved: letterSavedEvents.map((event) => ({
      sequence: event.sequence,
      letterId: event.letterId,
      round: event.round,
      material: event.material,
      envelope: event.envelope,
      savedAtEpoch: event.savedAtEpoch,
      envelopeSha256: event.envelopeSha256,
      phase: event.phase,
    })),
    returnedByProxy: proxyToolReturns.map((event) => ({
      receiveIndex: event.receiveIndex,
      returned: event.returned,
      returnedAtEpoch: event.returnedAtEpoch,
      waitedMs: event.waitedMs,
    })),
    consumedLetterIds: proxyState?.consumedLetterIds ?? null,
  },
  alignment: {
    sessionAlias,
    sessionRef,
    rounds: [
      {
        round: 1,
        letterId: expectedLetter1.letterId,
        material: expectedLetter1.material,
        letterSavedEpoch: letter1Saved?.savedAtEpoch ?? null,
        dshReceiveCallId: receiveCalls[0]?.callId ?? null,
        proxyCallId: proxyReturn1?.callId ?? null,
        proxyReturnedEpoch: proxyReturn1?.returnedAtEpoch ?? null,
        dshReceiveResultEpoch: receiveResults[0]?.observedAtEpoch ?? null,
        readCallId: read1.call?.callId ?? null,
        writeCallId: write1.call?.callId ?? null,
        receiptVerifiedEpoch: receipt1VerifiedEpoch,
      },
      {
        round: 2,
        letterId: expectedLetter2.letterId,
        material: expectedLetter2.material,
        letterSavedEpoch: letter2Saved?.savedAtEpoch ?? null,
        boardWrittenEpoch: boardV2?.writtenAtEpoch ?? null,
        secondWaitStartEpoch,
        dshReceiveCallId: receiveCalls[1]?.callId ?? null,
        proxyCallId: proxyReturn2?.callId ?? null,
        proxyReturnedEpoch: proxyReturn2?.returnedAtEpoch ?? null,
        dshReceiveResultEpoch: receiveResults[1]?.observedAtEpoch ?? null,
        readCallId: read2.call?.callId ?? null,
        writeCallId: write2.call?.callId ?? null,
        receiptVerifiedEpoch: receipt2VerifiedEpoch,
      },
    ],
  },
  timings: {
    letter1SavedEpoch: letter1Saved?.savedAtEpoch ?? null,
    clientSpawnedEpoch: clientSpawned?.epochMs ?? null,
    firstReceiveCallEpoch: receiveCalls[0]?.observedAtEpoch ?? null,
    firstReceiveResultEpoch: receiveResults[0]?.observedAtEpoch ?? null,
    receipt1VerifiedEpoch,
    secondReceiveWaitStartEpoch: secondWaitStartEpoch,
    timerStartEpoch,
    minDelayMs,
    expectedReleaseEpoch,
    boardV2MarkerGeneratedEpoch: boardV2?.markerGeneratedAtEpoch ?? null,
    boardV2WrittenEpoch: boardV2?.writtenAtEpoch ?? null,
    letter2SavedEpoch: letter2Saved?.savedAtEpoch ?? null,
    secondReceiveReturnedEpoch: proxyReturn2?.returnedAtEpoch ?? null,
    secondReceiveResultEpoch: receiveResults[1]?.observedAtEpoch ?? null,
    receipt2VerifiedEpoch,
    secondWaitElapsedEpoch: secondWaitElapsed?.epochMs ?? null,
  },
  conditions: {
    receipt1VerifiedEpoch,
    secondWaitStartEpoch,
    timerStartEpoch,
    minDelayMs,
    expectedReleaseEpoch,
    messengerConditionsMet: conditionsMet ?? null,
    laterCondition:
      receipt1VerifiedEpoch !== null && secondWaitStartEpoch !== null
        ? receipt1VerifiedEpoch > secondWaitStartEpoch
          ? 'receipt1_verified'
          : secondWaitStartEpoch > receipt1VerifiedEpoch
            ? 'receive2_wait_started'
            : 'both_same_epoch'
        : null,
  },
  marker: {
    aSha256: markerASha256,
    bSha256: markerBSha256,
    distinct: markerA !== null && markerB !== null && markerA !== markerB,
    leakChecksBeforeAndDuringReturn: markerLeakChecks,
  },
  envelope: {
    first: envelope1,
    second: envelope2,
    onlyAllowedFields: envelopesOnlyAllowedFields,
  },
  receipts: {
    first: receipt1Check,
    second: receipt2Check,
    firstReceiptTriedAsSecond: crossRoundCheck,
    receiptsDistinct: messengerResult?.receiptsDistinct ?? null,
    markersDistinct: messengerResult?.markersDistinct ?? null,
    files: {
      firstSha256: sha256(receipt1Text),
      secondSha256: sha256(receipt2Text),
    },
  },
  dsh: {
    sessionEventPresent: Boolean(sessionEvent),
    finalEventPresent: Boolean(finalEvent),
    finalReason: finalEvent?.reason ?? null,
    mcpReceiveCallIds: receiveCalls.map((call) => call.callId),
    readCallIds: [read1.call?.callId ?? null, read2.call?.callId ?? null],
    writeCallIds: [write1.call?.callId ?? null, write2.call?.callId ?? null],
    toolTrace,
  },
  anomalies: {
    nonCompletedToolResults,
    note:
      nonCompletedToolResults.length === 0
        ? 'No tool call returned a non-completed status.'
        : 'The tool call(s) above failed inside the employee session; the session could continue with another tool call.',
  },
  primaryChecks,
  timeoutCheck: {
    triggered: timeoutEvents,
    clientTimeoutHit: trialResult.clientTimeoutHit ?? null,
  },
  humanInterventions: {
    innerSessionDuringRun: 0,
    basis:
      'One initial prompt, one client process, approvalPolicy=never; no extra prompt, session switch, model poll, or automatic reconnect in the run logs.',
    outerAuthorizationSeparate: true,
  },
  limitations: [
    'Client was DeepSeek Harness 0.4.0-alpha.2 in headless one-shot profile with an isolated DSH_HOME, not the Desktop GUI window.',
    'The second wait is held by a pending MCP tool call and is only 30 seconds; this is not a durability or crash-recovery test.',
    'The account route used an isolated copy of the local credential store; the copy was removed after the run and no credential is in evidence.',
  ],
};

const timeline = [];
for (const event of launchEvents) {
  timeline.push({
    ...compactTimelineEvent('launcher', event),
    epochMs: event.epochMs,
    event: event.event,
  });
}
for (const event of proxyEvents) {
  timeline.push({
    ...compactTimelineEvent('proxy', event),
    epochMs: event.epochMs,
    event: event.event,
  });
}
for (const event of messengerEvents) {
  timeline.push({
    ...compactTimelineEvent('messenger', event),
    epochMs: event.epochMs,
    event: event.event,
  });
}
for (const event of dshEvents) {
  timeline.push({
    epochMs: event.observedAtEpoch,
    source: 'dsh',
    event: event.type,
    callId: event.callId,
    tool: event.tool,
    status: event.status,
    phase: event.phase,
    reason:
      event.type === 'final' || event.type === 'status'
        ? event.reason
        : undefined,
  });
}
const letter1SavedEpoch = letter1Saved?.savedAtEpoch ?? null;
for (const event of timeline) {
  if (letter1SavedEpoch !== null) {
    event.elapsedMsFromLetter1Saved = event.epochMs - letter1SavedEpoch;
  }
  if (secondWaitStartEpoch !== null) {
    event.elapsedMsFromSecondWaitStart =
      event.epochMs - secondWaitStartEpoch;
  }
  if (timerStartEpoch !== null) {
    event.elapsedMsFromTimerStart = event.epochMs - timerStartEpoch;
  }
}
timeline.sort((left, right) => left.epochMs - right.epochMs);

let electronNodeVersion = null;
try {
  electronNodeVersion = execFileSync(
    process.env.DSH_NODE_EXECUTABLE,
    ['-p', 'process.versions.node'],
    {
      env: { ...process.env, ELECTRON_RUN_AS_NODE: '1' },
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    }
  ).trim();
} catch {
  electronNodeVersion = null;
}
let macProductVersion = null;
try {
  macProductVersion = execFileSync('sw_vers', ['-productVersion'], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim();
} catch {
  macProductVersion = null;
}
let mcpSdkVersion = null;
try {
  const sdkManifest = JSON.parse(
    await fs.readFile(
      path.join(
        here,
        '..',
        'node_modules',
        '@modelcontextprotocol',
        'server',
        'package.json'
      ),
      'utf8'
    )
  );
  mcpSdkVersion = sdkManifest.version;
} catch {
  mcpSdkVersion = null;
}

const environment = cleanDeep({
  generatedAt: new Date().toISOString(),
  os: {
    platform: os.platform(),
    release: os.release(),
    arch: os.arch(),
    macProductVersion,
  },
  node: process.version,
  dshElectronNode: electronNodeVersion,
  timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
  client: {
    name: 'DeepSeek Harness headless',
    dshVersion: runConfig.client?.dshVersion ?? trialResult.dshVersion,
    profile: 'headless',
    isolatedDshHome: true,
    modelProvider: runConfig.client?.provider,
    model: runConfig.client?.model,
    permissionMode: runConfig.client?.permissionMode,
    approvalPolicy: runConfig.client?.approvalPolicy,
    reconnectEnabled: runConfig.client?.reconnectEnabled,
  },
  mcp: {
    serverName: 'relay',
    publicToolName: 'mcp__relay__receive',
    serverSdk: '@modelcontextprotocol/server',
    serverSdkVersion: mcpSdkVersion,
  },
  run: {
    taskId,
    rounds: [1, 2],
    minDelaySeconds: runConfig.minDelaySeconds,
    conditionTimeoutSeconds: runConfig.conditionTimeoutSeconds,
    receiptTimeoutSeconds: runConfig.receiptTimeoutSeconds,
    clientTimeoutSeconds: runConfig.clientTimeoutSeconds,
    startedAt: runConfig.startedAt,
    finishedAt: trialResult.finishedAt,
  },
});

await fs.mkdir(artifactsDir, { recursive: true });
await writeJson(path.join(outDir, 'verification.json'), verification);
await writeJson(path.join(outDir, 'environment.json'), environment);
await writeJsonl(path.join(outDir, 'timeline.jsonl'), timeline);
await writeJsonl(path.join(outDir, 'dsh-events.jsonl'), dshEvents);
await writeText(
  path.join(outDir, 'proxy-events.jsonl'),
  cleanText(proxyEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
);
await writeText(
  path.join(outDir, 'messenger-events.jsonl'),
  cleanText(
    messengerEvents.map((event) => JSON.stringify(event)).join('\n') + '\n'
  )
);
await writeText(
  path.join(outDir, 'launch-events.jsonl'),
  cleanText(launchEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
);
await writeText(
  path.join(outDir, 'dsh-stderr.txt'),
  cleanText(dshStderr).slice(0, 64 * 1024)
);
await writeText(path.join(artifactsDir, 'prompt.txt'), cleanText(promptText));
await writeText(
  path.join(artifactsDir, 'dsh-mcp-overlay.yml'),
  cleanText(overlayText)
);
await writeText(path.join(artifactsDir, 'task.v1.md'), cleanText(taskV1));
await writeText(path.join(artifactsDir, 'task.v2.md'), cleanText(taskV2));
await writeText(
  path.join(artifactsDir, 'letter-001.json'),
  cleanText(letter1Text)
);
await writeText(
  path.join(artifactsDir, 'letter-002.json'),
  cleanText(letter2Text)
);
await writeText(
  path.join(artifactsDir, 'receipt-001.json'),
  cleanText(receipt1Text)
);
await writeText(
  path.join(artifactsDir, 'receipt-002.json'),
  cleanText(receipt2Text)
);
await writeJson(
  path.join(artifactsDir, 'run-config.json'),
  cleanDeep(runConfig)
);
await writeJson(
  path.join(artifactsDir, 'trial-result.json'),
  cleanDeep(trialResult)
);
if (messengerResult) {
  await writeJson(
    path.join(artifactsDir, 'messenger-result.json'),
    cleanDeep(messengerResult)
  );
}
if (proxyState) {
  await writeJson(
    path.join(artifactsDir, 'proxy-state.json'),
    cleanDeep(proxyState)
  );
}
if (proxyWaiting) {
  await writeJson(
    path.join(artifactsDir, 'proxy-waiting.json'),
    cleanDeep(proxyWaiting)
  );
}

const summary = [
  '# RL-002 evidence slice',
  '',
  `- Mode: **real**`,
  `- Outcome from this run: **${outcome}**`,
  `- Task / rounds: ${taskId} / 1 → 2`,
  `- Session alias: ${sessionAlias}`,
  `- Redacted session reference: ${sessionRef ?? 'unknown'}`,
  `- First letter saved before client: ${letter1Saved?.savedAtEpoch ?? 'unknown'} (${firstLetterPreSavedBeforeClient ? 'yes' : 'no'})`,
  `- Receipt 1 verified epoch: ${receipt1VerifiedEpoch ?? 'unknown'}`,
  `- Second receive waiting start epoch: ${secondWaitStartEpoch ?? 'unknown'}`,
  `- Timer start epoch (later condition): ${timerStartEpoch ?? 'unknown'}`,
  `- Required extra wait: ${minDelayMs} ms`,
  `- Board v2 written epoch: ${boardV2?.writtenAtEpoch ?? 'unknown'}`,
  `- Marker A SHA-256: ${markerASha256 ?? 'unknown'}`,
  `- Marker B SHA-256: ${markerBSha256 ?? 'unknown'}`,
  '',
  '## Files',
  '',
  '- `timeline.jsonl` — merged launcher, Proxy, messenger, and DSH tool-event timeline.',
  '- `dsh-events.jsonl` — DSH lifecycle and tool events with the raw session ID replaced.',
  '- `verification.json` — independent machine checks and the run verdict.',
  '- `proxy-events.jsonl`, `messenger-events.jsonl`, `launch-events.jsonl` — source event logs.',
  '- `artifacts/` — prompt, isolated overlay, both task versions, both letters, both receipts, Proxy state, and run metadata.',
  '',
  'No raw session ID, raw session transcript, credential file, or credential value is included.',
  '',
].join('\n');
await writeText(path.join(outDir, 'README.md'), summary);

console.log(
  JSON.stringify(
    {
      outDir,
      outcome,
      sessionRef,
      firstLetterPreSavedBeforeClient,
      receipt1VerifiedEpoch,
      secondWaitStartEpoch,
      timerStartEpoch,
      minDelayMs,
      boardV2WrittenEpoch: boardV2?.writtenAtEpoch ?? null,
      markerASha256,
      markerBSha256,
      primaryChecks,
    },
    null,
    2
  )
);
