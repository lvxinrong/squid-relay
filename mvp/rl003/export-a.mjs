#!/usr/bin/env node
// Sanitize and independently check RL-003 Experiment A. It recomputes task
// answers from task-spec blocks and previous reports, checks every required
// tool sequence, and never copies raw session files, raw session IDs, or
// credentials.

import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  computeTaskAnswer,
  envelopeHasOnlyAllowedFields,
  parseTaskSpec,
  validateCloseAck,
  validateFinishLetter,
  validateWorkReceipt,
  validateWorkReport,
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
    'kind',
    'materialVersion',
    'waitedMs',
    'elapsedMs',
    'elapsedSinceTimerStartMs',
    'requiredDelayMs',
    'valid',
    'reason',
    'envelope',
    'decision',
    'sessionRef',
    'timerStartEpoch',
  ];
  for (const field of fields) {
    if (record[field] !== undefined) base[field] = record[field];
  }
  return base;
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
const trialResult = await readJsonIf(path.join(runtimeDir, 'trial-result.json'), {});
const launchEvents = await readJsonlIf(path.join(runtimeDir, 'launch-events.jsonl'));
const proxyEvents = await readJsonlIf(path.join(runtimeDir, 'proxy-events.jsonl'));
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
const proxyState = await readJsonIf(path.join(runtimeDir, 'proxy-state.json'), null);
const proxyWaiting = await readJsonIf(
  path.join(runtimeDir, 'proxy-waiting.json'),
  null
);
const promptText = await readIf(path.join(runDir, 'prompt.txt'), '');
const overlayText = await readIf(path.join(runDir, 'dsh-mcp-overlay.yml'), '');
const dshStderr = await readIf(path.join(runtimeDir, 'dsh-stderr.log'), '');
const taskTexts = {};
for (const round of [1, 2, 3]) {
  taskTexts[round] = await readIf(
    path.join(runDir, 'blackboard', `task.v${round}.md`),
    ''
  );
}
const finishMaterialText = await readIf(
  path.join(runDir, 'blackboard', 'decision-finish.md'),
  ''
);
const letterTexts = {};
for (const index of [1, 2, 3, 4]) {
  letterTexts[index] = await readIf(
    path.join(runDir, 'mailbox', 'inbox', `letter-00${index}.json`),
    ''
  );
}
const reportTexts = {};
for (const round of [1, 2, 3]) {
  reportTexts[round] = await readIf(
    path.join(runDir, 'reports', `report-00${round}.json`),
    ''
  );
}
const receiptTexts = {};
for (const round of [1, 2, 3]) {
  receiptTexts[round] = await readIf(
    path.join(runDir, 'mailbox', 'outbox', `receipt-00${round}.json`),
    ''
  );
}
const closeAckText = await readIf(
  path.join(runDir, 'mailbox', 'outbox', 'close-ack.json'),
  ''
);

const reportFiles = (
  await fs.readdir(path.join(runDir, 'reports'))
).filter((name) => name.endsWith('.json')).sort();
const outboxFiles = (
  await fs.readdir(path.join(runDir, 'mailbox', 'outbox'))
).filter((name) => name.endsWith('.json')).sort();
const inboxFiles = (
  await fs.readdir(path.join(runDir, 'mailbox', 'inbox'))
).filter((name) => name.endsWith('.json')).sort();

function parseMaybe(text) {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

const taskId = runConfig.taskId ?? 'RL-003-R1';
const sessionAlias = runConfig.sessionAlias ?? 'employee-rl003';
const markers = {};
for (const round of [1, 2, 3]) {
  markers[round] = taskTexts[round].match(/^标记：(.+)$/m)?.[1]?.trim() ?? null;
}
const markerHashes = Object.fromEntries(
  Object.entries(markers).map(([round, marker]) => [
    round,
    marker ? sha256(marker) : null,
  ])
);
const specs = {};
for (const round of [1, 2, 3]) {
  try {
    specs[round] = parseTaskSpec(taskTexts[round]);
  } catch {
    specs[round] = null;
  }
}
const reports = {};
const receipts = {};
for (const round of [1, 2, 3]) {
  reports[round] = parseMaybe(reportTexts[round]);
  receipts[round] = parseMaybe(receiptTexts[round]);
}
const letters = {};
for (const index of [1, 2, 3, 4]) {
  letters[index] = parseMaybe(letterTexts[index]);
}
const closeAck = parseMaybe(closeAckText);

const expectedLetters = {
  1: {
    kind: 'work',
    taskId,
    round: 1,
    letterId: `${taskId}-L001`,
    material: 'blackboard/task.v1.md',
    recipient: sessionAlias,
  },
  2: {
    kind: 'work',
    taskId,
    round: 2,
    letterId: `${taskId}-L002`,
    material: 'blackboard/task.v2.md',
    recipient: sessionAlias,
  },
  3: {
    kind: 'work',
    taskId,
    round: 3,
    letterId: `${taskId}-L003`,
    material: 'blackboard/task.v3.md',
    recipient: sessionAlias,
  },
  4: {
    kind: 'finish',
    taskId,
    round: 3,
    letterId: `${taskId}-L004`,
    material: 'blackboard/decision-finish.md',
    recipient: sessionAlias,
    decision: '通过并收工',
  },
};
const expectedFinish = {
  taskId,
  round: 3,
  letterId: `${taskId}-L004`,
  material: 'blackboard/decision-finish.md',
  recipient: sessionAlias,
  decision: '通过并收工',
  sessionAlias,
};

let expectedAnswers = {};
for (const round of [1, 2, 3]) {
  try {
    const previous = round === 1 ? null : reports[round - 1]?.answer;
    expectedAnswers[round] = specs[round]
      ? computeTaskAnswer(specs[round], previous)
      : null;
  } catch {
    expectedAnswers[round] = null;
  }
}
const expectedReports = {};
const expectedReceipts = {};
for (const round of [1, 2, 3]) {
  const basedOnReport =
    round === 1 ? null : `reports/report-00${round - 1}.json`;
  expectedReports[round] = {
    taskId,
    round,
    letterId: expectedLetters[round].letterId,
    material: expectedLetters[round].material,
    materialVersion: round,
    marker: markers[round],
    answer: expectedAnswers[round],
    basedOnReport,
    previousAnswer: round === 1 ? null : reports[round - 1]?.answer ?? null,
  };
  expectedReceipts[round] = {
    taskId,
    round,
    letterId: expectedLetters[round].letterId,
    material: expectedLetters[round].material,
    materialVersion: round,
    marker: markers[round],
    reportPath: `reports/report-00${round}.json`,
    answer: expectedAnswers[round],
    sessionAlias,
  };
}
const reportChecks = {};
const receiptChecks = {};
for (const round of [1, 2, 3]) {
  reportChecks[round] = validateWorkReport(
    reports[round],
    expectedReports[round]
  );
  receiptChecks[round] = validateWorkReceipt(
    receipts[round],
    expectedReceipts[round]
  );
}
const closeAckCheck = validateCloseAck(closeAck, expectedFinish);
const finishLetterCheck = validateFinishLetter(letters[4], expectedFinish);
const crossReceiptChecks = {
  receipt1AsRound2: validateWorkReceipt(receipts[1], expectedReceipts[2]),
  receipt1AsRound3: validateWorkReceipt(receipts[1], expectedReceipts[3]),
  receipt2AsRound3: validateWorkReceipt(receipts[2], expectedReceipts[3]),
};
const markersDistinct =
  markers[1] && markers[2] && markers[3] &&
  new Set([markers[1], markers[2], markers[3]]).size === 3;
const revisionSpecsReferencePrevious =
  specs[1]?.mode === 'concat' &&
  specs[2]?.mode === 'wrap_previous' &&
  specs[2]?.previousReport === 'reports/report-001.json' &&
  specs[3]?.mode === 'wrap_previous' &&
  specs[3]?.previousReport === 'reports/report-002.json';
const answersChanged = [2, 3].every(
  (round) =>
    typeof reports[round]?.answer === 'string' &&
    typeof reports[round - 1]?.answer === 'string' &&
    reports[round].answer !== reports[round - 1].answer
);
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
        typeof event.text === 'string'
          ? cleanText(event.text).slice(0, 100)
          : undefined,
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
const toolCalls = dshEvents.filter((event) => event.type === 'tool_call');
const toolResults = dshEvents.filter((event) => event.type === 'tool_result');
const toolTrace = toolCalls.map((call) => {
  const result = toolResults.find((item) => item.callId === call.callId);
  return {
    tool: call.tool,
    callId: call.callId,
    status: result?.status ?? 'missing',
    observedAtEpoch: call.observedAtEpoch,
  };
});
const nonCompletedToolResults = toolResults
  .filter((event) => event.status !== 'completed')
  .map((event) => ({
    tool: event.tool,
    callId: event.callId,
    status: event.status,
    resultPreview:
      typeof event.result === 'string'
        ? event.result.slice(0, 300)
        : event.result,
  }));
const sessionEvent = dshEvents.find((event) => event.type === 'session');
const finalEvent = dshEvents.find((event) => event.type === 'final');

const receiveCalls = toolCalls
  .filter((event) => event.tool === 'mcp__relay__receive')
  .sort((left, right) => left.observedAtEpoch - right.observedAtEpoch);
const receiveResults = receiveCalls.map((call) =>
  toolResults.find((event) => event.callId === call.callId)
);
const parsedReceiveResults = receiveResults.map((result) =>
  parseMaybe(result?.result)
);
const markerLeakChecks = {
  markersInPrompt: [1, 2, 3].some(
    (round) => markers[round] && promptText.includes(markers[round])
  ),
  markersInLetters: [1, 2, 3].some((round) =>
    [1, 2, 3, 4].some(
      (index) =>
        markers[round] &&
        typeof letters[index] === 'object' &&
        JSON.stringify(letters[index]).includes(markers[round])
    )
  ),
  markersInTaskOtherVersions: [1, 2, 3].some((round) =>
    [1, 2, 3].some(
      (other) =>
        other !== round &&
        markers[round] &&
        taskTexts[other].includes(markers[round])
    )
  ),
  markersInFinishDecision: [1, 2, 3].some(
    (round) => markers[round] && finishMaterialText.includes(markers[round])
  ),
  markersInReceiveResults: [1, 2, 3].some(
    (round) =>
      markers[round] &&
      JSON.stringify(
        receiveResults.map((result) => result?.result ?? '')
      ).includes(markers[round])
  ),
  markersInProxyEvents: [1, 2, 3].some(
    (round) =>
      markers[round] && JSON.stringify(proxyEvents).includes(markers[round])
  ),
  markersInMessengerEvents: [1, 2, 3].some(
    (round) =>
      markers[round] && JSON.stringify(messengerEvents).includes(markers[round])
  ),
  answersInPrompt: [1, 2, 3].some(
    (round) =>
      typeof expectedAnswers[round] === 'string' &&
      promptText.includes(expectedAnswers[round])
  ),
  answersInReceiveResults: [1, 2, 3].some(
    (round) =>
      typeof expectedAnswers[round] === 'string' &&
      JSON.stringify(
        receiveResults.map((result) => result?.result ?? '')
      ).includes(expectedAnswers[round])
  ),
};
const receiveEnvelopeChecks = [0, 1, 2, 3].map((index) => {
  const result = parsedReceiveResults[index];
  const expected = expectedLetters[index + 1];
  return {
    index: index + 1,
    valid:
      result !== null &&
      result !== undefined &&
      sameJson(result, expected) &&
      envelopeHasOnlyAllowedFields(result),
    result,
    expected,
    callId: receiveCalls[index]?.callId ?? null,
    resultStatus: receiveResults[index]?.status ?? null,
  };
});

function findRead(pathSuffix) {
  const call = toolCalls.find(
    (event) =>
      event.tool === 'read' &&
      typeof event.input?.file_path === 'string' &&
      event.input.file_path.endsWith(pathSuffix)
  );
  return {
    call,
    result: call
      ? toolResults.find((event) => event.callId === call.callId)
      : null,
  };
}
function findWrite(pathSuffix) {
  const call = toolCalls.find(
    (event) =>
      event.tool === 'write' &&
      typeof event.input?.file_path === 'string' &&
      event.input.file_path.endsWith(pathSuffix)
  );
  return {
    call,
    result: call
      ? toolResults.find((event) => event.callId === call.callId)
      : null,
  };
}
const roundTools = {};
for (const round of [1, 2, 3]) {
  const readTask = findRead(`blackboard/task.v${round}.md`);
  const writeReport = findWrite(`reports/report-00${round}.json`);
  const writeReceipt = findWrite(`mailbox/outbox/receipt-00${round}.json`);
  roundTools[round] = {
    receive: {
      callId: receiveCalls[round - 1]?.callId ?? null,
      resultStatus: receiveResults[round - 1]?.status ?? null,
      observedAtEpoch: receiveCalls[round - 1]?.observedAtEpoch ?? null,
      resultAtEpoch: receiveResults[round - 1]?.observedAtEpoch ?? null,
    },
    readTask,
    writeReport,
    writeReceipt,
  };
}
const finishRead = findRead('blackboard/decision-finish.md');
const finishWriteAck = findWrite('mailbox/outbox/close-ack.json');

const requiredStatuses = [
  ...receiveResults.map((result) => result?.status),
  ...[1, 2, 3].flatMap((round) => [
    roundTools[round].readTask.result?.status,
    roundTools[round].writeReport.result?.status,
    roundTools[round].writeReceipt.result?.status,
  ]),
  finishRead.result?.status,
  finishWriteAck.result?.status,
];
const requiredToolCallsCompleted =
  requiredStatuses.length === 15 &&
  requiredStatuses.every((status) => status === 'completed');

const writtenReports = {};
const writtenReceipts = {};
for (const round of [1, 2, 3]) {
  writtenReports[round] = parseMaybe(
    roundTools[round].writeReport.call?.input?.content ?? ''
  );
  writtenReceipts[round] = parseMaybe(
    roundTools[round].writeReceipt.call?.input?.content ?? ''
  );
}
const writtenCloseAck = parseMaybe(
  finishWriteAck.call?.input?.content ?? ''
);
const writeContentsMatchFiles = [1, 2, 3].every(
  (round) =>
    sameJson(writtenReports[round], reports[round]) &&
    sameJson(writtenReceipts[round], receipts[round])
) && sameJson(writtenCloseAck, closeAck);
const readResultsShowTask =
  [1, 2, 3].every(
    (round) =>
      typeof roundTools[round].readTask.result?.result === 'string' &&
      markers[round] &&
      roundTools[round].readTask.result.result.includes(markers[round])
  ) &&
  typeof finishRead.result?.result === 'string' &&
  finishRead.result.result.includes('通过并收工');

const dshOrderOk =
  [1, 2, 3].every((round) => {
    const tools = roundTools[round];
    const nextReceive =
      round < 3
        ? receiveCalls[round]
        : finishRead.call
          ? receiveCalls[3]
          : null;
    return (
      tools.receive.observedAtEpoch !== null &&
      tools.receive.resultAtEpoch !== null &&
      tools.readTask.call &&
      tools.readTask.result &&
      tools.writeReport.call &&
      tools.writeReport.result &&
      tools.writeReceipt.call &&
      tools.writeReceipt.result &&
      tools.receive.resultAtEpoch <= tools.readTask.call.observedAtEpoch &&
      tools.readTask.call.observedAtEpoch <=
        tools.readTask.result.observedAtEpoch &&
      tools.readTask.result.observedAtEpoch <=
        tools.writeReport.call.observedAtEpoch &&
      tools.readTask.result.observedAtEpoch <=
        tools.writeReceipt.call.observedAtEpoch &&
      tools.writeReport.result.observedAtEpoch <=
        nextReceive.observedAtEpoch &&
      tools.writeReceipt.result.observedAtEpoch <=
        nextReceive.observedAtEpoch
    );
  }) &&
  receiveCalls.length === 4 &&
  finishRead.call &&
  finishRead.result &&
  finishWriteAck.call &&
  finishWriteAck.result &&
  receiveResults[3].observedAtEpoch <= finishRead.call.observedAtEpoch &&
  finishRead.call.observedAtEpoch <= finishRead.result.observedAtEpoch &&
  finishRead.result.observedAtEpoch <= finishWriteAck.call.observedAtEpoch &&
  finishWriteAck.call.observedAtEpoch <= finishWriteAck.result.observedAtEpoch &&
  finishWriteAck.result.observedAtEpoch <= finalEvent?.observedAtEpoch;

const noFourthWork =
  reportFiles.length === 3 &&
  reportFiles[0] === 'report-001.json' &&
  reportFiles[1] === 'report-002.json' &&
  reportFiles[2] === 'report-003.json' &&
  !reportFiles.some((name) => /report-004|report-00[4-9]/.test(name));
const outboxExpected = [
  'close-ack.json',
  'receipt-001.json',
  'receipt-002.json',
  'receipt-003.json',
];
const noExtraOutbox =
  outboxFiles.length === 4 &&
  outboxFiles.every((name, index) => name === outboxExpected[index]);
const inboxExpected = [
  'letter-001.json',
  'letter-002.json',
  'letter-003.json',
  'letter-004.json',
];
const exactlyFourLetters =
  inboxFiles.length === 4 &&
  inboxFiles.every((name, index) => name === inboxExpected[index]);

const letterSavedEvents = messengerEvents
  .filter((event) => event.event === 'letter_saved')
  .sort((left, right) => left.sequence - right.sequence);
const materialCreatedEvents = messengerEvents
  .filter((event) => event.event === 'material_created')
  .sort((left, right) => left.round - right.round);
const finishMaterialCreated = messengerEvents.find(
  (event) => event.event === 'finish_material_created'
);
const workRoundVerifiedEvents = messengerEvents
  .filter((event) => event.event === 'work_round_verified')
  .sort((left, right) => left.round - right.round);
const receiptVerifiedEvents = messengerEvents
  .filter((event) => event.event === 'receipt_verified')
  .sort((left, right) => left.round - right.round);
const reportVerifiedEvents = messengerEvents
  .filter((event) => event.event === 'report_verified')
  .sort((left, right) => left.round - right.round);
const transitionEvents = messengerEvents
  .filter((event) => event.event === 'transition_timer_started')
  .sort((left, right) => left.round - right.round);
const transitionElapsedEvents = messengerEvents
  .filter((event) => event.event === 'transition_wait_elapsed')
  .sort((left, right) => left.round - right.round);
const closeAckVerified = messengerEvents.find(
  (event) => event.event === 'close_ack_verified'
);
const finishMaterialCreatedEvent = finishMaterialCreated;
const finishLetterSaved = letterSavedEvents.find((event) => event.sequence === 4);
const nextMaterialEpochFor = {
  1: materialCreatedEvents.find((event) => event.round === 2)?.writtenAtEpoch ?? null,
  2: materialCreatedEvents.find((event) => event.round === 3)?.writtenAtEpoch ?? null,
  3: finishMaterialCreatedEvent?.writtenAtEpoch ?? null,
};
const transitionsOk =
  transitionEvents.length === 3 &&
  [1, 2, 3].every((round) => {
    const transition = transitionEvents.find(
      (event) => event.round === round
    );
    const receiptVerified = receiptVerifiedEvents.find(
      (event) => event.round === round
    );
    const roundResult = messengerResult?.roundResults?.find(
      (item) => item.round === round
    );
    if (!transition || !receiptVerified || !roundResult) return false;
    const expectedTimerStart = Math.max(
      transition.receiptVerifiedEpoch,
      transition.nextWaitStartEpoch
    );
    return (
      transition.receiptVerifiedEpoch ===
        receiptVerified.receiptSeenAtEpoch &&
      transition.timerStartEpoch === expectedTimerStart &&
      transition.timerStartEpoch === roundResult.timerStartEpoch &&
      transition.delayMs === roundConfigDelay(round) &&
      transition.releaseEpoch ===
        transition.timerStartEpoch + transition.delayMs &&
      nextMaterialEpochFor[round] !== null &&
      nextMaterialEpochFor[round] >= transition.releaseEpoch &&
      letterSavedEvents.find((event) => event.sequence === round + 1)
        ?.savedAtEpoch >= nextMaterialEpochFor[round]
    );
  });
function roundConfigDelay(round) {
  return Number(runConfig.roundDelaysMs?.[round - 1] ?? -1);
}
const atLeastOneThirtySecondGate =
  Array.isArray(runConfig.roundDelaysMs) &&
  runConfig.roundDelaysMs.some((value) => value >= 30_000) &&
  transitionsOk &&
  [1, 2, 3].some((round) => {
    const transition = transitionEvents.find(
      (event) => event.round === round
    );
    return (
      transition &&
      transition.delayMs >= 30_000 &&
      nextMaterialEpochFor[round] >= transition.releaseEpoch
    );
  });
const finishAfterThirdWait =
  Boolean(finishMaterialCreatedEvent) &&
  Boolean(finishLetterSaved) &&
  transitionsOk &&
  finishMaterialCreatedEvent.epochMs >=
    transitionEvents.find((event) => event.round === 3)?.releaseEpoch;
const receiptVerificationFromSave = {};
for (const round of [1, 2, 3]) {
  const letterSaved = letterSavedEvents.find(
    (event) => event.sequence === round
  );
  const receiptVerified = receiptVerifiedEvents.find(
    (event) => event.round === round
  );
  receiptVerificationFromSave[round] =
    letterSaved && receiptVerified
      ? receiptVerified.receiptSeenAtEpoch - letterSaved.savedAtEpoch
      : null;
}
const finishSaveToAckMs =
  finishLetterSaved && closeAckVerified
    ? closeAckVerified.closedAtEpoch - finishLetterSaved.savedAtEpoch
    : null;
const receiveWaits = [1, 2, 3, 4].map((index) => {
  const proxyReturn = proxyEvents.find(
    (event) => event.event === 'tool_return' && event.receiveIndex === index
  );
  const proxyCall = proxyEvents.find(
    (event) => event.event === 'receive_call' && event.receiveIndex === index
  );
  const preSaved = proxyEvents.find(
    (event) =>
      event.event === 'pre_saved_letter_found' && event.receiveIndex === index
  );
  const waitStarted = proxyEvents.find(
    (event) => event.event === 'wait_started' && event.receiveIndex === index
  );
  return {
    receiveIndex: index,
    proxyCallId: proxyCall?.callId ?? proxyReturn?.callId ?? null,
    letterId: proxyReturn?.returned?.letterId ?? null,
    waitedMs: proxyReturn?.waitedMs ?? null,
    waitStartEpoch: waitStarted?.waitStartEpoch ?? null,
    returnedAtEpoch: proxyReturn?.returnedAtEpoch ?? null,
    letterPresentAtCall: preSaved?.letterPresentAtCall ?? false,
  };
});

const proxyReceiveCalls = proxyEvents.filter(
  (event) => event.event === 'receive_call'
);
const proxyToolReturns = proxyEvents
  .filter((event) => event.event === 'tool_return')
  .sort((left, right) => left.receiveIndex - right.receiveIndex);
const proxyReturnedExpected = [1, 2, 3, 4].every((index) => {
  const returned = proxyToolReturns.find(
    (event) => event.receiveIndex === index
  )?.returned;
  return sameJson(returned, expectedLetters[index]);
});
const proxyStateOk =
  proxyState?.receiveCount === 4 &&
  proxyState?.maxDeliveredWorkRound === 3 &&
  proxyState?.finished === true &&
  Array.isArray(proxyState?.consumedLetterIds) &&
  sameJson(proxyState.consumedLetterIds, [
    expectedLetters[1].letterId,
    expectedLetters[2].letterId,
    expectedLetters[3].letterId,
    expectedLetters[4].letterId,
  ]);
const nextWaitStartsOk = [1, 2, 3].every((round) => {
  const expectedReceiveIndex = round + 1;
  const waitStarted = proxyEvents.find(
    (event) =>
      event.event === 'wait_started' &&
      event.receiveIndex === expectedReceiveIndex
  );
  const transition = transitionEvents.find(
    (event) => event.round === round
  );
  return (
    waitStarted &&
    transition &&
    waitStarted.waitStartEpoch === transition.nextWaitStartEpoch
  );
});
const taskSpecsReferencePrevious =
  revisionSpecsReferencePrevious &&
  specs[1]?.segments?.length === 3 &&
  taskTexts[2].includes('reports/report-001.json') &&
  taskTexts[3].includes('reports/report-002.json');

const promptRevealsFixedSchedule =
  /(?:三轮|3\s*轮|三封|3\s*封|总共|共\s*[0-9]+\s*(?:轮|封)|第\s*[4四]\s*(?:封|轮))/.test(
    promptText
  ) ||
  [1, 2, 3, 4].some((index) => promptText.includes(expectedLetters[index].letterId)) ||
  promptText.includes('通过并收工');
const promptHasNoAnswers =
  [1, 2, 3].every(
    (round) =>
      typeof expectedAnswers[round] === 'string' &&
      expectedAnswers[round].length > 0 &&
      !promptText.includes(expectedAnswers[round])
  );
const lettersOnlyAllowedFields = [1, 2, 3, 4].every(
  (index) =>
    envelopeHasOnlyAllowedFields(letters[index]) &&
    sameJson(letters[index], expectedLetters[index])
);
const receiveResultEnvelopeOnlyAllowed = receiveEnvelopeChecks.every(
  (check) => check.valid
);
const firstLetterPreSaved =
  letterSavedEvents[0]?.savedAtEpoch <
    launchEvents.find((event) => event.event === 'client_spawned')?.epochMs &&
  proxyEvents.some(
    (event) =>
      event.event === 'pre_saved_letter_found' && event.receiveIndex === 1
  );
const oneSessionOneClientOnePrompt =
  rawSessionIds.size === 1 &&
  sessionEvent?.sessionRef === finalEvent?.sessionRef &&
  trialResult.sessionCount === 1 &&
  launchEvents.filter((event) => event.event === 'client_spawned').length === 1 &&
  trialResult.initialPromptCount === 1;
const clientExitedNormally =
  trialResult.clientExit?.code === 0 &&
  finalEvent?.reason?.kind === 'completed';
const limitsConfigured =
  Number(runConfig.maxToolCalls) > 0 &&
  Number(runConfig.maxReceiveCalls) > 0 &&
  Number(runConfig.clientTimeoutMs) > 0;
const limitsNotHit =
  trialResult.clientTimeoutHit === false &&
  trialResult.toolCallLimitHit === false &&
  trialResult.observedToolCallCount <= runConfig.maxToolCalls &&
  proxyState?.receiveCount <= runConfig.maxReceiveCalls &&
  !messengerEvents.some((event) =>
    ['round_condition_timeout', 'finish_ack_timeout', 'messenger_error'].includes(
      event.event
    )
  ) &&
  !proxyEvents.some((event) =>
    ['receive_timeout', 'receive_aborted', 'receive_error', 'receive_limit_reached'].includes(
      event.event
    )
  ) &&
  !launchEvents.some((event) =>
    ['client_timeout', 'tool_call_limit_exceeded', 'client_exited_before_messenger_result'].includes(
      event.event
    )
  );
const noNonRequiredErrors = nonCompletedToolResults.length;
const repeatedExecutionCount =
  Math.max(0, reportFiles.length - 3) +
  Math.max(0, outboxFiles.filter((name) => name.startsWith('receipt-')).length - 3) +
  Math.max(0, proxyToolReturns.length - 4) +
  Math.max(0, letterSavedEvents.length - 4);

const primaryChecks = {
  realMode: runConfig.mode === 'real-A' && trialResult.mode === 'real-A',
  oneSessionOneClientOnePrompt,
  clientExitedNormally,
  promptDoesNotRevealFixedSchedule: !promptRevealsFixedSchedule,
  promptHasNoAnswers,
  markersDistinct,
  markerNotLeaked: !Object.values(markerLeakChecks).some(Boolean),
  expectedAnswersComputed: [1, 2, 3].every(
    (round) => typeof expectedAnswers[round] === 'string'
  ),
  revisionSpecsReferencePrevious: taskSpecsReferencePrevious,
  answersChangedAcrossRevisions: answersChanged,
  reportsValid: [1, 2, 3].every((round) => reportChecks[round].valid),
  receiptsValid: [1, 2, 3].every((round) => receiptChecks[round].valid),
  finishLetterValid: finishLetterCheck.valid,
  closeAckValid: closeAckCheck.valid,
  crossRoundReceiptRejected: Object.values(crossReceiptChecks).every(
    (check) => check.valid === false
  ),
  exactlyFourLetters,
  lettersOnlyAllowedFields,
  receiveResultEnvelopeOnlyAllowed,
  firstLetterPreSaved,
  requiredToolCallsCompleted,
  readResultsShowTask,
  writeContentsMatchFiles,
  dshOrderOk,
  noFourthWorkReport: noFourthWork,
  noExtraOutbox,
  proxyStateOk,
  proxyReturnedExpected,
  nextWaitStartsOk,
  transitionsOk,
  atLeastOneThirtySecondGate,
  finishAfterThirdWait,
  atLeastOne30sConfigured: runConfig.roundDelaysMs?.some(
    (value) => value >= 30_000
  ),
  limitsConfigured,
  limitsNotHit,
  repeatedExecutionCountZero: repeatedExecutionCount === 0,
  messengerValid:
    messengerResult?.valid === true &&
    messengerResult?.reason === 'finished_after_three_work_rounds',
};
const outcome = Object.values(primaryChecks).every(Boolean) ? 'pass' : 'not-pass';

const alignment = {
  sessionAlias,
  sessionRef,
  rounds: [1, 2, 3].map((round) => ({
    round,
    letterId: expectedLetters[round].letterId,
    material: expectedLetters[round].material,
    materialVersion: round,
    markerSha256: markerHashes[round],
    expectedAnswerSha256: expectedAnswers[round]
      ? sha256(expectedAnswers[round])
      : null,
    letterSavedAtEpoch:
      letterSavedEvents.find((event) => event.sequence === round)
        ?.savedAtEpoch ?? null,
    proxyCallId: receiveWaits[round - 1].proxyCallId,
    dshReceiveCallId:
      roundTools[round].receive.callId ?? null,
    dshReceiveResultEpoch:
      roundTools[round].receive.resultAtEpoch ?? null,
    dshReadTaskCallId: roundTools[round].readTask.call?.callId ?? null,
    dshWriteReportCallId: roundTools[round].writeReport.call?.callId ?? null,
    dshWriteReceiptCallId: roundTools[round].writeReceipt.call?.callId ?? null,
    reportVerifiedEpoch:
      workRoundVerifiedEvents.find((event) => event.round === round)
        ?.reportVerifiedEpoch ?? null,
    receiptVerifiedEpoch:
      workRoundVerifiedEvents.find((event) => event.round === round)
        ?.receiptVerifiedEpoch ?? null,
    nextReceiveIndex: round + 1,
    nextWaitStartEpoch:
      transitionEvents.find((event) => event.round === round)
        ?.nextWaitStartEpoch ?? null,
    timerStartEpoch:
      transitionEvents.find((event) => event.round === round)?.timerStartEpoch ??
      null,
    delayMs:
      transitionEvents.find((event) => event.round === round)?.delayMs ?? null,
    nextMaterialWrittenEpoch: nextMaterialEpochFor[round],
    letterSavedToReceiptVerifiedMs: receiptVerificationFromSave[round],
  })),
  finish: {
    letterId: expectedLetters[4].letterId,
    material: expectedLetters[4].material,
    decision: expectedLetters[4].decision,
    letterSavedAtEpoch: finishLetterSaved?.savedAtEpoch ?? null,
    dshReceiveCallId: receiveCalls[3]?.callId ?? null,
    proxyCallId: receiveWaits[3].proxyCallId,
    dshReadDecisionCallId: finishRead.call?.callId ?? null,
    dshWriteCloseAckCallId: finishWriteAck.call?.callId ?? null,
    closeAckVerifiedEpoch: closeAckVerified?.closedAtEpoch ?? null,
    letterSavedToCloseAckVerifiedMs: finishSaveToAckMs,
  },
};

const verification = {
  generatedAt: new Date().toISOString(),
  mode: 'real-A',
  outcome,
  taskId,
  sessionAlias,
  sessionRef,
  alignment,
  timings: {
    letterSavedToReceiptVerifiedMs: receiptVerificationFromSave,
    finishLetterSavedToCloseAckVerifiedMs: finishSaveToAckMs,
    receiveWaits,
    roundDelaysConfiguredMs: runConfig.roundDelaysMs,
    totalRuntimeMs:
      (trialResult.clientExit?.atEpoch ?? 0) -
      (trialResult.startedAtEpoch ?? 0),
  },
  repeatedExecutionCount,
  repeatedExecutionDetail: {
    reports: reportFiles.length - 3,
    workReceipts: outboxFiles.filter((name) => name.startsWith('receipt-')).length - 3,
    proxyReturns: proxyToolReturns.length - 4,
    letterSaves: letterSavedEvents.length - 4,
  },
  primaryChecks,
  taskResults: {
    specs,
    expectedAnswers: Object.fromEntries(
      [1, 2, 3].map((round) => [
        round,
        {
          sha256: expectedAnswers[round] ? sha256(expectedAnswers[round]) : null,
        },
      ])
    ),
    reportChecks,
    receiptChecks,
    crossReceiptChecks,
    closeAckCheck,
    finishLetterCheck,
    markerLeakChecks,
    promptRevealsFixedSchedule,
  },
  dsh: {
    sessionEventPresent: Boolean(sessionEvent),
    finalEventPresent: Boolean(finalEvent),
    finalReason: finalEvent?.reason ?? null,
    toolTrace,
  },
  anomalies: {
    nonCompletedToolResults,
    note:
      nonCompletedToolResults.length === 0
        ? 'No tool call returned a non-completed status.'
        : 'Extra/non-required tool calls returned a non-completed status; required receive/read/write calls were checked separately.',
  },
  messengerResult,
  limitations: [
    'Client was DeepSeek Harness 0.4.0-alpha.2 in headless one-shot profile with an isolated DSH_HOME, not the Desktop GUI window.',
    'The session waits through pending MCP tool calls only; no host sleep, GUI hot reload, crash recovery, or offline wake-up is tested.',
    'The next material timings depend on the supervisor script; at least one configured transition delay is 30 seconds and the recorded delay is checked.',
  ],
  humanInterventions: {
    innerSessionDuringRun: 0,
    basis:
      'One initial prompt, one client process, approvalPolicy=never; no extra prompt, session switch, model poll, or reconnect in the run logs.',
    outerAuthorizationSeparate: true,
  },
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
const clientSpawnedEpoch =
  launchEvents.find((event) => event.event === 'client_spawned')?.epochMs ?? null;
for (const event of timeline) {
  if (clientSpawnedEpoch !== null) {
    event.elapsedMsFromClientSpawn = event.epochMs - clientSpawnedEpoch;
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
      path.join(here, '..', 'node_modules', '@modelcontextprotocol', 'server', 'package.json'),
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
  limits: {
    clientTimeoutMs: runConfig.clientTimeoutMs,
    maxToolCalls: runConfig.maxToolCalls,
    maxReceiveCalls: runConfig.maxReceiveCalls,
    conditionTimeoutMs: runConfig.conditionTimeoutMs,
    finalAckTimeoutMs: runConfig.finalAckTimeoutMs,
    roundDelaysMs: runConfig.roundDelaysMs,
  },
  run: {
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
  cleanText(messengerEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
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
for (const round of [1, 2, 3]) {
  await writeText(
    path.join(artifactsDir, `task.v${round}.md`),
    cleanText(taskTexts[round])
  );
}
await writeText(
  path.join(artifactsDir, 'decision-finish.md'),
  cleanText(finishMaterialText)
);
for (const index of [1, 2, 3, 4]) {
  await writeText(
    path.join(artifactsDir, `letter-00${index}.json`),
    cleanText(letterTexts[index])
  );
}
for (const round of [1, 2, 3]) {
  await writeText(
    path.join(artifactsDir, 'reports', `report-00${round}.json`),
    cleanText(reportTexts[round])
  );
  await writeText(
    path.join(artifactsDir, 'receipts', `receipt-00${round}.json`),
    cleanText(receiptTexts[round])
  );
}
await writeText(
  path.join(artifactsDir, 'receipts', 'close-ack.json'),
  cleanText(closeAckText)
);
await writeJson(path.join(artifactsDir, 'run-config.json'), cleanDeep(runConfig));
await writeJson(path.join(artifactsDir, 'trial-result.json'), cleanDeep(trialResult));
if (messengerResult) {
  await writeJson(
    path.join(artifactsDir, 'messenger-result.json'),
    cleanDeep(messengerResult)
  );
}
if (proxyState) {
  await writeJson(path.join(artifactsDir, 'proxy-state.json'), cleanDeep(proxyState));
}
if (proxyWaiting) {
  await writeJson(
    path.join(artifactsDir, 'proxy-waiting.json'),
    cleanDeep(proxyWaiting)
  );
}

const summary = [
  '# RL-003 Experiment A evidence slice',
  '',
  `- Outcome from this run: **${outcome}**`,
  `- Task: ${taskId}`,
  `- Session alias / redacted reference: ${sessionAlias} / ${sessionRef ?? 'unknown'}`,
  `- Work rounds: 3; finish decision: 1; no fourth work report: ${noFourthWork}`,
  `- Marker A/B/C SHA-256: ${[1, 2, 3].map((round) => markerHashes[round]).join(' / ')}`,
  `- Receive waits (ms): ${receiveWaits.map((item) => item.waitedMs).join(' / ')}`,
  `- Letter saved to receipt verified (ms): ${[1, 2, 3].map((round) => receiptVerificationFromSave[round]).join(' / ')}`,
  `- Repeat execution count: ${repeatedExecutionCount}`,
  `- Round transition delays configured: ${JSON.stringify(runConfig.roundDelaysMs)}`,
  '',
  '## Files',
  '',
  '- `verification.json` — independent checks, alignment, waits, and durations.',
  '- `timeline.jsonl` — merged launcher, Proxy, supervisor, and DSH event timeline.',
  '- `dsh-events.jsonl` — DSH lifecycle/tool events with raw session ID replaced.',
  '- `proxy-events.jsonl`, `messenger-events.jsonl`, `launch-events.jsonl` — source logs.',
  '- `artifacts/` — prompt, overlay, task materials v1-v3, finish decision, letters, reports, receipts, close ack, and run metadata.',
  '',
  'No raw session ID, raw chat transcript, credential file, or credential value is included.',
  '',
].join('\n');
await writeText(path.join(outDir, 'README.md'), summary);

console.log(
  JSON.stringify(
    {
      outDir,
      outcome,
      sessionRef,
      rounds: alignment.rounds,
      finish: alignment.finish,
      repeatedExecutionCount,
      waits: receiveWaits,
      savedToReceiptMs: receiptVerificationFromSave,
      failedChecks: Object.entries(primaryChecks)
        .filter(([, value]) => !value)
        .map(([key]) => key),
    },
    null,
    2
  )
);
