#!/usr/bin/env node
// Sanitize and independently check RL-004 two-employee evidence.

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
} from '../rl003/relay-core.mjs';

const sha256 = (text) => createHash('sha256').update(text).digest('hex');
function parseArgs(argv) {
  const out = {};
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (!arg.startsWith('--')) continue;
    const key = arg.slice(2);
    const next = argv[index + 1];
    if (next === undefined || next.startsWith('--')) out[key] = 'true';
    else {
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
function parseMaybe(text) {
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}
function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) out[key] = canonical(value[key]);
    return out;
  }
  return value;
}
const sameJson = (left, right) =>
  JSON.stringify(canonical(left)) === JSON.stringify(canonical(right));

const args = parseArgs(process.argv.slice(2));
if (!args.root || !args['out-dir']) {
  console.error('--root and --out-dir are required');
  process.exit(2);
}
const root = path.resolve(args.root);
const realRoot = await fs.realpath(root);
const outDir = path.resolve(args['out-dir']);
const repoRoot = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  '..',
  '..'
);
const replacements = [
  [repoRoot, '<REPO>'],
  [process.execPath, '<NODE_BIN>'],
  [realRoot, '<RUN_ROOT>'],
  [root, '<RUN_ROOT>'],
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

const runConfig = await readJsonIf(path.join(root, 'runtime', 'run-config.json'), {});
const trialResult = await readJsonIf(path.join(root, 'runtime', 'trial-result.json'), {});
const launchEvents = await readJsonlIf(path.join(root, 'runtime', 'launch-events.jsonl'));
const supervisorEvents = await readJsonlIf(
  path.join(root, 'runtime', 'supervisor-events.jsonl')
);
const supervisorResult = await readJsonIf(
  path.join(root, 'runtime', 'supervisor-result.json'),
  null
);
const taskId = runConfig.taskId ?? 'RL-004-R1';
const employeeDefs = [
  { key: 'a', alias: 'employee-rl004-a', prefix: 'RL-004-A' },
  { key: 'b', alias: 'employee-rl004-b', prefix: 'RL-004-B' },
];

function expectedTaskBinding(employee) {
  return {
    taskId,
    workRounds: [
      { round: 1, material: 'blackboard/task.v1.md' },
      { round: 2, material: 'blackboard/task.v2.md' },
    ],
    finish: {
      round: 2,
      material: 'blackboard/decision-finish.md',
      decision: '通过并收工',
    },
  };
}

const analyses = {};
for (const employee of employeeDefs) {
  const dir = path.join(root, 'employees', employee.key);
  const promptText = await readIf(path.join(dir, 'prompt.txt'), '');
  const overlayText = await readIf(path.join(dir, 'dsh-mcp-overlay.yml'), '');
  const dshStderr = await readIf(path.join(dir, 'runtime', 'dsh-stderr.log'), '');
  const proxyEvents = await readJsonlIf(path.join(dir, 'runtime', 'proxy-events.jsonl'));
  const proxyState = await readJsonIf(path.join(dir, 'runtime', 'proxy-state.json'), null);
  const proxyWaiting = await readJsonIf(path.join(dir, 'runtime', 'proxy-waiting.json'), null);
  const bindings = await readJsonIf(path.join(dir, 'runtime', 'task-bindings.json'), null);
  const task1Text = await readIf(path.join(dir, 'blackboard', 'task.v1.md'), '');
  const task2Text = await readIf(path.join(dir, 'blackboard', 'task.v2.md'), '');
  const finishText = await readIf(path.join(dir, 'blackboard', 'decision-finish.md'), '');
  const letters = {};
  for (const seq of [1, 2, 3]) {
    letters[seq] = parseMaybe(
      await readIf(path.join(dir, 'mailbox', 'inbox', `letter-00${seq}.json`), '')
    );
  }
  const reports = {};
  const receipts = {};
  for (const round of [1, 2]) {
    reports[round] = parseMaybe(
      await readIf(path.join(dir, 'reports', `report-00${round}.json`), '')
    );
    receipts[round] = parseMaybe(
      await readIf(path.join(dir, 'mailbox', 'outbox', `receipt-00${round}.json`), '')
    );
  }
  const closeAck = parseMaybe(
    await readIf(path.join(dir, 'mailbox', 'outbox', 'close-ack.json'), '')
  );
  const reportFiles = (await fs.readdir(path.join(dir, 'reports')))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const outboxFiles = (await fs.readdir(path.join(dir, 'mailbox', 'outbox')))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const inboxFiles = (await fs.readdir(path.join(dir, 'mailbox', 'inbox')))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const markers = {};
  const specs = {};
  for (const round of [1, 2]) {
    markers[round] = (round === 1 ? task1Text : task2Text)
      .match(/^标记：(.+)$/m)?.[1]
      ?.trim();
    try {
      specs[round] = parseTaskSpec(round === 1 ? task1Text : task2Text);
    } catch {
      specs[round] = null;
    }
  }
  let expectedAnswers = {};
  for (const round of [1, 2]) {
    try {
      expectedAnswers[round] = specs[round]
        ? computeTaskAnswer(
            specs[round],
            round === 1 ? null : reports[round - 1]?.answer
          )
        : null;
    } catch {
      expectedAnswers[round] = null;
    }
  }
  const expectedLetters = {
    1: {
      kind: 'work',
      taskId,
      round: 1,
      letterId: `${employee.prefix}-L001`,
      material: 'blackboard/task.v1.md',
      recipient: employee.alias,
    },
    2: {
      kind: 'work',
      taskId,
      round: 2,
      letterId: `${employee.prefix}-L002`,
      material: 'blackboard/task.v2.md',
      recipient: employee.alias,
    },
    3: {
      kind: 'finish',
      taskId,
      round: 2,
      letterId: `${employee.prefix}-L003`,
      material: 'blackboard/decision-finish.md',
      recipient: employee.alias,
      decision: '通过并收工',
    },
  };
  const reportChecks = {};
  const receiptChecks = {};
  for (const round of [1, 2]) {
    const basedOnReport =
      round === 1 ? null : 'reports/report-001.json';
    const expectedReport = {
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
    reportChecks[round] = validateWorkReport(reports[round], expectedReport);
    const expectedReceipt = {
      taskId,
      round,
      letterId: expectedLetters[round].letterId,
      material: expectedLetters[round].material,
      materialVersion: round,
      marker: markers[round],
      reportPath: `reports/report-00${round}.json`,
      answer: expectedAnswers[round],
      sessionAlias: employee.alias,
    };
    receiptChecks[round] = validateWorkReceipt(receipts[round], expectedReceipt);
  }
  const finishExpected = {
    taskId,
    round: 2,
    letterId: expectedLetters[3].letterId,
    material: 'blackboard/decision-finish.md',
    recipient: employee.alias,
    decision: '通过并收工',
    sessionAlias: employee.alias,
  };
  const finishLetterCheck = validateFinishLetter(letters[3], finishExpected);
  const closeAckCheck = validateCloseAck(closeAck, finishExpected);
  const bindingChecks = {
    recipient: bindings?.recipient === employee.alias && bindings?.version === 1,
    taskMatch:
      bindings?.tasks?.length === 1 &&
      sameJson(bindings.tasks[0], expectedTaskBinding(employee)),
  };

  const rawDsh = await readJsonlIf(
    path.join(dir, 'runtime', 'dsh-events-observed.jsonl')
  );
  const observed = rawDsh.map((record) => ({
    epochMs: record.observedAtEpoch,
    observedAt: record.observedAt,
    event: record.event,
  }));
  const rawSessionIds = new Set();
  for (const record of observed) {
    if (record.event?.sessionId) rawSessionIds.add(String(record.event.sessionId));
  }
  const rawSessionId =
    observed.find((record) => record.event?.type === 'session')?.event?.sessionId ??
    null;
  const sessionRef = rawSessionId
    ? `session-sha256:${sha256(String(rawSessionId)).slice(0, 16)}`
    : null;
  const toolByCallId = new Map();
  const dshEvents = [];
  for (const record of observed) {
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
  const toolTrace = toolCalls.map((call) => ({
    tool: call.tool,
    callId: call.callId,
    status:
      toolResults.find((result) => result.callId === call.callId)?.status ??
      'missing',
    observedAtEpoch: call.observedAtEpoch,
  }));
  const sessionEvent = dshEvents.find((event) => event.type === 'session');
  const finalEvent = dshEvents.find((event) => event.type === 'final');
  const receiveCalls = toolCalls
    .filter((event) => event.tool === 'mcp__relay__receive')
    .sort((left, right) => left.observedAtEpoch - right.observedAtEpoch);
  const receiveResults = receiveCalls.map((call) =>
    toolResults.find((event) => event.callId === call.callId)
  );
  const parsedReceive = receiveResults.map((result) => parseMaybe(result?.result));
  const receiveEnvelopeChecks = [0, 1, 2].map((index) => ({
    index: index + 1,
    valid:
      parsedReceive[index] !== null &&
      sameJson(parsedReceive[index], expectedLetters[index + 1]) &&
      envelopeHasOnlyAllowedFields(parsedReceive[index]),
    result: parsedReceive[index],
    callId: receiveCalls[index]?.callId ?? null,
    status: receiveResults[index]?.status ?? null,
  }));
  function findRead(suffix) {
    const call = toolCalls.find(
      (event) =>
        event.tool === 'read' &&
        typeof event.input?.file_path === 'string' &&
        event.input.file_path.endsWith(suffix)
    );
    return {
      call,
      result: call
        ? toolResults.find((event) => event.callId === call.callId)
        : null,
    };
  }
  function findWrite(suffix) {
    const call = toolCalls.find(
      (event) =>
        event.tool === 'write' &&
        typeof event.input?.file_path === 'string' &&
        event.input.file_path.endsWith(suffix)
    );
    return {
      call,
      result: call
        ? toolResults.find((event) => event.callId === call.callId)
        : null,
    };
  }
  const roundTools = {};
  for (const round of [1, 2]) {
    roundTools[round] = {
      readTask: findRead(`blackboard/task.v${round}.md`),
      writeReport: findWrite(`reports/report-00${round}.json`),
      writeReceipt: findWrite(`mailbox/outbox/receipt-00${round}.json`),
    };
  }
  const finishRead = findRead('blackboard/decision-finish.md');
  const finishWriteAck = findWrite('mailbox/outbox/close-ack.json');
  const requiredStatuses = [
    ...receiveResults.map((result) => result?.status),
    ...[1, 2].flatMap((round) => [
      roundTools[round].readTask.result?.status,
      roundTools[round].writeReport.result?.status,
      roundTools[round].writeReceipt.result?.status,
    ]),
    finishRead.result?.status,
    finishWriteAck.result?.status,
  ];
  const requiredCallsCompleted =
    requiredStatuses.length === 11 &&
    requiredStatuses.every((status) => status === 'completed');
  const writtenReports = {};
  const writtenReceipts = {};
  for (const round of [1, 2]) {
    writtenReports[round] = parseMaybe(
      roundTools[round].writeReport.call?.input?.content ?? ''
    );
    writtenReceipts[round] = parseMaybe(
      roundTools[round].writeReceipt.call?.input?.content ?? ''
    );
  }
  const writtenCloseAck = parseMaybe(finishWriteAck.call?.input?.content ?? '');
  const writeContentsMatchFiles =
    [1, 2].every(
      (round) =>
        sameJson(writtenReports[round], reports[round]) &&
        sameJson(writtenReceipts[round], receipts[round])
    ) && sameJson(writtenCloseAck, closeAck);
  const taskReadResultsShowMarkers =
    [1, 2].every(
      (round) =>
        typeof roundTools[round].readTask.result?.result === 'string' &&
        markers[round] &&
        roundTools[round].readTask.result.result.includes(markers[round])
    ) &&
    typeof finishRead.result?.result === 'string' &&
    finishRead.result.result.includes('通过并收工');
  const sequenceOk =
    receiveCalls.length === 3 &&
    [1, 2].every((round) => {
      const tools = roundTools[round];
      const receiveResult = receiveResults[round - 1];
      const nextReceive = receiveCalls[round];
      return (
        receiveResult?.observedAtEpoch <= tools.readTask.call?.observedAtEpoch &&
        tools.readTask.call?.observedAtEpoch <=
          tools.readTask.result?.observedAtEpoch &&
        tools.readTask.result?.observedAtEpoch <=
          tools.writeReport.call?.observedAtEpoch &&
        tools.readTask.result?.observedAtEpoch <=
          tools.writeReceipt.call?.observedAtEpoch &&
        tools.writeReport.result?.observedAtEpoch <= nextReceive?.observedAtEpoch &&
        tools.writeReceipt.result?.observedAtEpoch <= nextReceive?.observedAtEpoch
      );
    }) &&
    receiveResults[2]?.observedAtEpoch <= finishRead.call?.observedAtEpoch &&
    finishRead.call?.observedAtEpoch <= finishRead.result?.observedAtEpoch &&
    finishRead.result?.observedAtEpoch <= finishWriteAck.call?.observedAtEpoch &&
    finishWriteAck.call?.observedAtEpoch <=
      finishWriteAck.result?.observedAtEpoch &&
    finishWriteAck.result?.observedAtEpoch <= finalEvent?.observedAtEpoch;

  const markerLeakWithin = {
    markersInPrompt: [1, 2].some(
      (round) => markers[round] && promptText.includes(markers[round])
    ),
    markersInLetters: [1, 2].some((round) =>
      [1, 2, 3].some(
        (seq) =>
          markers[round] &&
          letters[seq] &&
          JSON.stringify(letters[seq]).includes(markers[round])
      )
    ),
    markersInReceiveResults: [1, 2].some(
      (round) =>
        markers[round] &&
        JSON.stringify(receiveResults.map((result) => result?.result ?? '')).includes(
          markers[round]
        )
    ),
    markersInProxyEvents: [1, 2].some(
      (round) =>
        markers[round] && JSON.stringify(proxyEvents).includes(markers[round])
    ),
    answersInPrompt: [1, 2].some(
      (round) =>
        typeof expectedAnswers[round] === 'string' &&
        promptText.includes(expectedAnswers[round])
    ),
    answersInReceiveResults: [1, 2].some(
      (round) =>
        typeof expectedAnswers[round] === 'string' &&
        JSON.stringify(receiveResults.map((result) => result?.result ?? '')).includes(
          expectedAnswers[round]
        )
    ),
  };
  const round2SpecReferencesReport =
    specs[2]?.mode === 'wrap_previous' &&
    specs[2]?.previousReport === 'reports/report-001.json' &&
    task2Text.includes('reports/report-001.json');
  const answersChanged =
    typeof reports[2]?.answer === 'string' &&
    typeof reports[1]?.answer === 'string' &&
    reports[2].answer !== reports[1].answer &&
    reportChecks[2].checks.answerDiffersFromPrevious === true;
  const noThirdWorkReport =
    sameJson(reportFiles, ['report-001.json', 'report-002.json']);
  const noExtraOutbox =
    sameJson(outboxFiles, [
      'close-ack.json',
      'receipt-001.json',
      'receipt-002.json',
    ]);
  const exactlyThreeLetters =
    sameJson(inboxFiles, ['letter-001.json', 'letter-002.json', 'letter-003.json']);
  const proxyStateOk =
    proxyState?.receiveCount === 3 &&
    proxyState?.maxDeliveredWorkRound === 2 &&
    proxyState?.finished === true &&
    sameJson(proxyState?.consumedLetterIds, [
      expectedLetters[1].letterId,
      expectedLetters[2].letterId,
      expectedLetters[3].letterId,
    ]);
  const proxyReturnedExpected = [1, 2, 3].every((seq) => {
    const returned = proxyEvents.find(
      (event) => event.event === 'tool_return' && event.receiveIndex === seq
    )?.returned;
    return sameJson(returned, expectedLetters[seq]);
  });
  const roundSavedToReceipt = {};
  for (const round of [1, 2]) {
    const saved = supervisorEvents.find(
      (event) =>
        event.event === 'letter_saved' &&
        event.employee === employee.alias &&
        event.kind === 'work' &&
        event.round === round
    );
    roundSavedToReceipt[round] =
      saved && reportChecks[round]
        ? (supervisorResult?.employees?.find(
            (item) => item.employee === employee.alias
          )?.rounds?.find((item) => item.round === round)?.receiptVerifiedEpoch ??
            null) - saved.savedAtEpoch
        : null;
  }
  analyses[employee.key] = {
    employee,
    dir,
    promptText,
    overlayText,
    dshStderr,
    proxyEvents,
    proxyState,
    proxyWaiting,
    bindings,
    task1Text,
    task2Text,
    finishText,
    letters,
    reports,
    receipts,
    closeAck,
    reportFiles,
    outboxFiles,
    inboxFiles,
    markers,
    specs,
    expectedAnswers,
    expectedLetters,
    reportChecks,
    receiptChecks,
    finishLetterCheck,
    closeAckCheck,
    bindingChecks,
    rawSessionIds,
    sessionRef,
    dshEvents,
    toolTrace,
    toolCalls,
    toolResults,
    sessionEvent,
    finalEvent,
    receiveCalls,
    receiveResults,
    parsedReceive,
    receiveEnvelopeChecks,
    roundTools,
    finishRead,
    finishWriteAck,
    requiredCallsCompleted,
    writeContentsMatchFiles,
    taskReadResultsShowMarkers,
    sequenceOk,
    markerLeakWithin,
    round2SpecReferencesReport,
    answersChanged,
    noThirdWorkReport,
    noExtraOutbox,
    exactlyThreeLetters,
    proxyStateOk,
    proxyReturnedExpected,
    roundSavedToReceipt,
    toolTraceCount: toolCalls.length,
  };
}

const [analysisA, analysisB] = [analyses.a, analyses.b];
const clientSpawnEvents = launchEvents.filter(
  (event) => event.event === 'client_spawned'
);
const parallelSpawnEvent = launchEvents.find(
  (event) => event.event === 'parallel_clients_spawned'
);
const initialWaitEvent = supervisorEvents.find(
  (event) => event.event === 'initial_waits_observed'
);
const aStillWaitingEvent = supervisorEvents.find(
  (event) => event.event === 'a_still_waiting_after_b_first_letter'
);
const bothWaitingRound2Event = supervisorEvents.find(
  (event) => event.event === 'both_waiting_for_round2'
);
const bStillWaitingEvent = supervisorEvents.find(
  (event) => event.event === 'b_still_waiting_after_a_second_letter'
);
const bothWaitingFinishEvent = supervisorEvents.find(
  (event) => event.event === 'both_waiting_for_finish'
);
const letterSaved = (employeeAlias, kind, round) =>
  supervisorEvents.find(
    (event) =>
      event.event === 'letter_saved' &&
      event.employee === employeeAlias &&
      event.kind === kind &&
      event.round === round
  );
const materialCreated = (employeeAlias, round) =>
  supervisorEvents.find(
    (event) =>
      event.event === 'material_created' &&
      event.employee === employeeAlias &&
      event.round === round
  );
const letterA1 = letterSaved(analysisA.employee.alias, 'work', 1);
const letterB1 = letterSaved(analysisB.employee.alias, 'work', 1);
const letterA2 = letterSaved(analysisA.employee.alias, 'work', 2);
const letterB2 = letterSaved(analysisB.employee.alias, 'work', 2);
const letterA3 = letterSaved(analysisA.employee.alias, 'finish', 2);
const letterB3 = letterSaved(analysisB.employee.alias, 'finish', 2);
const initialMap = Object.fromEntries(
  (initialWaitEvent?.employees ?? []).map((item) => [item.employeeKey, item])
);
const round2WaitMap = Object.fromEntries(
  (bothWaitingRound2Event?.employees ?? []).map((item) => [
    item.employeeKey,
    item,
  ])
);
const concurrentLaunch =
  clientSpawnEvents.length === 2 &&
  new Set(clientSpawnEvents.map((event) => event.childPid)).size === 2 &&
  Boolean(parallelSpawnEvent) &&
  Math.abs(clientSpawnEvents[0].epochMs - clientSpawnEvents[1].epochMs) <= 5000;
const launchedBeforeInitialWaits =
  clientSpawnEvents.length === 2 &&
  Boolean(initialWaitEvent) &&
  initialWaitEvent.employees?.length === 2 &&
  clientSpawnEvents.every(
    (spawn) => spawn.epochMs <= initialWaitEvent.epochMs
  );
const bFirstThenA =
  Boolean(letterB1) &&
  Boolean(letterA1) &&
  letterB1?.savedAtEpoch < letterA1?.savedAtEpoch &&
  Boolean(aStillWaitingEvent) &&
  aStillWaitingEvent.epochMs >= letterB1.savedAtEpoch &&
  aStillWaitingEvent.epochMs <= letterA1.savedAtEpoch &&
  aStillWaitingEvent.waitStartEpoch === initialMap.a?.waitStartEpoch &&
  aStillWaitingEvent.callId === initialMap.a?.callId;
const round2WaitsThenInterleave =
  Boolean(bothWaitingRound2Event) &&
  bothWaitingRound2Event.employees?.length === 2 &&
  Boolean(letterA2) &&
  Boolean(letterB2) &&
  bothWaitingRound2Event.epochMs <= letterA2.savedAtEpoch &&
  letterA2?.savedAtEpoch < letterB2?.savedAtEpoch &&
  Boolean(bStillWaitingEvent) &&
  bStillWaitingEvent.epochMs >= letterA2.savedAtEpoch &&
  bStillWaitingEvent.epochMs <= letterB2.savedAtEpoch &&
  bStillWaitingEvent.waitStartEpoch === round2WaitMap.b?.waitStartEpoch &&
  bStillWaitingEvent.callId === round2WaitMap.b?.callId;
const markers = [
  ...analysisA.markers[1] ? [analysisA.markers[1]] : [],
  ...analysisA.markers[2] ? [analysisA.markers[2]] : [],
  ...analysisB.markers[1] ? [analysisB.markers[1]] : [],
  ...analysisB.markers[2] ? [analysisB.markers[2]] : [],
];
const markersDistinct = markers.length === 4 && new Set(markers).size === 4;
const crossMarkerLeak = [analysisA.markers[1], analysisA.markers[2]].some(
  (marker) =>
    marker &&
    (
      analysisB.task1Text.includes(marker) ||
      analysisB.task2Text.includes(marker) ||
      analysisB.promptText.includes(marker) ||
      analysisB.reportFiles.some((name) =>
        JSON.stringify(analysisB.reports).includes(marker)
      ) ||
      JSON.stringify(analysisB.letters).includes(marker)
    )
) ||
  [analysisB.markers[1], analysisB.markers[2]].some(
    (marker) =>
      marker &&
      (
        analysisA.task1Text.includes(marker) ||
        analysisA.task2Text.includes(marker) ||
        analysisA.promptText.includes(marker) ||
        JSON.stringify(analysisA.reports).includes(marker) ||
        JSON.stringify(analysisA.letters).includes(marker)
      )
  );
const sameTaskIdAndRounds =
  analysisA.expectedLetters[1].taskId === taskId &&
  analysisB.expectedLetters[1].taskId === taskId &&
  analysisA.reports[1]?.round === 1 &&
  analysisA.reports[2]?.round === 2 &&
  analysisB.reports[1]?.round === 1 &&
  analysisB.reports[2]?.round === 2;
const letterIdsDistinct =
  new Set([
    ...Object.values(analysisA.expectedLetters).map((item) => item.letterId),
    ...Object.values(analysisB.expectedLetters).map((item) => item.letterId),
  ]).size === 6;
const sameModelAndVersion =
  runConfig.client?.dshVersion === trialResult.dshVersion &&
  runConfig.client?.provider === 'deepseek-account' &&
  runConfig.client?.model === 'deepseek-flash' &&
  runConfig.employees?.length === 2 &&
  trialResult.employees?.length === 2 &&
  trialResult.employees.every(
    (item) =>
      item.sessionCount === 1 &&
      item.clientExit?.code === 0 &&
      item.toolCallLimitHit === false &&
      item.clientTimeoutHit === false
  ) &&
  new Set(trialResult.employees.map((item) => item.sessionHash)).size === 2;
const limitsNotHit =
  trialResult.clientCount === 2 &&
  trialResult.maxToolCalls === 30 &&
  trialResult.maxReceiveCalls === 12 &&
  trialResult.clientTimeoutMs === 300000 &&
  trialResult.employees.every(
    (item) =>
      item.toolCallCount <= trialResult.maxToolCalls &&
      item.clientExit?.code === 0
  ) &&
  analysisA.proxyState?.receiveCount <= trialResult.maxReceiveCalls &&
  analysisB.proxyState?.receiveCount <= trialResult.maxReceiveCalls &&
  !supervisorEvents.some((event) =>
    ['supervisor_error'].includes(event.event)
  );
const noDuplicateOrCrossConsumption =
  analysisA.proxyStateOk &&
  analysisB.proxyStateOk &&
  analysisA.noThirdWorkReport &&
  analysisB.noThirdWorkReport &&
  analysisA.noExtraOutbox &&
  analysisB.noExtraOutbox &&
  analysisA.exactlyThreeLetters &&
  analysisB.exactlyThreeLetters &&
  analysisA.receiveEnvelopeChecks.every((item) => item.valid) &&
  analysisB.receiveEnvelopeChecks.every((item) => item.valid) &&
  !crossMarkerLeak;
const sameTaskAcrossEmployees = sameTaskIdAndRounds && letterIdsDistinct;
const allRequiredCallsOk =
  analysisA.requiredCallsCompleted &&
  analysisB.requiredCallsCompleted &&
  analysisA.sequenceOk &&
  analysisB.sequenceOk;
const bothPromptNoLeak =
  !analysisA.markerLeakWithin.markersInPrompt &&
  !analysisB.markerLeakWithin.markersInPrompt &&
  !analysisA.markerLeakWithin.markersInLetters &&
  !analysisB.markerLeakWithin.markersInLetters &&
  !analysisA.markerLeakWithin.markersInReceiveResults &&
  !analysisB.markerLeakWithin.markersInReceiveResults &&
  !analysisA.markerLeakWithin.markersInProxyEvents &&
  !analysisB.markerLeakWithin.markersInProxyEvents &&
  !analysisA.markerLeakWithin.answersInPrompt &&
  !analysisB.markerLeakWithin.answersInPrompt &&
  !analysisA.markerLeakWithin.answersInReceiveResults &&
  !analysisB.markerLeakWithin.answersInReceiveResults;
const eachEmployeeTwoRounds =
  analysisA.reportChecks[1].valid &&
  analysisA.reportChecks[2].valid &&
  analysisB.reportChecks[1].valid &&
  analysisB.reportChecks[2].valid &&
  analysisA.receiptChecks[1].valid &&
  analysisA.receiptChecks[2].valid &&
  analysisB.receiptChecks[1].valid &&
  analysisB.receiptChecks[2].valid &&
  analysisA.finishLetterCheck.valid &&
  analysisB.finishLetterCheck.valid &&
  analysisA.closeAckCheck.valid &&
  analysisB.closeAckCheck.valid;
const primaryChecks = {
  twoConcurrentClientsStarted: concurrentLaunch,
  launchedBeforeInitialWaits,
  bothInitialWaitsObserved:
    Boolean(initialWaitEvent) &&
    initialWaitEvent.employees?.length === 2 &&
    initialWaitEvent.employees.every((item) =>
      Number.isFinite(item.waitStartEpoch)
    ),
  materialsOnlyAfterBothWait:
    Boolean(initialWaitEvent) &&
    [materialCreated('employee-rl004-a', 1), materialCreated('employee-rl004-b', 1)].every(
      (event) => event && event.epochMs > initialWaitEvent.epochMs
    ),
  bFirstThenA,
  bothWaitBeforeRound2:
    Boolean(bothWaitingRound2Event) &&
    bothWaitingRound2Event.epochMs <= letterA2?.savedAtEpoch,
  round2Interleaved: round2WaitsThenInterleave,
  bothWaitBeforeFinish:
    Boolean(bothWaitingFinishEvent) &&
    bothWaitingFinishEvent.epochMs <= letterA3?.savedAtEpoch &&
    bothWaitingFinishEvent.epochMs <= letterB3?.savedAtEpoch,
  sameTaskIdAndRounds,
  differentLetterIds: letterIdsDistinct,
  markersDistinct,
  noCrossMarkerLeak: !crossMarkerLeak,
  markersAndAnswersNotInPromptEnvelopes: bothPromptNoLeak,
  eachEmployeeTwoRounds,
  answerRecomputation:
    [1, 2].every(
      (round) =>
        analysisA.expectedAnswers[round] &&
        analysisB.expectedAnswers[round]
    ),
  revisionReferencesPrevious: analysisA.round2SpecReferencesReport &&
    analysisB.round2SpecReferencesReport,
  answersChangedFromPrevious: analysisA.answersChanged && analysisB.answersChanged,
  requiredCallsCompleted: allRequiredCallsOk,
  writeContentsMatchFiles: analysisA.writeContentsMatchFiles && analysisB.writeContentsMatchFiles,
  taskReadResultsShowMarkers: analysisA.taskReadResultsShowMarkers && analysisB.taskReadResultsShowMarkers,
  proxyReturnedOwnLetters: analysisA.proxyReturnedExpected && analysisB.proxyReturnedExpected,
  noDuplicateOrCrossConsumption,
  sameModelAndVersion,
  limitsNotHit,
  supervisorResultValid:
    supervisorResult?.valid === true &&
    supervisorResult?.reason === 'two_employees_two_rounds_completed' &&
    supervisorResult?.employees?.length === 2,
  taskBindingsMatch: analysisA.bindingChecks.recipient &&
    analysisA.bindingChecks.taskMatch &&
    analysisB.bindingChecks.recipient &&
    analysisB.bindingChecks.taskMatch,
  perEmployeeReportsAndReceipts:
    analysisA.noThirdWorkReport &&
    analysisB.noThirdWorkReport &&
    analysisA.noExtraOutbox &&
    analysisB.noExtraOutbox,
};
const outcome = Object.values(primaryChecks).every(Boolean) ? 'pass' : 'not-pass';

const perEmployee = {};
for (const analysis of [analysisA, analysisB]) {
  const employee = analysis.employee;
  perEmployee[employee.key] = {
    employee: employee.alias,
    employeeKey: employee.key,
    workspace: path.relative(root, analysis.dir),
    sessionRef: analysis.sessionRef,
    markerSha256: Object.fromEntries(
      [1, 2].map((round) => [round, sha256(analysis.markers[round] ?? '')])
    ),
    rounds: [1, 2].map((round) => ({
      round,
      letterId: analysis.expectedLetters[round].letterId,
      material: analysis.expectedLetters[round].material,
      materialVersion: round,
      reportPath: `reports/report-00${round}.json`,
      receiptPath: `mailbox/outbox/receipt-00${round}.json`,
      reportChecks: analysis.reportChecks[round],
      receiptChecks: analysis.receiptChecks[round],
      expectedAnswerSha256: analysis.expectedAnswers[round]
        ? sha256(analysis.expectedAnswers[round])
        : null,
      reportSha256: sha256(
        JSON.stringify(analysis.reports[round] ?? {}, null, 0)
      ),
      receiptSha256: sha256(
        JSON.stringify(analysis.receipts[round] ?? {}, null, 0)
      ),
      letterSavedToReceiptVerifiedMs: analysis.roundSavedToReceipt[round],
      dshReceiveCallId: analysis.receiveCalls[round - 1]?.callId ?? null,
      proxyCallId: analysis.receiveCalls[round - 1]
        ? analysis.proxyEvents.find(
            (event) =>
              event.event === 'receive_call' && event.receiveIndex === round
          )?.callId ?? null
        : null,
      readCallId: analysis.roundTools[round].readTask.call?.callId ?? null,
      writeReportCallId:
        analysis.roundTools[round].writeReport.call?.callId ?? null,
      writeReceiptCallId:
        analysis.roundTools[round].writeReceipt.call?.callId ?? null,
    })),
    finish: {
      letterId: analysis.expectedLetters[3].letterId,
      decision: analysis.expectedLetters[3].decision,
      finishLetterCheck: analysis.finishLetterCheck,
      closeAckCheck: analysis.closeAckCheck,
      finishLetterSavedToCloseAckVerifiedMs: (() => {
        const finishSaved = supervisorEvents.find(
          (event) =>
            event.event === 'letter_saved' &&
            event.employee === employee.alias &&
            event.kind === 'finish'
        )?.savedAtEpoch;
        const closeAckAt = supervisorResult?.employees?.find(
          (item) => item.employee === employee.alias
        )?.finish?.closeAck?.closedAtEpoch;
        return Number.isFinite(finishSaved) && Number.isFinite(closeAckAt)
          ? closeAckAt - finishSaved
          : null;
      })(),
    },
    reportFiles: analysis.reportFiles,
    outboxFiles: analysis.outboxFiles,
    inboxFiles: analysis.inboxFiles,
    toolCallCount: analysis.toolTraceCount,
    toolTrace: analysis.toolTrace,
    markerLeakWithin: analysis.markerLeakWithin,
  };
}
const verification = {
  generatedAt: new Date().toISOString(),
  mode: 'real-rl004',
  outcome,
  taskId,
  supervisorId: runConfig.supervisorId,
  primaryChecks,
  employees: perEmployee,
  ordering: {
    initialWaitEvent: initialWaitEvent ?? null,
    aStillWaitingAfterBFirst: aStillWaitingEvent ?? null,
    bothWaitingForRound2: bothWaitingRound2Event ?? null,
    bStillWaitingAfterASecond: bStillWaitingEvent ?? null,
    bothWaitingForFinish: bothWaitingFinishEvent ?? null,
    firstRoundLetterSaveOrder:
      letterB1 && letterA1
        ? [letterB1.employee, letterA1.employee]
        : null,
    secondRoundLetterSaveOrder:
      letterA2 && letterB2
        ? [letterA2.employee, letterB2.employee]
        : null,
  },
  isolation: {
    testedScope:
      'application-level recipient/mailbox/Proxy routing and per-employee state files',
    osPermissionIsolation: 'not claimed; both employees run as the same OS user',
    notInferredFromCorrectDelivery: true,
  },
  limits: {
    clientTimeoutMs: trialResult.clientTimeoutMs,
    maxToolCalls: trialResult.maxToolCalls,
    maxReceiveCalls: trialResult.maxReceiveCalls,
    conditionTimeoutMs: trialResult.conditionTimeoutMs,
  },
  humanInterventions: {
    innerSessions: 0,
    outerAuthorizationSeparate: true,
  },
  limitations: [
    'Only DeepSeek Harness headless was validated; two isolated DSH_HOME sessions were launched concurrently.',
    'Each employee had its own application-level mailbox and Proxy; OS file-permission isolation was not tested or claimed.',
    'Four work reports are two rounds per employee; finish decisions are protocol control letters and are not counted as work reports.',
  ],
};

const timeline = [];
for (const event of launchEvents) {
  timeline.push({
    epochMs: event.epochMs,
    source: 'launcher',
    event: event.event,
    employee: event.employee ?? null,
    childPid: event.childPid ?? null,
    exitCode: event.exitCode ?? null,
  });
}
for (const event of supervisorEvents) {
  timeline.push({
    epochMs: event.epochMs,
    source: 'supervisor',
    event: event.event,
    employee: event.employee ?? null,
    employeeKey: event.employeeKey ?? null,
    kind: event.kind ?? null,
    round: event.round ?? null,
    letterId: event.letterId ?? null,
    waitStartEpoch: event.waitStartEpoch ?? null,
    savedAtEpoch: event.savedAtEpoch ?? null,
  });
}
for (const analysis of [analysisA, analysisB]) {
  for (const event of analysis.proxyEvents) {
    timeline.push({
      epochMs: event.epochMs,
      source: 'proxy',
      employee: analysis.employee.alias,
      event: event.event,
      receiveIndex: event.receiveIndex ?? null,
      letterId: event.returned?.letterId ?? event.letterId ?? null,
      reason: event.reason ?? null,
      waitedMs: event.waitedMs ?? null,
    });
  }
  for (const event of analysis.dshEvents) {
    timeline.push({
      epochMs: event.observedAtEpoch,
      source: 'dsh',
      employee: analysis.employee.alias,
      event: event.type,
      tool: event.tool ?? null,
      status: event.status ?? null,
      callId: event.callId ?? null,
      phase: event.phase ?? null,
      reason: event.reason ?? null,
    });
  }
}
timeline.sort((left, right) => left.epochMs - right.epochMs);
const trialStartedEpoch = runConfig.startedAtEpoch ?? timeline[0]?.epochMs ?? null;
for (const event of timeline) {
  if (trialStartedEpoch !== null) event.elapsedMsFromTrialStart = event.epochMs - trialStartedEpoch;
}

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
} catch {}
const environment = cleanDeep({
  generatedAt: new Date().toISOString(),
  os: { platform: os.platform(), release: os.release(), arch: os.arch() },
  node: process.version,
  dshElectronNode: electronNodeVersion,
  timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
  client: runConfig.client,
  supervisorId: runConfig.supervisorId,
  employees: runConfig.employees,
  taskId,
  limits: verification.limits,
  run: { startedAt: runConfig.startedAt, finishedAt: trialResult.finishedAt },
});

await fs.mkdir(outDir, { recursive: true });
await writeJson(path.join(outDir, 'verification.json'), verification);
await writeJson(path.join(outDir, 'environment.json'), environment);
await writeJsonl(path.join(outDir, 'timeline.jsonl'), timeline);
await writeText(
  path.join(outDir, 'launch-events.jsonl'),
  cleanText(launchEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
);
await writeText(
  path.join(outDir, 'supervisor-events.jsonl'),
  cleanText(supervisorEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
);
await writeJson(path.join(outDir, 'supervisor-result.json'), cleanDeep(supervisorResult ?? {}));
await writeJson(path.join(outDir, 'run-config.json'), cleanDeep(runConfig));
await writeJson(path.join(outDir, 'trial-result.json'), cleanDeep(trialResult));
for (const analysis of [analysisA, analysisB]) {
  const base = path.join(outDir, 'employees', analysis.employee.key);
  await writeText(path.join(base, 'prompt.txt'), cleanText(analysis.promptText));
  await writeText(
    path.join(base, 'dsh-mcp-overlay.yml'),
    cleanText(analysis.overlayText)
  );
  await writeText(path.join(base, 'task.v1.md'), cleanText(analysis.task1Text));
  await writeText(path.join(base, 'task.v2.md'), cleanText(analysis.task2Text));
  await writeText(
    path.join(base, 'decision-finish.md'),
    cleanText(analysis.finishText)
  );
  for (const seq of [1, 2, 3]) {
    await writeText(
      path.join(base, 'letters', `letter-00${seq}.json`),
      cleanText(
        await readIf(
          path.join(analysis.dir, 'mailbox', 'inbox', `letter-00${seq}.json`),
          ''
        )
      )
    );
  }
  for (const round of [1, 2]) {
    await writeText(
      path.join(base, 'reports', `report-00${round}.json`),
      cleanText(
        await readIf(
          path.join(analysis.dir, 'reports', `report-00${round}.json`),
          ''
        )
      )
    );
    await writeText(
      path.join(base, 'receipts', `receipt-00${round}.json`),
      cleanText(
        await readIf(
          path.join(analysis.dir, 'mailbox', 'outbox', `receipt-00${round}.json`),
          ''
        )
      )
    );
  }
  await writeText(
    path.join(base, 'receipts', 'close-ack.json'),
    cleanText(
      await readIf(
        path.join(analysis.dir, 'mailbox', 'outbox', 'close-ack.json'),
        ''
      )
    )
  );
  await writeJsonl(path.join(base, 'dsh-events.jsonl'), analysis.dshEvents);
  await writeText(
    path.join(base, 'proxy-events.jsonl'),
    cleanText(analysis.proxyEvents.map((event) => JSON.stringify(event)).join('\n') + '\n')
  );
  await writeJson(path.join(base, 'proxy-state.json'), cleanDeep(analysis.proxyState ?? {}));
  await writeJson(path.join(base, 'proxy-waiting.json'), cleanDeep(analysis.proxyWaiting ?? {}));
  await writeJson(path.join(base, 'task-bindings.json'), cleanDeep(analysis.bindings ?? {}));
  await writeText(
    path.join(base, 'dsh-stderr.txt'),
    cleanText(analysis.dshStderr).slice(0, 64 * 1024)
  );
}
const summary = [
  '# RL-004 evidence slice',
  '',
  `- Outcome: **${outcome}**`,
  `- Task: ${taskId}`,
  `- Employees: ${analysisA.employee.alias}, ${analysisB.employee.alias} (same model, two isolated DSH_HOME sessions)`,
  `- Supervisor: ${runConfig.supervisorId}`,
  `- Client spawns: ${clientSpawnEvents.map((event) => `${event.employee}@${event.epochMs}`).join(' / ')}`,
  `- Initial waits: A ${initialMap.a?.waitStartEpoch} / B ${initialMap.b?.waitStartEpoch}`,
  `- First round delivery order: B then A; second round: A then B`,
  `- Work reports: A 2, B 2; receipts: A 2, B 2; close acknowledgements: A 1, B 1`,
  `- Negative offline tests are separate in evidence/RL-004/r1/offline/`,
  '',
  'The two employees were started concurrently and both were waiting before marker/task creation. Routing is application-level recipient/mailbox/Proxy separation, not OS file-permission isolation.',
  '',
].join('\n');
await writeText(path.join(outDir, 'README.md'), summary);

console.log(
  JSON.stringify(
    {
      outDir,
      outcome,
      failedChecks: Object.entries(primaryChecks)
        .filter(([, value]) => !value)
        .map(([key]) => key),
      employees: [analysisA.employee.alias, analysisB.employee.alias],
      sessions: [analysisA.sessionRef, analysisB.sessionRef],
    },
    null,
    2
  )
);
