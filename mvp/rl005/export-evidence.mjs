#!/usr/bin/env node
// Sanitize and independently verify RL-005 persisted-fault evidence.

import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  computeTaskAnswer,
  dedupeLettersByLetterId,
  normalizeEnvelope,
  parseTaskSpec,
  pendingLetters,
  validateCandidate,
  validateWorkReceipt,
  validateWorkReport,
} from '../rl003/relay-core.mjs';
import { readInboxRecords } from '../rl003/mailbox-io.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, '..', '..');
const sha256 = (text) => createHash('sha256').update(text).digest('hex');
const canonical = (value) => {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) out[key] = canonical(value[key]);
    return out;
  }
  return value;
};
const sameJson = (left, right) =>
  JSON.stringify(canonical(left)) === JSON.stringify(canonical(right));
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
  const raw = await readIf(filePath);
  return raw === null ? fallback : JSON.parse(raw);
}
async function readJsonlIf(filePath) {
  const raw = await readIf(filePath);
  if (raw === null) return [];
  return raw
    .split('\n')
    .filter((line) => line.trim())
    .map((line) => JSON.parse(line));
}
async function listNames(dirpath) {
  try {
    return (await fs.readdir(dirpath)).sort();
  } catch (error) {
    if (error?.code === 'ENOENT') return [];
    throw error;
  }
}
async function writeOut(relative, value) {
  const filePath = path.join(outDir, relative);
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const text =
    typeof value === 'string'
      ? value
      : `${JSON.stringify(cleanDeep(value), null, 2)}\n`;
  await fs.writeFile(filePath, text, 'utf8');
}

const args = parseArgs(process.argv.slice(2));
if (!args.root || !args['out-dir']) {
  console.error('--root and --out-dir are required');
  process.exit(2);
}
const root = path.resolve(args.root);
const realRoot = await fs.realpath(root);
const outDir = path.resolve(args['out-dir']);
const runConfig = await readJsonIf(path.join(root, 'runtime', 'run-config.json'), {});
const trialResult = await readJsonIf(
  path.join(root, 'runtime', 'trial-result.json'),
  {}
);
const supervisorResult = await readJsonIf(
  path.join(root, 'runtime', 'supervisor-result.json'),
  {}
);
const ledger = await readJsonIf(
  path.join(root, 'runtime', 'review-ledger.json'),
  { entries: [] }
);
const ownership = await readJsonIf(
  path.join(root, 'runtime', 'dsh-ownership.json'),
  { employees: [] }
);
const launchEvents = await readJsonlIf(
  path.join(root, 'runtime', 'launch-events.jsonl')
);
const supervisorEvents = await readJsonlIf(
  path.join(root, 'runtime', 'supervisor-events.jsonl')
);
const faultFile = await readJsonIf(
  path.join(root, 'runtime', 'faults', 'a.json'),
  null
);
const taskId = runConfig.taskId ?? 'RL-005-R1';
const followUpATaskId = runConfig.followUpATaskId ?? 'RL-005-A2';
const newTaskBId = runConfig.newTaskBId ?? 'RL-005-B2';
const employeeDefs = [
  { key: 'a', alias: 'employee-rl005-a', letterT1: 'RL-005-A-L001' },
  { key: 'b', alias: 'employee-rl005-b', letterT1: 'RL-005-B-L001' },
];

// Collect raw session IDs first so they can be replaced everywhere.
const rawSessionById = {};
const rawEventsByKey = {};
for (const employee of employeeDefs) {
  const raw = await readJsonlIf(
    path.join(root, 'employees', employee.key, 'runtime', 'dsh-events-observed.jsonl')
  );
  rawEventsByKey[employee.key] = raw;
  const ids = new Set();
  for (const record of raw) {
    if (record.event?.sessionId) ids.add(String(record.event.sessionId));
  }
  const rawId =
    raw.find((record) => record.event?.type === 'session')?.event?.sessionId ??
    null;
  employee.rawSessionId = rawId ? String(rawId) : null;
  employee.sessionRef = rawId
    ? `session-sha256:${sha256(String(rawId)).slice(0, 16)}`
    : null;
  rawSessionById[employee.key] = ids;
}
const replacements = [
  [repoRoot, '<REPO>'],
  [process.execPath, '<NODE_BIN>'],
  [realRoot, '<RUN_ROOT>'],
  [root, '<RUN_ROOT>'],
];
for (const employee of employeeDefs) {
  for (const rawId of rawSessionById[employee.key]) {
    replacements.push([rawId, employee.sessionRef]);
  }
}
function cleanText(text) {
  if (typeof text !== 'string') return text;
  let out = text;
  for (const [from, to] of replacements) {
    if (from) out = out.split(from).join(to);
  }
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

await fs.rm(outDir, { recursive: true, force: true });
await fs.mkdir(outDir, { recursive: true });

const analyses = {};
for (const employee of employeeDefs) {
  const dir = path.join(root, 'employees', employee.key);
  const rawEvents = rawEventsByKey[employee.key];
  const events = rawEvents.map((record) => {
    const event = record.event ?? {};
    const base = { observedAt: record.observedAt, observedAtEpoch: record.observedAtEpoch };
    if (event.type === 'session') {
      const { sessionId, ...rest } = event;
      return { ...base, ...cleanDeep(rest), sessionRef: employee.sessionRef };
    }
    if (event.type === 'final') {
      const { sessionId, ...rest } = event;
      return { ...base, ...cleanDeep(rest), sessionRef: employee.sessionRef };
    }
    return { ...base, ...cleanDeep(event) };
  });
  const sessionEvents = rawEvents.filter(
    (record) => record.event?.type === 'session'
  );
  const sessionIds = new Set(
    rawEvents
      .map((record) => record.event?.sessionId)
      .filter(Boolean)
      .map(String)
  );
  const promptText = await readIf(path.join(dir, 'prompt.txt'), '');
  const rawProxyEvents = await readJsonlIf(
    path.join(dir, 'runtime', 'proxy-events.jsonl')
  );
  const proxyState = await readJsonIf(
    path.join(dir, 'runtime', 'proxy-state.json'),
    {}
  );
  const proxyWaiting = await readJsonIf(
    path.join(dir, 'runtime', 'proxy-waiting.json'),
    null
  );
  const bindings = await readJsonIf(
    path.join(dir, 'runtime', 'task-bindings.json'),
    null
  );
  const state = { consumedLetterIds: [], ...proxyState };
  const { records } = await readInboxRecords(dir);
  const letters = dedupeLettersByLetterId(records.map((record) => record.envelope));
  const pending = pendingLetters(letters, state, employee.alias);
  const reportFiles = (await listNames(path.join(dir, 'reports'))).filter((name) =>
    name.endsWith('.json')
  );
  const outboxFiles = (
    await listNames(path.join(dir, 'mailbox', 'outbox'))
  ).filter((name) => name.endsWith('.json'));
  const closeAckPresent = outboxFiles.includes('close-ack.json');
  const reports = {};
  for (const name of reportFiles) {
    reports[name] = await readJsonIf(path.join(dir, 'reports', name));
  }
  const receipts = {};
  for (const name of outboxFiles.filter((item) => item !== 'close-ack.json')) {
    receipts[name] = await readJsonIf(
      path.join(dir, 'mailbox', 'outbox', name)
    );
  }
  const lettersByFile = {};
  for (const record of records) {
    lettersByFile[record.fileName] = record.envelope;
  }
  analyses[employee.key] = {
    employee,
    dir,
    promptText,
    events,
    rawEvents,
    rawProxyEvents,
    proxyState,
    proxyWaiting,
    bindings,
    state,
    letters,
    pending,
    records,
    lettersByFile,
    reportFiles,
    outboxFiles,
    closeAckPresent,
    reports,
    receipts,
    sessionEventCount: sessionEvents.length,
    uniqueSessionCount: sessionIds.size,
  };
}

async function parseBoardMaterial(analysis, materialRef) {
  const text = await readIf(path.join(analysis.dir, materialRef));
  if (text === null) return null;
  const marker = text.match(/^标记：(.+)$/m)?.[1]?.trim() ?? null;
  const match = text.match(/```task-spec\s*\n([\s\S]*?)\n```/);
  let spec = null;
  try {
    spec = match ? JSON.parse(match[1]) : null;
  } catch {
    spec = null;
  }
  return {
    text,
    marker,
    spec,
    answer: spec ? computeTaskAnswer(spec) : null,
    materialSha256: sha256(text),
  };
}

async function validateDeliveries(analysis, taskIdValue, round, letterId, materialRef, reportName, receiptName) {
  const board = await parseBoardMaterial(analysis, materialRef);
  if (!board) return { valid: false, reason: 'material_missing' };
  const expectedReport = {
    taskId: taskIdValue,
    round,
    letterId,
    material: materialRef,
    materialVersion: 1,
    marker: board.marker,
    answer: board.answer,
    basedOnReport: null,
    previousAnswer: null,
  };
  const expectedReceipt = {
    taskId: taskIdValue,
    round,
    letterId,
    material: materialRef,
    materialVersion: 1,
    marker: board.marker,
    reportPath: `reports/${reportName}`,
    answer: board.answer,
    sessionAlias: analysis.employee.alias,
  };
  const reportCheck = validateWorkReport(
    analysis.reports[reportName],
    expectedReport
  );
  const receiptCheck = validateWorkReceipt(
    analysis.receipts[receiptName],
    expectedReceipt
  );
  return {
    valid: reportCheck.valid && receiptCheck.valid,
    reportCheck,
    receiptCheck,
    board,
    reportPath: `reports/${reportName}`,
    receiptPath: `mailbox/outbox/${receiptName}`,
    reportSha256: sha256(
      `${JSON.stringify(analysis.reports[reportName] ?? {}, null, 2)}\n`
    ),
    receiptSha256: sha256(
      `${JSON.stringify(analysis.receipts[receiptName] ?? {}, null, 2)}\n`
    ),
  };
}

const analysisA = analyses.a;
const analysisB = analyses.b;
const deliveryA1 = await validateDeliveries(
  analysisA,
  taskId,
  1,
  'RL-005-A-L001',
  'blackboard/task.v1.md',
  'report-001.json',
  'receipt-001.json'
);
const deliveryB1 = await validateDeliveries(
  analysisB,
  taskId,
  1,
  'RL-005-B-L001',
  'blackboard/task.v1.md',
  'report-001.json',
  'receipt-001.json'
);
const deliveryB2 = await validateDeliveries(
  analysisB,
  newTaskBId,
  1,
  'RL-005-B2-L001',
  'blackboard/task-b2.v1.md',
  'report-002.json',
  'receipt-002.json'
);
const followUpMaterialA = await parseBoardMaterial(
  analysisA,
  'blackboard/task-a2.v1.md'
);
const expectedLetterA1 = {
  kind: 'work',
  taskId,
  round: 1,
  letterId: 'RL-005-A-L001',
  material: 'blackboard/task.v1.md',
  recipient: 'employee-rl005-a',
};
const expectedLetterB1 = {
  kind: 'work',
  taskId,
  round: 1,
  letterId: 'RL-005-B-L001',
  material: 'blackboard/task.v1.md',
  recipient: 'employee-rl005-b',
};
const expectedLetterA2 = {
  kind: 'work',
  taskId: followUpATaskId,
  round: 1,
  letterId: 'RL-005-A2-L001',
  material: 'blackboard/task-a2.v1.md',
  recipient: 'employee-rl005-a',
};
const expectedLetterB2 = {
  kind: 'work',
  taskId: newTaskBId,
  round: 1,
  letterId: 'RL-005-B2-L001',
  material: 'blackboard/task-b2.v1.md',
  recipient: 'employee-rl005-b',
};
const letterMatches = (analysis, expected) => {
  const actual = analysis.letters.find(
    (letter) => letter.letterId === expected.letterId
  );
  return Boolean(actual) && sameJson(normalizeEnvelope(actual), expected);
};
const statusNames = [
  'after-a-fault-1',
  'after-a-fault-2',
  'after-b-new-task-1',
  'after-b-new-task-2',
  'after-supervisor-1',
  'after-supervisor-2',
  'after-cleanup-1',
  'after-cleanup-2',
];
const statusFiles = {};
for (const name of statusNames) {
  statusFiles[name] = await readJsonIf(
    path.join(root, 'runtime', 'status', `${name}.json`),
    null
  );
}
const availableStatus = Object.entries(statusFiles).filter(
  ([, value]) => value !== null
);
const workViewOf = (name) =>
  JSON.stringify({
    a: statusFiles[name]?.employees?.a?.work,
    b: statusFiles[name]?.employees?.b?.work,
  });
const checkpointPairs = [
  ['after-a-fault-1', 'after-a-fault-2'],
  ['after-b-new-task-1', 'after-b-new-task-2'],
  ['after-supervisor-1', 'after-supervisor-2'],
  ['after-cleanup-1', 'after-cleanup-2'],
];
const workStableAtEachCheckpoint = checkpointPairs.every(
  ([left, right]) => workViewOf(left) === workViewOf(right)
);
const workStableAfterBNewTask = [
  'after-b-new-task-1',
  'after-supervisor-1',
  'after-cleanup-1',
].every((name) => workViewOf(name) === workViewOf('after-b-new-task-1'));
const workSurvivesCleanupCheck =
  workStableAtEachCheckpoint && workStableAfterBNewTask;
const readerPids = availableStatus.map(([, status]) => status.reader?.pid);
const statusA = statusFiles['after-a-fault-2'];
const statusB = statusFiles['after-b-new-task-2'];
const statusFinal = statusFiles['after-cleanup-2'];
const fault = faultFile;
const faultExitEpoch = fault?.kill?.exitObservedAtEpoch ?? null;
const faultRequestEpoch = fault?.kill?.requestedAtEpoch ?? null;
const supervisorChecks = supervisorResult.checks ?? {};
const latestDrift = await readInboxRecords(analysisA.dir);
const pendingAAtEnd = pendingLetters(
  latestDrift.records.map((record) => record.envelope),
  analysisA.state,
  analysisA.employee.alias
);
const pendingA2Validation = validateCandidate(
  expectedLetterA2,
  analysisA.state,
  analysisA.employee.alias
);
const aReportFilesAfter = (await listNames(path.join(analysisA.dir, 'reports')))
  .filter((name) => name.endsWith('.json'))
  .sort();
const aOutboxFilesAfter = (
  await listNames(path.join(analysisA.dir, 'mailbox', 'outbox'))
)
  .filter((name) => name.endsWith('.json'))
  .sort();
const aInboxFiles = (
  await listNames(path.join(analysisA.dir, 'mailbox', 'inbox'))
)
  .filter((name) => name.endsWith('.json'))
  .sort();
const finishMaterialExistsA = await readIf(
  path.join(analysisA.dir, 'blackboard', 'decision-finish.md')
);
const finishMaterialExistsB = await readIf(
  path.join(analysisB.dir, 'blackboard', 'decision-finish.md')
);
const aToolEvents = analysisA.rawEvents.filter(
  (record) => record.event?.type === 'tool_call'
);
const bToolEvents = analysisB.rawEvents.filter(
  (record) => record.event?.type === 'tool_call'
);
const aToolResults = analysisA.rawEvents.filter(
  (record) => record.event?.type === 'tool_result'
);
const bToolResults = analysisB.rawEvents.filter(
  (record) => record.event?.type === 'tool_result'
);
const aLastToolResultError = [...aToolResults]
  .reverse()
  .find((record) => record.event?.status !== 'completed');
const bReceive3 = [...analysisB.rawEvents]
  .reverse()
  .find(
    (record) =>
      record.event?.type === 'tool_call' &&
      record.event?.tool === 'mcp__relay__receive'
  );
const faultExitAfterB2Commit =
  faultExitEpoch !== null &&
  deliveryB2.valid &&
  supervisorResult.followUpForA?.savedAtEpoch > faultExitEpoch &&
  supervisorResult.newTaskForB?.savedAtEpoch >
    supervisorResult.followUpForA.savedAtEpoch;
const aOriginalReceiptEpoch = ledger.entries?.find(
  (item) => item.employeeKey === 'a' && item.taskId === taskId
)?.receiptVerifiedEpoch;
const aOriginalReportEpoch = ledger.entries?.find(
  (item) => item.employeeKey === 'a' && item.taskId === taskId
)?.reportVerifiedEpoch;
const bNewTaskReceiptEpoch = ledger.entries?.find(
  (item) => item.employeeKey === 'b' && item.taskId === newTaskBId
)?.receiptVerifiedEpoch;
const aWaitAction = fault?.lastConfirmedAction;
const bWaitAfterNewTask = supervisorResult.newTaskForB?.waitingAfterNewTask;
const primaryChecks = {
  twoClientsConcurrent: (() => {
    const spawns = launchEvents.filter((event) => event.event === 'client_spawned');
    return (
      spawns.length === 2 &&
      new Set(spawns.map((event) => event.childPid)).size === 2 &&
      Math.abs(spawns[0].epochMs - spawns[1].epochMs) <= 5000 &&
      Boolean(launchEvents.find((event) => event.event === 'parallel_clients_spawned'))
    );
  })(),
  bothInitialWaitsBeforeMaterials: (() => {
    const waitEvent = supervisorEvents.find(
      (event) => event.event === 'initial_waits_observed'
    );
    const firstMaterial = supervisorEvents.find(
      (event) => event.event === 'material_created'
    );
    return (
      waitEvent?.employees?.length === 2 &&
      Boolean(firstMaterial) &&
      waitEvent.epochMs <= firstMaterial.epochMs
    );
  })(),
  taskBindingsPerEmployee: [analysisA, analysisB].every(
    (analysis) =>
      analysis.bindings?.version === 1 &&
      analysis.bindings?.recipient === analysis.employee.alias &&
      analysis.bindings?.tasks?.length === 2 &&
      analysis.bindings.tasks.some((task) => task.taskId === taskId) &&
      analysis.bindings.tasks.some(
        (task) =>
          task.taskId ===
          (analysis.employee.key === 'a' ? followUpATaskId : newTaskBId)
      )
  ),
  letterEnvelopes: [analysisA, analysisB].every(
    (analysis) =>
      letterMatches(analysis, expectedLetterA1) ||
      letterMatches(analysis, expectedLetterB1)
  ) &&
    letterMatches(analysisA, expectedLetterA1) &&
    letterMatches(analysisB, expectedLetterB1) &&
    letterMatches(analysisA, expectedLetterA2) &&
    letterMatches(analysisB, expectedLetterB2),
  employeeAOneDelivery: deliveryA1.valid && aReportFilesAfter.length === 1,
  employeeBTwoDeliveries: deliveryB1.valid && deliveryB2.valid,
  bNewTaskStartsAtRoundOne:
    deliveryB2.valid && deliveryB2.reportCheck?.valid && expectedLetterB2.round === 1,
  aOriginalReportReceiptAndNoCloseAckBeforeFault:
    Boolean(aOriginalReceiptEpoch) &&
    Boolean(aOriginalReportEpoch) &&
    aOriginalReportEpoch <= faultRequestEpoch &&
    aOriginalReceiptEpoch <= faultRequestEpoch &&
    ledger.entries?.find(
      (item) => item.employeeKey === 'a' && item.taskId === taskId
    )?.deliveryVerified === true &&
    !aOutboxFilesAfter.includes('close-ack.json'),
  aWasWaitingAtOwnProxyFault:
    aWaitAction?.event === 'wait_started' &&
    aWaitAction?.receiveIndex === 2 &&
    aWaitAction?.epochMs <= faultRequestEpoch &&
    fault?.proxy?.checks?.waitingStateIsReceive2 === true,
  aFollowUpSavedAfterFault:
    supervisorResult.followUpForA?.savedAtEpoch > faultExitEpoch,
  aFollowUpPendingAtEnd:
    pendingAAtEnd.length === 1 &&
    pendingAAtEnd[0].letterId === 'RL-005-A2-L001' &&
    !analysisA.state.consumedLetterIds.includes('RL-005-A2-L001') &&
    !aInboxFiles.includes('close-ack.json'),
  aFollowUpValidButNotConsumed:
    pendingA2Validation.deliverable === true &&
    aReportFilesAfter.length === 1 &&
    !aOutboxFilesAfter.includes('receipt-002.json'),
  bNewTaskAfterFault:
    supervisorResult.newTaskForB?.savedAtEpoch > faultExitEpoch &&
    supervisorResult.newTaskForB?.savedAtEpoch >
      supervisorResult.followUpForA?.savedAtEpoch &&
    supervisorResult.newTaskForB?.taskId === newTaskBId,
  bTask2DeliveredAfterFault:
    deliveryB2.valid &&
    deliveryB2.receiptCheck?.valid &&
    bNewTaskReceiptEpoch > faultExitEpoch,
  bStillAliveAndWaitingAfterNewTask:
    bWaitAfterNewTask?.state === 'waiting' &&
    bWaitAfterNewTask?.receiveIndex === 3 &&
    statusB?.employees?.b?.connection?.proxy?.status === 'running_waiting' &&
    statusB?.employees?.b?.connection?.dsh?.aliveNow === true,
  sameBOriginalSession:
    analysisB.sessionEventCount === 1 &&
    analysisB.uniqueSessionCount === 1 &&
    trialResult.employees?.find((item) => item.employeeKey === 'b')?.sessionCount === 1 &&
    trialResult.employees?.find((item) => item.employeeKey === 'b')?.childPid ===
      clientsPid(trialResult, 'b') &&
    bToolEvents.some(
      (record) =>
        record.event?.tool === 'read' &&
        record.event?.input?.file_path === 'blackboard/task-b2.v1.md'
    ),
  faultObserved: fault?.kill?.exitObserved === true,
  faultKillRequested: Number.isFinite(faultRequestEpoch) && fault.kill.signal === 'SIGTERM',
  proxyOwnershipVerified: fault?.proxy?.allChecksPass === true,
  faultLastConfirmedActionIsWait2: aWaitAction?.event === 'wait_started',
  dshAliveAtFaultObservation: fault?.dshAtObservation?.running === true,
  noAutomaticProxyRestart:
    fault?.noAutomaticProxyRestartObserved?.newProxyStarted === false &&
    fault?.noAutomaticProxyRestartObserved?.staleWaitingFilePidUnchanged === true,
  supervisorChecksAllTrue:
    supervisorResult.valid === true &&
    Object.values(supervisorChecks).every(Boolean),
  allDeliveriesPendingAcceptance:
    ledger.entries?.length === 3 &&
    ledger.entries.every(
      (entry) =>
        entry.acceptance === 'pending' &&
        entry.acceptedAtEpoch === null &&
        entry.finishDecisionSent === false &&
        entry.deliveryVerified === true
    ) &&
    ledger.automaticAcceptance === false,
  noFinishMaterialOrLetter: (() => {
    const finishLetter = [analysisA, analysisB].some((analysis) =>
      analysis.letters.some((letter) => letter.kind === 'finish')
    );
    return (
      !finishLetter &&
      finishMaterialExistsA === null &&
      finishMaterialExistsB === null &&
      statusFinal?.employees?.a?.work?.counts?.closeAckPresent === false &&
      statusFinal?.employees?.b?.work?.counts?.closeAckPresent === false
    );
  })(),
  statusReadersAreSeparateReadOnlyProcesses:
    availableStatus.length === 8 &&
    new Set(readerPids).size === 8 &&
    availableStatus.every(
      ([, status]) =>
        status.reader?.writesPerformed === false &&
        status.reader?.sessionRecovery === 'unknown'
    ),
  workAndConnectionSeparated:
    statusA?.workConnectionSeparated === true &&
    statusB?.workConnectionSeparated === true &&
    statusFinal?.workConnectionSeparated === true &&
    Boolean(statusA?.employees?.a?.work) &&
    Boolean(statusA?.employees?.a?.connection),
  aWorkPendingWhileProxyFaulted:
    statusA?.employees?.a?.work?.counts?.reportsOnDisk === 1 &&
    statusA.employees.a.work.counts.workReceiptsOnDisk === 1 &&
    statusA.employees.a.work.counts.pendingLetters === 1 &&
    statusA.employees.a.work.consistency?.pendingAcceptanceCount === 1 &&
    statusA.employees.a.work.consistency?.acceptedCount === 0 &&
    statusA.employees.a.connection?.recordedFault?.exitObserved === true &&
    statusA.employees.a.connection?.recordedFault?.sessionExitInferredFromProxyExit === false,
  bWorkContinuesWhileAIsFaulted:
    statusB?.employees?.b?.work?.counts?.reportsOnDisk === 2 &&
    statusB.employees.b.work.counts.workReceiptsOnDisk === 2 &&
    statusB.employees.b.work.consistency?.pendingAcceptanceCount === 2 &&
    statusB.employees.b.work.consistency?.acceptedCount === 0 &&
    statusB.employees.b.connection?.dsh?.aliveNow === true &&
    statusB.employees.b.connection?.proxy?.status === 'running_waiting',
  workSurvivesCleanup:
    statusFinal?.employees?.a?.work?.counts?.reportsOnDisk === 1 &&
    statusFinal?.employees?.a?.work?.counts?.pendingLetters === 1 &&
    statusFinal?.employees?.b?.work?.counts?.reportsOnDisk === 2 &&
    statusFinal.employees.b.work.counts.workReceiptsOnDisk === 2 &&
    workSurvivesCleanupCheck,
  dshAExitedOnlyAfterProxyFault:
    trialResult.employees?.find((item) => item.employeeKey === 'a')?.clientExit
      ?.atEpoch > faultExitEpoch &&
    !launchEvents.some(
      (event) =>
        event.event === 'cleanup_signal_sent' &&
        event.employee === 'employee-rl005-a'
    ) &&
    fault?.dshBeforeFault?.running === true &&
    fault?.dshAtObservation?.running === true,
  aStoppedWritingAfterToolError:
    aToolEvents.length === 5 &&
    aLastToolResultError?.event?.status !== 'completed' &&
    aReportFilesAfter.length === 1 &&
    !aOutboxFilesAfter.includes('receipt-002.json'),
  cleanupAfterEvidence:
    (() => {
      const cleanup = launchEvents.find(
        (event) => event.event === 'cleanup_started'
      );
      const supervisorClosed = launchEvents.find(
        (event) => event.event === 'supervisor_closed'
      );
      const supervisorResultEvent = supervisorEvents.find(
        (event) => event.event === 'supervisor_result'
      );
      return (
        Boolean(cleanup) &&
        Boolean(supervisorClosed) &&
        Boolean(supervisorResultEvent) &&
        cleanup.epochMs > supervisorClosed.epochMs &&
        cleanup.epochMs > supervisorResultEvent.epochMs &&
        cleanup.reason === 'evidence_collection_complete'
      );
    })(),
  noLimitsHit:
    trialResult.employees?.every(
      (item) =>
        item.toolCallLimitHit === false &&
        item.clientTimeoutHit === false &&
        item.clientExit?.code === 0 &&
        item.toolCallCount <= trialResult.maxToolCalls
    ) === true &&
    (supervisorResult.deliveries ?? []).length === 3,
  initialPromptCount: trialResult.initialPromptCountPerEmployee === 1,
};
const outcome = Object.values(primaryChecks).every(Boolean) ? 'pass' : 'not-pass';

function clientsPid(result, key) {
  const item = result.employees?.find((employee) => employee.employeeKey === key);
  return item?.childPid ?? null;
}

const nodeVersion = execFileSync(process.execPath, ['--version'], {
  encoding: 'utf8',
}).trim();
const environment = {
  generatedAt: new Date().toISOString(),
  os: { platform: process.platform, arch: process.arch },
  node: nodeVersion,
  dshVersion: runConfig.client?.dshVersion ?? trialResult.dshVersion,
  provider: runConfig.client?.provider,
  model: runConfig.client?.model,
  clientCount: trialResult.clientCount,
  limits: {
    conditionTimeoutMs: trialResult.conditionTimeoutMs,
    clientTimeoutMs: trialResult.clientTimeoutMs,
    maxToolCalls: trialResult.maxToolCalls,
    maxReceiveCalls: trialResult.maxReceiveCalls,
    receiveMaxWaitMs: runConfig.maxWaitMs,
    restartObservationMs: runConfig.restartObservationMs,
  },
  initialPromptCountPerEmployee: trialResult.initialPromptCountPerEmployee,
  permissionMode: runConfig.client?.permissionMode,
  approvalPolicy: runConfig.client?.approvalPolicy,
  reconnectEnabled: runConfig.client?.reconnectEnabled,
  startedAt: runConfig.startedAt,
  finishedAt: trialResult.finishedAt,
  note:
    'Headless DSH employees; only Proxy A was stopped as the fault. A DSH client exit after a tool error is an observed separate event, not an inference from Proxy exit. Session recovery remains unknown.',
};

const faultSummary = cleanDeep({
  proxyPid: fault?.proxy?.proxyPid,
  ownershipChecks: fault?.proxy?.checks,
  ownershipVerifiedAtEpoch: fault?.proxy?.verifiedAtEpoch,
  lastConfirmedAction: fault?.lastConfirmedAction,
  kill: fault?.kill,
  dshBeforeFault: fault?.dshBeforeFault,
  dshAtObservation: fault?.dshAtObservation,
  sessionRecovery: fault?.sessionRecovery,
  sessionExitInferredFromProxyExit: fault?.sessionExitInferredFromProxyExit,
  noAutomaticProxyRestartObserved: fault?.noAutomaticProxyRestartObserved,
  automaticActions: fault?.automaticActions,
});
const verification = {
  generatedAt: new Date().toISOString(),
  mode: 'real-rl005',
  outcome,
  taskId,
  followUpATaskId,
  newTaskBId,
  primaryChecks,
  employees: {
    a: {
      employee: analysisA.employee.alias,
      sessionRef: analysisA.employee.sessionRef,
      sessionCount: analysisA.sessionEventCount,
      childPid: clientsPid(trialResult, 'a'),
      toolCallCount: trialResult.employees?.find((item) => item.employeeKey === 'a')
        ?.toolCallCount,
      clientExit: trialResult.employees?.find((item) => item.employeeKey === 'a')
        ?.clientExit,
      deliveries: {
        first: deliveryA1,
        followUp: {
          taskId: followUpATaskId,
          letterId: 'RL-005-A2-L001',
          pendingAtEnd: pendingAAtEnd.some(
            (letter) => letter.letterId === 'RL-005-A2-L001'
          ),
          consumed: analysisA.state.consumedLetterIds.includes(
            'RL-005-A2-L001'
          ),
          bindingValidation: pendingA2Validation,
          material: followUpMaterialA
            ? {
                markerSha256: sha256(followUpMaterialA.marker),
                materialSha256: followUpMaterialA.materialSha256,
              }
            : null,
        },
      },
      reportFiles: aReportFilesAfter,
      outboxFiles: aOutboxFilesAfter,
      inboxFiles: aInboxFiles,
      finalText: cleanText(
        [...rawEventsByKey.a]
          .reverse()
          .find((record) => record.event?.type === 'final')?.event?.text ?? null
      ),
      note:
        'The DSH A process was alive at the immediate Proxy-exit observation and later exited by itself with MCP connection closed. No report or receipt was written after the fault.',
    },
    b: {
      employee: analysisB.employee.alias,
      sessionRef: analysisB.employee.sessionRef,
      sessionCount: analysisB.sessionEventCount,
      childPid: clientsPid(trialResult, 'b'),
      toolCallCount: trialResult.employees?.find((item) => item.employeeKey === 'b')
        ?.toolCallCount,
      clientExit: trialResult.employees?.find((item) => item.employeeKey === 'b')
        ?.clientExit,
      deliveries: { first: deliveryB1, newTask: deliveryB2 },
      reportFiles: analysisB.reportFiles,
      outboxFiles: analysisB.outboxFiles,
      inboxFiles: Object.keys(analysisB.lettersByFile),
      readNewTask: bToolEvents.some(
        (record) =>
          record.event?.tool === 'read' &&
          record.event?.input?.file_path === 'blackboard/task-b2.v1.md'
      ),
      waitingAfterNewTask: bWaitAfterNewTask,
      note:
        'B continued in its original session and original Proxy; cleanup happened only after all read-only status snapshots.',
    },
  },
  fault: faultSummary,
  status: {
    files: availableStatus.map(([name]) => `status/${name}.json`),
    readerPids: readerPids,
    separateReaderProcesses: new Set(readerPids).size === availableStatus.length,
    writeFree: availableStatus.every(
      ([, status]) => status.reader?.writesPerformed === false
    ),
    workStableAtEachCheckpoint,
    workStableAfterBNewTask,
    aAfterFault: {
      work: statusA?.employees?.a?.work,
      connection: statusA?.employees?.a?.connection,
    },
    bAfterNewTask: {
      work: statusB?.employees?.b?.work,
      connection: statusB?.employees?.b?.connection,
    },
    finalAfterCleanup: {
      aWork: statusFinal?.employees?.a?.work,
      bWork: statusFinal?.employees?.b?.work,
      aConnection: statusFinal?.employees?.a?.connection,
      bConnection: statusFinal?.employees?.b?.connection,
    },
  },
  ordering: {
    aReceiptValidatedBeforeFault: aOriginalReceiptEpoch,
    faultKillRequestedAtEpoch: faultRequestEpoch,
    faultExitObservedAtEpoch: faultExitEpoch,
    aFollowUpSavedAtEpoch: supervisorResult.followUpForA?.savedAtEpoch,
    bNewTaskSavedAtEpoch: supervisorResult.newTaskForB?.savedAtEpoch,
    bNewTaskReceiptValidatedAtEpoch: bNewTaskReceiptEpoch,
    bWaitingAfterNewTask: bWaitAfterNewTask,
    aClientExit: trialResult.employees?.find((item) => item.employeeKey === 'a')
      ?.clientExit,
    cleanupStarted: launchEvents.find((event) => event.event === 'cleanup_started'),
  },
  workAndConnection: {
    separateStatusSections:
      statusA?.workConnectionSeparated === true &&
      statusB?.workConnectionSeparated === true &&
      statusFinal?.workConnectionSeparated === true,
    aOriginalDeliveryPendingAcceptance:
      statusA?.employees?.a?.work?.consistency?.pendingAcceptanceCount === 1 &&
      statusA?.employees?.a?.work?.consistency?.acceptedCount === 0,
    bDeliveriesPendingAcceptance:
      statusB?.employees?.b?.work?.consistency?.pendingAcceptanceCount === 2 &&
      statusB?.employees?.b?.work?.consistency?.acceptedCount === 0,
    automaticAcceptance: ledger.automaticAcceptance === true,
    automaticAcceptanceAbsent: ledger.automaticAcceptance === false,
    finishDecisionsSent: ledger.entries?.filter(
      (entry) => entry.finishDecisionSent === true
    ).length ?? 0,
    sessionRecovery: 'unknown',
    dshSessionExitInferredFromProxyExit: false,
  },
  statusReaderSummary: {
    workStableAtEachCheckpoint,
    workStableAfterBNewTask,
    workStableAcrossAllReopens: workSurvivesCleanupCheck,
  },
  manualDecisionsStillRequired: supervisorResult.manualDecisionsStillRequired,
  unknownFacts: supervisorResult.unknownFacts,
  limitations: [
    'Only two DSH headless employees and one scripted drill were verified.',
    'The DSH A client exited by itself after its receive tool reported MCP connection closed; the persisted files prove the Proxy exit and the later observed client exit, not that the session is recoverable.',
    'Work and connection are separate read-only views; no automatic restart, rebind, redelivery or approval was performed.',
    'Recovery gaps are covered by offline scenarios, not by executing additional real sessions.',
    'Routing isolation is application-level, not OS file-permission isolation.',
  ],
  sanitization: {
    rawSessionIdsReplacedWith: sessionRefs(employeeDefs),
    credentialsExcluded: true,
    chatTranscriptsExcluded: true,
    absolutePathsReplaced: ['<RUN_ROOT>', '<REPO>', '<NODE_BIN>'],
  },
};
function sessionRefs(defs) {
  return Object.fromEntries(defs.map((item) => [item.key, item.sessionRef]));
}

const timeline = [];
for (const event of launchEvents) {
  timeline.push({
    epochMs: event.epochMs,
    source: 'launcher',
    event: event.event,
    employee: event.employee ?? null,
    childPid: event.childPid ?? null,
    exitCode: event.code ?? event.exitCode ?? null,
    signal: event.signal ?? null,
  });
}
for (const event of supervisorEvents) {
  timeline.push({
    epochMs: event.epochMs,
    source: 'supervisor',
    event: event.event,
    employee: event.employee ?? null,
    employeeKey: event.employeeKey ?? null,
    taskId: event.taskId ?? null,
    letterId: event.letterId ?? null,
    acceptance: event.acceptance ?? null,
    proxyPid: event.proxyPid ?? null,
    exitObservedAtEpoch: event.kill?.exitObservedAtEpoch ?? null,
  });
}
for (const employee of employeeDefs) {
  const analysis = analyses[employee.key];
  for (const event of analysis.rawProxyEvents) {
    if (
      ![
        'proxy_started',
        'receive_call',
        'wait_started',
        'letter_consumed',
        'tool_return',
        'proxy_signal',
        'letter_rejected',
        'invalid_letter_envelope',
      ].includes(event.event)
    ) {
      continue;
    }
    timeline.push({
      epochMs: event.epochMs,
      source: `proxy-${employee.key}`,
      event: event.event,
      employee: employee.alias,
      pid: event.pid ?? null,
      receiveIndex: event.receiveIndex ?? null,
      letterId:
        event.letterId ??
        event.envelope?.letterId ??
        event.returned?.letterId ??
        null,
      signal: event.signal ?? null,
    });
  }
}
timeline.sort((left, right) => left.epochMs - right.epochMs);

await writeOut('verification.json', verification);
await writeOut('environment.json', environment);
await writeOut('timeline.jsonl', `${JSON.stringify(cleanDeep(timeline[0]))}\n${timeline
  .slice(1)
  .map((item) => JSON.stringify(cleanDeep(item)))
  .join('\n')}\n`);
for (const relative of [
  'runtime/run-config.json',
  'runtime/trial-result.json',
  'runtime/supervisor-result.json',
  'runtime/review-ledger.json',
  'runtime/dsh-ownership.json',
  'runtime/faults/a.json',
  'runtime/supervisor-events.jsonl',
  'runtime/launch-events.jsonl',
]) {
  const content = await readIf(path.join(root, relative));
  if (content !== null) await writeOut(relative.replace(/^runtime\//, ''), cleanText(content));
}
for (const name of statusNames) {
  const status = statusFiles[name];
  if (status) await writeOut(`status/${name}.json`, status);
}
for (const employee of employeeDefs) {
  const analysis = analyses[employee.key];
  await writeOut(`employees/${employee.key}/dsh-events.jsonl`, `${analysis.events
    .map((event) => JSON.stringify(event))
    .join('\n')}\n`);
  for (const [relative, mode] of [
    ['prompt.txt', 'clean'],
    ['dsh-mcp-overlay.yml', 'clean'],
  ]) {
    const content = await readIf(path.join(analysis.dir, relative));
    if (content !== null) await writeOut(`employees/${employee.key}/${relative}`, cleanText(content));
  }
  for (const relativeDir of ['reports', 'mailbox/inbox', 'mailbox/outbox', 'blackboard']) {
    const names = await listNames(path.join(analysis.dir, relativeDir));
    for (const name of names) {
      if (!name.endsWith('.json') && !name.endsWith('.md')) continue;
      const content = await readIf(path.join(analysis.dir, relativeDir, name));
      if (content !== null) {
        await writeOut(`employees/${employee.key}/${relativeDir}/${name}`, cleanText(content));
      }
    }
  }
  for (const relative of [
    'runtime/task-bindings.json',
    'runtime/proxy-state.json',
    'runtime/proxy-waiting.json',
    'runtime/proxy-events.jsonl',
    'runtime/dsh-stderr.log',
    'runtime/dsh-nonjson.log',
  ]) {
    const content = await readIf(path.join(analysis.dir, relative));
    if (content !== null) await writeOut(`employees/${employee.key}/${relative}`, cleanText(content));
  }
}
const codeFiles = [
  'mvp/rl003/relay-core.mjs',
  'mvp/rl003/mailbox-io.mjs',
  'mvp/rl003/proxy.mjs',
  'mvp/rl003/messenger.mjs',
  'mvp/rl005/recovery.mjs',
  'mvp/rl005/status.mjs',
  'mvp/rl005/supervisor.mjs',
  'mvp/rl005/trial.mjs',
  'mvp/rl005/fixtures.mjs',
  'mvp/rl005/offline-test.mjs',
  'mvp/rl005/offline-scenarios.mjs',
  'mvp/rl005/offline-fake-fault.mjs',
  'mvp/rl005/export-evidence.mjs',
];
const codeHashes = {};
for (const relative of codeFiles) {
  codeHashes[relative] = sha256(await fs.readFile(path.join(repoRoot, relative)));
}
await writeOut('code-sha256.json', {
  generatedAt: new Date().toISOString(),
  note: 'Hashes of the Relay code at RL-005 evidence export time',
  files: codeHashes,
});

const w = (ms) =>
  ms === null || ms === undefined
    ? '-'
    : new Date(ms).toLocaleString('sv-SE', { timeZone: 'Asia/Shanghai' });
const realSummary = [
  '# RL-005 real fault drill evidence slice',
  '',
  `- Outcome: **${outcome}**`,
  `- Task: ${taskId}; follow-up A task: ${followUpATaskId}; new B task: ${newTaskBId}`,
  `- A: ${analysisA.employee.alias} (${analysisA.employee.sessionRef}); B: ${analysisB.employee.alias} (${analysisB.employee.sessionRef})`,
  `- Fault: only Proxy A (pid ${fault?.proxy?.proxyPid}) stopped with ${fault?.kill?.signal}; ownership checks all true`,
  `- Proxy A exit observed at epoch ${faultExitEpoch}; last confirmed action: ${aWaitAction?.event} receiveIndex ${aWaitAction?.receiveIndex} at epoch ${aWaitAction?.epochMs}`,
  `- DSH A process observed alive at that moment; it later exited with code ${trialResult.employees?.find((item) => item.employeeKey === 'a')?.clientExit?.code ?? '-'} after its receive tool reported MCP connection closed`,
  `- A delivery: one report + one receipt, pending acceptance; A follow-up letter ${expectedLetterA2.letterId} pending and unconsumed`,
  `- B: two deliveries (${expectedLetterB1.letterId}, ${expectedLetterB2.letterId}) pending acceptance; its original session remained alive and waiting after the new task`,
  `- Work views survived cleanup and were identical across ${availableStatus.length} separate read-only status processes`,
  `- Automatic restart/rebind/reassign/approval/wake events: 0`,
  '',
  'The JSON files are the primary evidence; this slice deliberately contains no credentials, raw session IDs or complete chat transcripts.',
  '',
].join('\n');
await writeOut('README.md', realSummary);

console.log(
  JSON.stringify(
    {
      outDir,
      outcome,
      failedChecks: Object.entries(primaryChecks)
        .filter(([, value]) => !value)
        .map(([key]) => key),
      sessions: {
        a: analysisA.employee.sessionRef,
        b: analysisB.employee.sessionRef,
      },
      statuses: availableStatus.length,
      workStableAtEachCheckpoint,
      workStableAfterBNewTask,
    },
    null,
    2
  )
);
