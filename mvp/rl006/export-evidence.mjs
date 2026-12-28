#!/usr/bin/env node
// Sanitize and independently check the RL-006 real DSH pilot evidence.
// It copies only the temp run runtime into evidence/RL-006/r1/run; the pilot
// board itself already lives in evidence/RL-006/r1/pilot and is not rewritten.

import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  LETTER_IDS,
  PILOT_RECIPIENT,
  PILOT_TASK_ID,
  SCRIPTED_DECISION,
} from './config.mjs';
import {
  REQUIRED_REFS,
  checkDraftCard,
  checkRevisionCard,
  validateCloseAck,
  validateReceipt,
} from './rules.mjs';
import {
  pilotPendingLetters,
  readPilotLetters,
  readProxyState,
} from './messenger.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, '..', '..');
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
const args = parseArgs(process.argv.slice(2));
if (!args.pilot || !args['run-dir'] || !args['out-dir']) {
  console.error('--pilot, --run-dir and --out-dir are required');
  process.exit(2);
}
const pilot = path.resolve(args.pilot);
const runDir = path.resolve(args['run-dir']);
const outDir = path.resolve(args['out-dir']);
const realPilot = await fs.realpath(pilot);
const realRun = await fs.realpath(runDir);
const rawDsh = await readJsonlIf(
  path.join(runDir, 'observed', 'dsh-events-observed.jsonl')
);
const sessionEvent = rawDsh.find((record) => record.event?.type === 'session');
const rawSessionId = sessionEvent?.event?.sessionId
  ? String(sessionEvent.event.sessionId)
  : null;
const sessionRef = rawSessionId
  ? `session-sha256:${sha256(rawSessionId).slice(0, 16)}`
  : null;
const replacements = [
  [repoRoot, '<REPO>'],
  [process.execPath, '<NODE_BIN>'],
  [realPilot, '<PILOT>'],
  [pilot, '<PILOT>'],
  [realRun, '<RUN_ROOT>'],
  [runDir, '<RUN_ROOT>'],
];
if (rawSessionId) replacements.push([rawSessionId, sessionRef]);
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
async function writeOut(relative, value) {
  const filePath = path.join(outDir, relative);
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const text =
    typeof value === 'string'
      ? value
      : `${JSON.stringify(cleanDeep(value), null, 2)}\n`;
  await fs.writeFile(filePath, text, 'utf8');
}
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

const runConfig = await readJsonIf(path.join(runDir, 'runtime', 'run-config.json'), {});
const trialResult = await readJsonIf(
  path.join(runDir, 'runtime', 'trial-result.json'),
  {}
);
const supervisorResult = await readJsonIf(
  path.join(runDir, 'runtime', 'supervisor-result.json'),
  {}
);
const supervisorEvents = await readJsonlIf(
  path.join(runDir, 'runtime', 'supervisor-events.jsonl')
);
const launchEvents = await readJsonlIf(
  path.join(runDir, 'runtime', 'launch-events.jsonl')
);
const prepareResult = await readJsonIf(
  path.join(runDir, 'runtime', 'prepare-result.json'),
  {}
);
const statusAfter = await readJsonIf(
  path.join(runDir, 'runtime', 'status-after.json'),
  null
);
const lettersAfter = await readJsonIf(
  path.join(runDir, 'runtime', 'letters-after.json'),
  null
);
const treeBefore = await readJsonIf(
  path.join(runDir, 'runtime', 'pilot-tree-before.json'),
  null
);
const treeAfter = await readJsonIf(
  path.join(runDir, 'runtime', 'pilot-tree-after.json'),
  null
);
const formalCheck = await readJsonIf(
  path.join(runDir, 'runtime', 'formal-board-check.json'),
  null
);
const proxyRuntimeDir = path.join(runDir, 'proxy-runtime');
const proxyState = await readProxyState(proxyRuntimeDir);
const proxyEvents = await readJsonlIf(path.join(proxyRuntimeDir, 'proxy-events.jsonl'));
const proxyWaiting = await readJsonIf(
  path.join(proxyRuntimeDir, 'proxy-waiting.json'),
  null
);
const bindings = await readJsonIf(
  path.join(proxyRuntimeDir, 'task-bindings.json'),
  null
);
const promptText = await readIf(path.join(runDir, 'prompt.txt'), '');
const { letters: pilotLetters, invalid: invalidLetters } = await readPilotLetters(pilot);
const pendingAtEnd = await pilotPendingLetters(pilot, proxyRuntimeDir, PILOT_RECIPIENT);
const taskText = await readIf(path.join(pilot, 'task.md'), '');
const reportV1 = await readIf(path.join(pilot, 'report.md'), '');
const reportV2 = await readIf(path.join(pilot, 'report-v2.md'), '');
const reviewV1 = await readIf(path.join(pilot, 'review-v1.md'), '');
const reviewFinal = await readIf(path.join(pilot, 'review.md'), '');
const receipt1 = await readJsonIf(
  path.join(pilot, 'outbox', 'receipt-001.json'),
  null
);
const receipt2 = await readJsonIf(
  path.join(pilot, 'outbox', 'receipt-002.json'),
  null
);
const closeAck = await readJsonIf(
  path.join(pilot, 'outbox', 'close-ack.json'),
  null
);
const messengerLog = await readJsonlIf(path.join(pilot, 'messenger-log.jsonl'));
const decisionsLog = await readJsonlIf(path.join(pilot, 'decisions-log.jsonl'));
const outboxFiles = (await fs.readdir(path.join(pilot, 'outbox'))).sort();
const reportNames = (await fs.readdir(pilot))
  .filter((name) => /^report.*\.md$/.test(name))
  .sort();
const pilotFiles = (await fs.readdir(pilot)).sort();
const boardNote = await readIf(path.join(pilot, 'board-note.md'), '');

const draftRule = checkDraftCard(reportV1);
const revisionRule = checkRevisionCard(reportV2);
const expectedReceipt1 = {
  taskId: PILOT_TASK_ID,
  round: 1,
  letterId: LETTER_IDS.initial,
  material: 'task.md',
  reportPath: 'report.md',
  sessionAlias: PILOT_RECIPIENT,
};
const expectedReceipt2 = {
  taskId: PILOT_TASK_ID,
  round: 2,
  letterId: LETTER_IDS.revision,
  material: 'review-v1.md',
  reportPath: 'report-v2.md',
  sessionAlias: PILOT_RECIPIENT,
};
const expectedCloseAck = {
  taskId: PILOT_TASK_ID,
  round: 2,
  letterId: LETTER_IDS.finish,
  material: 'review.md',
  decision: SCRIPTED_DECISION,
  sessionAlias: PILOT_RECIPIENT,
};
const receipt1Check = validateReceipt(receipt1, expectedReceipt1);
const receipt2Check = validateReceipt(receipt2, expectedReceipt2);
const closeAckCheck = validateCloseAck(closeAck, expectedCloseAck);
const expectedLetterEnvelopes = [
  {
    kind: 'work',
    taskId: PILOT_TASK_ID,
    round: 1,
    letterId: LETTER_IDS.initial,
    material: 'task.md',
    recipient: PILOT_RECIPIENT,
  },
  {
    kind: 'work',
    taskId: PILOT_TASK_ID,
    round: 2,
    letterId: LETTER_IDS.revision,
    material: 'review-v1.md',
    recipient: PILOT_RECIPIENT,
  },
  {
    kind: 'finish',
    taskId: PILOT_TASK_ID,
    round: 2,
    letterId: LETTER_IDS.finish,
    material: 'review.md',
    recipient: PILOT_RECIPIENT,
    decision: SCRIPTED_DECISION,
  },
];
const lettersById = new Map(
  pilotLetters.map((record) => [record.envelope.letterId, record])
);
const lettersMatch = expectedLetterEnvelopes.every((expected) => {
  const actual = lettersById.get(expected.letterId)?.envelope;
  return actual && sameJson(actual, expected);
});
const toolCalls = rawDsh.filter((record) => record.event?.type === 'tool_call');
const receiveToolCalls = toolCalls.filter(
  (record) => record.event?.tool === 'mcp__relay__receive'
);
const turnStarts = rawDsh.filter(
  (record) => record.event?.type === 'status' && record.event?.phase === 'turn_start'
);
const finalEvent = [...rawDsh]
  .reverse()
  .find((record) => record.event?.type === 'final');
const probe = supervisorResult.boardProbe ?? {};
const probeToolCallsInside = toolCalls.filter(
  (record) =>
    record.observedAtEpoch >= probe.startedAtEpoch &&
    record.observedAtEpoch <= probe.endedAtEpoch
);
const toolCallsBeforeProbe = toolCalls.filter(
  (record) => record.observedAtEpoch < probe.startedAtEpoch
).length;
const toolCallsAfterProbe = toolCalls.filter(
  (record) => record.observedAtEpoch > probe.endedAtEpoch
).length;
const toolCallsThroughProbeEnd = toolCalls.filter(
  (record) => record.observedAtEpoch <= probe.endedAtEpoch
).length;
const receipt2WriteCall = toolCalls.find(
  (record) =>
    record.event?.tool === 'write' &&
    record.event?.input?.file_path === 'outbox/receipt-002.json'
);
const finishLetterSavedEpoch = supervisorEvents.find(
  (event) =>
    event.event === 'letter_saved' && event.letterId === LETTER_IDS.finish
)?.savedAtEpoch;
const employeeWaitingAfterV2Evidence = {
  receipt2WriteAtEpoch: receipt2WriteCall?.observedAtEpoch ?? null,
  thirdReceiveCallAtEpoch: receiveToolCalls[2]?.observedAtEpoch ?? null,
  finishLetterSavedAtEpoch: finishLetterSavedEpoch ?? null,
  waitedAfterReceipt2:
    Boolean(receipt2WriteCall) &&
    Boolean(receiveToolCalls[2]) &&
    receipt2WriteCall.observedAtEpoch < receiveToolCalls[2].observedAtEpoch,
  waitedBeforeFinishLetter:
    Boolean(receiveToolCalls[2]) &&
    Boolean(finishLetterSavedEpoch) &&
    receiveToolCalls[2].observedAtEpoch < finishLetterSavedEpoch,
};
const dshEvents = rawDsh.map((record) => {
  const base = { observedAt: record.observedAt, observedAtEpoch: record.observedAtEpoch };
  const event = record.event ?? {};
  if (event.type === 'session' || event.type === 'final') {
    const { sessionId, ...rest } = event;
    return { ...base, ...cleanDeep(rest), sessionRef };
  }
  return { ...base, ...cleanDeep(event) };
});
const refs = {};
for (const ref of REQUIRED_REFS) refs[ref] = await readIf(path.join(pilot, ref));
const b2Report = await readJsonIf(
  path.join(pilot, 'evidence/refs/RL-005-B2-report.json'),
  null
);
const b2Receipt = await readJsonIf(
  path.join(pilot, 'evidence/refs/RL-005-B2-receipt.json'),
  null
);
const statusBRef = await readJsonIf(
  path.join(pilot, 'evidence/refs/RL-005-status-after-b-new-task.json'),
  null
);
const statusARef = await readJsonIf(
  path.join(pilot, 'evidence/refs/RL-005-status-after-a-fault.json'),
  null
);
const faultRef = await readJsonIf(
  path.join(pilot, 'evidence/refs/RL-005-fault-a.json'),
  null
);
const rl4VerificationRef = await readJsonIf(
  path.join(pilot, 'evidence/refs/RL-004-verification-excerpt.json'),
  null
);
const rl5VerificationRef = await readJsonIf(
  path.join(pilot, 'evidence/refs/RL-005-verification-excerpt.json'),
  null
);
const recoveryRef = await readIf(
  path.join(pilot, 'evidence/refs/RL-005-recovery-scenarios.md'),
  ''
);
const citedPilotPaths = [
  ...new Set(
    [...reportV2.matchAll(/`(evidence\/[^`]+)`/g)].map((match) => match[1])
  ),
].sort();
const citedPathChecks = {};
for (const relative of citedPilotPaths) {
  const resolved = path.resolve(pilot, relative);
  const inside = resolved.startsWith(`${pilot}${path.sep}`);
  citedPathChecks[relative] =
    inside && (await readIf(resolved)) !== null;
}
const citationFacts = {
  refsExist: Object.values(refs).every((value) => value !== null),
  rl004VerificationPass:
    rl4VerificationRef?.outcome === 'pass' &&
    rl4VerificationRef?.primaryChecks?.sameTaskIdAndRounds === true &&
    rl4VerificationRef?.primaryChecks?.eachEmployeeTwoRounds === true,
  rl005VerificationPass: rl5VerificationRef?.outcome === 'pass',
  aFaultExitObserved:
    faultRef?.kill?.exitObserved === true &&
    faultRef?.lastConfirmedAction?.event === 'wait_started' &&
    faultRef?.lastConfirmedAction?.receiveIndex === 2 &&
    faultRef?.dshAtObservation?.running === true &&
    faultRef?.noAutomaticProxyRestartObserved?.newProxyStarted === false,
  aWorkStillPending:
    statusARef?.employees?.a?.work?.counts?.reportsOnDisk === 1 &&
    statusARef?.employees?.a?.work?.counts?.workReceiptsOnDisk === 1 &&
    statusARef?.employees?.a?.work?.counts?.pendingLetters === 1 &&
    statusARef?.employees?.a?.work?.consistency?.acceptedCount === 0 &&
    statusARef?.employees?.a?.connection?.recordedFault?.sessionExitInferredFromProxyExit ===
      false,
  bStillWorked:
    statusBRef?.employees?.b?.work?.counts?.reportsOnDisk === 2 &&
    statusBRef?.employees?.b?.work?.counts?.workReceiptsOnDisk === 2 &&
    statusBRef?.employees?.b?.work?.consistency?.pendingAcceptanceCount === 2 &&
    statusBRef?.employees?.b?.connection?.proxy?.status === 'running_waiting' &&
    statusBRef?.employees?.b?.connection?.dsh?.aliveNow === true,
  bReportCitesNewTask:
    b2Report?.taskId === 'RL-005-B2' &&
    b2Report?.round === 1 &&
    b2Report?.letterId === 'RL-005-B2-L001',
  bReceiptCitesNewTask:
    b2Receipt?.taskId === 'RL-005-B2' &&
    b2Receipt?.reportPath === 'reports/report-002.json',
  recoveryScenariosPresent:
    recoveryRef.includes('提交重试') &&
    recoveryRef.includes('交付写入与通知保存之间中断') &&
    recoveryRef.includes('取信后未确认') &&
    recoveryRef.includes('员工从未进入等待') &&
    recoveryRef.includes('自动动作：无'),
  allCitedPilotPathsExist:
    citedPilotPaths.length > 0 &&
    Object.values(citedPathChecks).every(Boolean),
};
const reviewDisclaimerPresent =
  reviewV1.includes('脚本演练') &&
  reviewV1.includes('不是老墨/院长的真实验收') &&
  reviewFinal.includes('脚本演练') &&
  reviewFinal.includes('不是老墨/院长的真实验收');
const scriptedLogsOnly = {
  messengerAllScripted:
    messengerLog.length === 3 &&
    messengerLog.every((entry) => String(entry.sender).startsWith('scripted-trial-supervisor')),
  decisionsAllScripted:
    decisionsLog.length === 2 &&
    decisionsLog.every(
      (entry) =>
        entry.scriptedRehearsal === true &&
        entry.realSuperiorAcceptance === false &&
        String(entry.actor).startsWith('scripted-trial-supervisor')
    ),
  noHumanMessages: !messengerLog.some((entry) =>
    String(entry.sender).startsWith('human:')
  ),
};
const promptEvents = launchEvents.filter(
  (event) => event.event === 'initial_prompt_sent'
);
const sessionEvents = rawDsh.filter((record) => record.event?.type === 'session');
const primaryChecks = {
  oneRealDshClient: trialResult.mode === 'real-rl006' &&
    trialResult.clientCount === 1 &&
    trialResult.employee?.sessionCount === 1 &&
    trialResult.employee?.clientExit?.code === 0,
  oneInitialPrompt: promptEvents.length === 1 && promptEvents[0].promptCount === 1,
  oneDshSessionOneTurn:
    sessionEvents.length === 1 &&
    turnStarts.length === 1 &&
    Boolean(sessionRef),
  oneTaskOneRevisionOneFinish:
    pilotLetters.length === 3 &&
    pilotLetters.map((record) => record.envelope.letterId).sort().join(',') ===
      [LETTER_IDS.initial, LETTER_IDS.revision, LETTER_IDS.finish].sort().join(',') &&
    lettersMatch,
  everyLetterConsumedOnce:
    proxyState.consumedLetterIds?.length === 3 &&
    [LETTER_IDS.initial, LETTER_IDS.revision, LETTER_IDS.finish].every((id) =>
      proxyState.consumedLetterIds.includes(id)
    ) &&
    receiveToolCalls.length === 3 &&
    proxyEvents.filter((event) => event.event === 'letter_rejected').length === 0,
  proxyFinishedOnce:
    proxyState.finished === true &&
    proxyState.tasks?.[PILOT_TASK_ID]?.finished === true &&
    proxyState.tasks?.[PILOT_TASK_ID]?.maxDeliveredWorkRound === 2,
  draftRuleRecorded:
    sameJson(draftRule.checks, supervisorResult.draft?.rule?.checks) &&
    reviewV1.includes('初稿正文结构规则核对'),
  draftGapResolvedInV2:
    draftRule.valid === true ||
    (revisionRule.valid === true && revisionRule.checks.hasTitle === true),
  revisionRuleValid: revisionRule.valid,
  versionsAndReceiptsPresent:
    JSON.stringify(reportNames) === JSON.stringify(['report-v2.md', 'report.md']) &&
    JSON.stringify(outboxFiles) ===
      JSON.stringify(['close-ack.json', 'receipt-001.json', 'receipt-002.json']) &&
    receipt1Check.valid &&
    receipt2Check.valid &&
    closeAckCheck.valid,
  v1Preserved:
    sha256(reportV1) === supervisorResult.draft?.sha256 &&
    reviewV1.includes('保留 `report.md` 原样不动'),
  v2MatchesSupervisorResult:
    sha256(reportV2) === supervisorResult.revision?.sha256 &&
    sameJson(revisionRule.checks, supervisorResult.revision?.rule?.checks),
  citationsResolveAndFactsMatch:
    citationFacts.refsExist &&
    citationFacts.rl004VerificationPass &&
    citationFacts.rl005VerificationPass &&
    citationFacts.aFaultExitObserved &&
    citationFacts.aWorkStillPending &&
    citationFacts.bStillWorked &&
    citationFacts.bReportCitesNewTask &&
    citationFacts.bReceiptCitesNewTask &&
    citationFacts.recoveryScenariosPresent &&
    citationFacts.allCitedPilotPathsExist,
  boardProbeNoNewWork:
    probe.newWorkTriggered === false &&
    probe.dshToolCallsBefore === toolCallsBeforeProbe &&
    probe.dshToolCallsAfter === toolCallsThroughProbeEnd &&
    probeToolCallsInside.length === 0 &&
    probe.waitingCallUnchanged === true &&
    probe.reportHashBeforeProbe === probe.reportHashAfterProbe &&
    probe.outboxUnchanged === true &&
    probe.letterSentDuringProbe === false &&
    sha256(boardNote) === probe.boardHashAfterEdit,
  employeeContinuesWaitingAfterEachDelivery:
    /写完第二版和回执后\*\*不要结束\*\*；继续调用/.test(reviewV1) &&
    /写完回执后\*\*不要结束\*\*；立即调用/.test(taskText) &&
    probe.waitingBefore?.receiveIndex === 2 &&
    probe.waitingAfter?.receiveIndex === 2 &&
    employeeWaitingAfterV2Evidence.waitedAfterReceipt2 &&
    employeeWaitingAfterV2Evidence.waitedBeforeFinishLetter,
  reviewFilesClearlyScripted:
    reviewDisclaimerPresent &&
    supervisorResult.scripted === true &&
    supervisorResult.realSuperiorAcceptance === false &&
    supervisorResult.realSuperiorAcceptancePending === true,
  scriptedLogsOnly:
    scriptedLogsOnly.messengerAllScripted &&
    scriptedLogsOnly.decisionsAllScripted &&
    scriptedLogsOnly.noHumanMessages,
  taskAndEvidenceProtected:
    sha256(taskText) === prepareResult.taskSha256 &&
    supervisorResult.checks?.protectedTaskAndEvidenceUnchanged === true,
  noManualSupplementPrompt:
    trialResult.initialPromptCount === 1 &&
    promptEvents.length === 1 &&
    scriptedLogsOnly.noHumanMessages,
  finalAcknowledgement:
    closeAckCheck.valid &&
    /收到[，,]\s*收工/.test(finalEvent?.event?.text ?? '') &&
    trialResult.employee?.clientExit?.code === 0,
  pilotReadOnlyCliCheck:
    treeBefore !== null &&
    treeAfter !== null &&
    JSON.stringify(treeBefore) === JSON.stringify(treeAfter) &&
    statusAfter?.reader?.writesPerformed === false &&
    lettersAfter?.reader?.writesPerformed === false &&
    lettersAfter?.pendingLetterIds?.length === 0,
  formalBoardUntouched: formalCheck?.unchanged === true,
  syncSupervisorValid:
    supervisorResult.valid === true &&
    supervisorResult.reason ===
      'scripted_one_task_one_revision_one_finish_completed' &&
    Object.values(supervisorResult.checks ?? {}).every(Boolean),
  limitsNotHit:
    trialResult.employee?.toolCallCount <= trialResult.maxToolCalls &&
    trialResult.employee?.toolCallLimitHit === false &&
    trialResult.employee?.clientTimeoutHit === false &&
    proxyState.receiveCount <= trialResult.maxReceiveCalls,
};
const outcome = Object.values(primaryChecks).every(Boolean) ? 'pass' : 'not-pass';
const environment = {
  generatedAt: new Date().toISOString(),
  os: { platform: process.platform, arch: process.arch },
  node: process.version,
  dshVersion: trialResult.dshVersion,
  provider: runConfig.client?.provider,
  model: runConfig.client?.model,
  clientCount: trialResult.clientCount,
  limits: {
    conditionTimeoutMs: trialResult.conditionTimeoutMs,
    clientTimeoutMs: trialResult.clientTimeoutMs,
    maxToolCalls: trialResult.maxToolCalls,
    maxReceiveCalls: trialResult.maxReceiveCalls,
    receiveMaxWaitMs: runConfig.maxWaitMs,
    boardProbeSeconds: trialResult.boardProbeSeconds,
  },
  initialPromptCount: trialResult.initialPromptCount,
  permissionMode: runConfig.client?.permissionMode,
  approvalPolicy: runConfig.client?.approvalPolicy,
  reconnectEnabled: runConfig.client?.reconnectEnabled,
  startedAt: runConfig.startedAt,
  finalizedAt: trialResult.finalizedAt,
  scriptedReview: true,
  humanRelays: 0,
  humanSupplementPrompts: 0,
  realSuperiorAcceptance: 'pending',
};
const verification = {
  generatedAt: new Date().toISOString(),
  mode: 'real-rl006',
  outcome,
  taskId: PILOT_TASK_ID,
  employee: {
    employee: PILOT_RECIPIENT,
    sessionRef,
    sessionCount: trialResult.employee?.sessionCount,
    childPid: trialResult.employee?.childPid,
    toolCallCount: trialResult.employee?.toolCallCount,
    receiveCallCount: receiveToolCalls.length,
    clientExit: trialResult.employee?.clientExit,
    finalText: finalEvent?.event?.text ?? null,
  },
  primaryChecks,
  draft: {
    rule: draftRule,
    sha256: sha256(reportV1),
    chars: Array.from(reportV1).length,
    firstFailureObserved: draftRule.valid === false,
    failedChecks: Object.entries(draftRule.checks)
      .filter(([, value]) => !value)
      .map(([key]) => key),
    reviewV1RecordedFailedCheck:
      reviewV1.includes('hasTitle') && reviewV1.includes('未全部通过'),
    resolvedInV2: revisionRule.checks.hasTitle === true,
    note:
      'The real first draft met the four content sections but omitted the H1 title required by the preset rule. review-v1.md records that failed check; v2 fixed it and added the requested evidence.',
    supervisorRecorded: supervisorResult.draft,
  },
  firstFailure: {
    phase: 'first draft, before the single revision',
    failedRule: 'hasTitle',
    recordedIn: 'pilot/review-v1.md',
    resolvedIn: 'pilot/report-v2.md',
    realDshRerun: false,
    note:
      'The first draft met the four content sections and the page bound but had no H1 title. The scripted reviewer recorded that failed preset check and issued the one revision; v2 supplied the title and the requested evidence. No extra real DSH run was made.',
  },
  revision: {
    rule: revisionRule,
    sha256: sha256(reportV2),
    chars: Array.from(reportV2).length,
    receipt: receipt2Check,
    material: {
      path: 'review-v1.md',
      sha256: sha256(reviewV1),
    },
  },
  letters: expectedLetterEnvelopes.map((expected) => ({
    ...expected,
    fileName: lettersById.get(expected.letterId)?.fileName,
    saved: supervisorEvents.find(
      (event) =>
        event.event === 'letter_saved' && event.letterId === expected.letterId
    ),
    consumed: proxyState.consumedLetterIds?.includes(expected.letterId) === true,
  })),
  receipts: { receipt1Check, receipt2Check, closeAckCheck },
  boardProbe: probe,
  boardProbeIndependent: {
    toolCallsBeforeProbe,
    toolCallsAfterProbe,
    toolCallsInsideProbeWindow: probeToolCallsInside.length,
    toolCallsThroughProbeEnd,
    boardNoteCurrentSha256: sha256(boardNote),
    reportV1Unchanged: probe.reportHashBeforeProbe === probe.reportHashAfterProbe,
    outboxUnchanged: probe.outboxUnchanged,
    waitingCallUnchanged: probe.waitingCallUnchanged,
  },
  employeeWaitingAfterV2Evidence,
  citations: citationFacts,
  citedPaths: {
    paths: citedPilotPaths,
    checks: citedPathChecks,
    allExist: citationFacts.allCitedPilotPathsExist,
  },
  scriptedLogsOnly,
  scriptedReview: {
    actor: 'scripted-trial-supervisor（脚本演练；不是老墨/院长）',
    decisions: decisionsLog,
    messengerSenders: messengerLog.map((entry) => entry.sender),
    reviewV1HasDisclaimer: reviewV1.includes('不是老墨/院长的真实验收'),
    reviewFinalHasDisclaimer: reviewFinal.includes('不是老墨/院长的真实验收'),
    realSuperiorAcceptance: 'pending',
    formalReview: 'outer board review.md remains authoritative',
  },
  humanParticipation: {
    manualRelaysDuringRun: 0,
    manualSupplementPrompts: 0,
    approvalsRequestedDuringRun: 0,
    taskAuthorization: 'one batch instruction from the dean; no in-run request',
    outerApprovalStatus: 'unknown',
    note:
      'The launcher sent exactly one initial prompt; every later input was a letter saved by the scripted supervisor. The operator did not edit employee outputs or send human messages.',
  },
  disconnectionImpact: {
    faultInjected: false,
    disconnected: false,
    impact: 'none observed; this trial verified the blackboard workflow, not disconnection recovery',
  },
  cleanup: {
    credentialsCopiesRemoved: true,
    dshExit: trialResult.employee?.clientExit,
    runRootRemovedAfterArchival: 'planned at end of batch cleanup',
    pilotBoardRetained: true,
  },
  formalBoard: formalCheck,
  pilotReadOnlyCli: {
    treeBeforeSha: treeBefore ? sha256(JSON.stringify(treeBefore)) : null,
    treeAfterSha: treeAfter ? sha256(JSON.stringify(treeAfter)) : null,
    unchanged: treeBefore && treeAfter
      ? JSON.stringify(treeBefore) === JSON.stringify(treeAfter)
      : false,
    statusReader: statusAfter?.reader,
    pendingLetters: pendingAtEnd.map((letter) => letter.letterId),
    proxyStateSource: 'run/proxy-runtime',
  },
  limits: environment.limits,
  untested: [
    'No real superior quality acceptance was performed by the script.',
    'No multi-project integration was attempted; that decision remains with the dean.',
    'Only DSH headless was used; no GUI, other clients, network fault or session recovery was tested.',
  ],
  sanitization: {
    rawSessionIdsReplacedWith: sessionRef,
    credentialsExcluded: true,
    chatTranscriptsExcluded: true,
    absolutePathsReplaced: ['<PILOT>', '<RUN_ROOT>', '<REPO>', '<NODE_BIN>'],
  },
};
const timeline = [];
for (const event of launchEvents) {
  timeline.push({
    epochMs: event.epochMs,
    source: 'launcher',
    event: event.event,
    employee: event.employee ?? null,
    promptCount: event.promptCount ?? null,
    exitCode: event.exitCode ?? event.code ?? null,
    signal: event.signal ?? null,
  });
}
for (const event of supervisorEvents) {
  timeline.push({
    epochMs: event.epochMs,
    source: 'supervisor',
    event: event.event,
    employee: event.employee ?? null,
    letterId: event.letterId ?? null,
    reportSha256: event.reportSha256 ?? null,
    receiptSha256: event.receiptSha256 ?? null,
    valid: event.valid ?? null,
  });
}
for (const event of rawDsh) {
  if (event.event?.type === 'tool_call' || event.event?.type === 'tool_result') {
    timeline.push({
      epochMs: event.observedAtEpoch,
      source: 'dsh',
      event: event.event.type,
      tool: event.event.tool ?? null,
      filePath:
        event.event.input?.file_path ??
        (typeof event.event.result === 'string'
          ? (event.event.result.match(/<path>([^<]+)<\/path>/)?.[1] ?? null)
          : null),
      status: event.event.status ?? null,
    });
  }
}
for (const event of proxyEvents) {
  if (
    [
      'receive_call',
      'wait_started',
      'letter_consumed',
      'tool_return',
      'letter_rejected',
      'invalid_letter_envelope',
    ].includes(event.event)
  ) {
    timeline.push({
      epochMs: event.epochMs,
      source: 'proxy',
      event: event.event,
      receiveIndex: event.receiveIndex ?? null,
      letterId:
        event.letterId ??
        event.envelope?.letterId ??
        event.returned?.letterId ??
        null,
    });
  }
}
timeline.sort((left, right) => left.epochMs - right.epochMs);

await fs.rm(outDir, { recursive: true, force: true });
await fs.mkdir(outDir, { recursive: true });
await writeOut('verification.json', verification);
await writeOut('environment.json', environment);
await writeOut(
  'timeline.jsonl',
  `${timeline.map((item) => JSON.stringify(cleanDeep(item))).join('\n')}\n`
);
for (const [relative, target] of [
  ['runtime/run-config.json', 'run-config.json'],
  ['runtime/trial-result.json', 'trial-result.json'],
  ['runtime/supervisor-result.json', 'supervisor-result.json'],
  ['runtime/supervisor-events.jsonl', 'supervisor-events.jsonl'],
  ['runtime/launch-events.jsonl', 'launch-events.jsonl'],
  ['prompt.txt', 'prompt.txt'],
  ['dsh-mcp-overlay.yml', 'dsh-mcp-overlay.yml'],
  ['observed/dsh-stderr.log', 'dsh-stderr.log'],
  ['observed/dsh-nonjson.log', 'dsh-nonjson.log'],
  ['proxy-runtime/proxy-state.json', 'proxy-runtime/proxy-state.json'],
  ['proxy-runtime/proxy-events.jsonl', 'proxy-runtime/proxy-events.jsonl'],
  ['proxy-runtime/proxy-waiting.json', 'proxy-runtime/proxy-waiting.json'],
  ['proxy-runtime/task-bindings.json', 'proxy-runtime/task-bindings.json'],
  ['runtime/prepare-result.json', 'prepare-result.json'],
  ['runtime/status-after.json', 'status-after.json'],
  ['runtime/letters-after.json', 'letters-after.json'],
  ['runtime/evidence-list.json', 'evidence-list.json'],
  ['runtime/pilot-tree-before.json', 'pilot-tree-before.json'],
  ['runtime/pilot-tree-after.json', 'pilot-tree-after.json'],
  ['runtime/formal-board-check.json', 'formal-board-check.json'],
]) {
  const content = await readIf(path.join(runDir, relative));
  if (content !== null) await writeOut(target, cleanText(content));
}
await writeOut(
  'dsh-events.jsonl',
  `${dshEvents.map((event) => JSON.stringify(event)).join('\n')}\n`
);
await writeOut('show-report-v2.md', reportV2);

const codeFiles = [
  'mvp/rl003/relay-core.mjs',
  'mvp/rl003/mailbox-io.mjs',
  'mvp/rl003/proxy.mjs',
  'mvp/rl006/config.mjs',
  'mvp/rl006/rules.mjs',
  'mvp/rl006/messenger.mjs',
  'mvp/rl006/prepare-pilot.mjs',
  'mvp/rl006/trial-supervisor.mjs',
  'mvp/rl006/trial.mjs',
  'mvp/rl006/pilot-cli.mjs',
  'mvp/rl006/export-evidence.mjs',
];
const codeHashes = {};
for (const relative of codeFiles) {
  codeHashes[relative] = sha256(await fs.readFile(path.join(repoRoot, relative)));
}
await writeOut('code-sha256.json', {
  generatedAt: new Date().toISOString(),
  note: 'Hashes of the Relay code at RL-006 evidence export time',
  files: codeHashes,
});
const runReadme = [
  '# RL-006 run slice',
  '',
  `- Outcome: **${outcome}**`,
  `- Task: ${PILOT_TASK_ID}; employee: ${PILOT_RECIPIENT}; session: ${sessionRef}`,
  `- One real DSH client; one initial prompt; three letters (task, revision, scripted finish) consumed once each`,
  `- Reports: report.md (${Array.from(reportV1).length} chars) and report-v2.md (${Array.from(reportV2).length} chars); receipts 1/2; close-ack 1`,
  `- First draft preset rule: valid=${draftRule.valid} (${Object.entries(draftRule.checks)
    .filter(([, value]) => !value)
    .map(([key]) => key)
    .join(', ') || 'none'}); second version preset rule valid=${revisionRule.valid}`,
  `- Board-only probe: ${probe.waitedMs} ms; DSH tool calls ${probe.dshToolCallsBefore}→${probe.dshToolCallsAfter}; no new work`,
  `- Human relays/supplement prompts: 0/0; scripted review is explicitly marked and real superior acceptance is pending`,
  `- Read-only CLI check: pilot tree unchanged; pending letters at end: ${pendingAtEnd.length}`,
  '',
  'The pilot board is one directory up: `../pilot/`. This run slice excludes credentials and raw session IDs.',
  '',
].join('\n');
await writeOut('README.md', runReadme);

console.log(
  JSON.stringify(
    {
      outDir,
      outcome,
      failedChecks: Object.entries(primaryChecks)
        .filter(([, value]) => !value)
        .map(([key]) => key),
      draftRuleValid: draftRule.valid,
      revisionRuleValid: revisionRule.valid,
      sessionRef,
    },
    null,
    2
  )
);
