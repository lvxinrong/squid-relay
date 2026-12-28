// RL-007 evidence collector and structural auditor.
//
// It runs only after the old墨's real trial has stopped (or for explicitly
// simulated offline sessions). It copies no DSH session files, credentials,
// model text or tool inputs. Its verification is about traceability and file
// consistency only. 老墨 writes the formal acceptance conclusion in review.md.

import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  CLOSE_ACK_REL,
  MAX_WORK_ROUNDS,
  receiptPath,
  reportPath,
} from './config.mjs';
import {
  SAME_JSON,
  appendJsonl,
  processAlive,
  readIf,
  readJsonIf,
  readSession,
  sha256,
  writeAtomic,
  writeJson,
} from './store.mjs';
import {
  bindingFromRecords,
  deriveLedger,
  readDecisionRecords,
} from './decisions.mjs';
import { initialPromptMeta, initialPrompt } from './protocol.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, '..', '..');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const iso = (ms = Date.now()) => new Date(ms).toISOString();

function fileHash(raw) {
  return createHash('sha256').update(raw).digest('hex');
}

function commandOf(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    return execFileSync('ps', ['-ww', '-p', String(pid), '-o', 'command='], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    }).trim();
  } catch {
    return null;
  }
}

function sanitizeStrings(value, roots) {
  if (typeof value === 'string') {
    let text = value;
    for (const [from, to] of roots) {
      if (!from) continue;
      text = text.split(from).join(to);
    }
    text = text
      .replace(/sk-[A-Za-z0-9_-]{16,}/g, '<REDACTED_SECRET>')
      .replace(/(Bearer\s+)[A-Za-z0-9._~+/=-]{12,}/g, '$1<REDACTED_TOKEN>')
      .replace(/\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/gi, '<UUID>')
      .replace(/(authorization|api[-_]?key|token|password)\s*[:=]\s*\S+/gi, '$1: <REDACTED>');
    return text;
  }
  if (Array.isArray(value)) return value.map((item) => sanitizeStrings(item, roots));
  if (value && typeof value === 'object') {
    const out = {};
    for (const [key, item] of Object.entries(value)) {
      out[key] = sanitizeStrings(item, roots);
    }
    return out;
  }
  return value;
}

function sanitizeRoots(session) {
  const roots = [
    [path.resolve(session.liveDir), '<LIVE>'],
    [path.resolve(session.board), '<BOARD>'],
    [path.resolve(session.decisions), '<DECISIONS>'],
    [path.resolve(session.runtimeEvidence), '<RUNTIME>'],
    [repoRoot, '<REPO>'],
    [os.homedir(), '<HOME>'],
    [session.dsh?.executable ?? '', '<DSH_APP>'],
    [session.dsh?.installDir ?? '', '<DSH_INSTALL>'],
  ];
  return roots
    .filter(([from]) => typeof from === 'string' && from.length > 0)
    .sort((left, right) => right[0].length - left[0].length);
}

async function readJsonLines(filePath) {
  const raw = await readIf(filePath, '');
  const out = [];
  for (const line of raw.split('\n')) {
    if (!line.trim()) continue;
    try {
      out.push(JSON.parse(line));
    } catch {
      // A malformed line is reported by line count, not parsed content.
      out.push({ unparsedLine: true, sha256: sha256(line) });
    }
  }
  return out;
}

async function boardFiles(board) {
  const files = [];
  async function walk(relative) {
    const absolute = path.join(board, relative);
    let entries;
    try {
      entries = await fs.readdir(absolute, { withFileTypes: true });
    } catch (error) {
      if (error?.code === 'ENOENT') return;
      throw error;
    }
    for (const entry of entries) {
      const rel = relative ? `${relative}/${entry.name}` : entry.name;
      if (entry.name === '.DS_Store') continue;
      if (entry.isDirectory()) {
        await walk(rel);
      } else if (entry.isFile()) {
        const raw = await fs.readFile(path.join(board, rel));
        files.push({ path: rel, sha256: fileHash(raw), bytes: raw.length });
      }
    }
  }
  await walk('');
  files.sort((left, right) => left.path.localeCompare(right.path));
  return files;
}

function isActivePhase(phase) {
  return ['prepared', 'starting', 'running', 'ready'].includes(phase);
}

function decisionSummary(record) {
  return {
    sequence: record.sequence,
    signalId: record.signalId,
    action: record.action,
    taskId: record.taskId,
    decider: record.decider,
    simulation: record.simulation === true,
    createdAt: record.createdAt,
    createdAtEpoch: record.createdAtEpoch,
    reason: record.reason,
    evidence: record.evidence,
    acceptance: record.acceptance,
    nextRound: record.nextRound,
    decision: record.decision,
    reviewedRound: record.reviewedVersion?.round ?? null,
    reviewedComplete: record.reviewedVersion?.complete ?? null,
    reviewedReport: record.reviewedVersion?.report ?? null,
    reviewedReceipt: record.reviewedVersion?.receipt ?? null,
    reviewedWorkLetter: record.reviewedVersion?.workLetter ?? null,
    outgoing: record.outgoing
      ? {
          kind: record.outgoing.kind,
          letterId: record.outgoing.letterId,
          round: record.outgoing.round,
          material: record.outgoing.material,
          decision: record.outgoing.decision ?? null,
          fileName: record.outgoing.fileName,
          sha256: record.outgoing.sha256,
          materialSha256: record.outgoing.materialSha256,
        }
      : null,
  };
}

function simpleRecordHash(record) {
  // Records have a file-specific "file" field added by the reader. Hash the
  // persisted JSON exactly as it will be found in decisions/.
  const { file: _ignored, ...rest } = record;
  return sha256(`${JSON.stringify(rest, null, 2)}\n`);
}

async function waitForControllerExit(session) {
  for (let i = 0; i < 40; i += 1) {
    const pid = session.state.controllerPidFinal ?? session.state.controllerPid;
    if (!pid || !processAlive(pid)) return;
    if (!isActivePhase(session.state.phase)) {
      // A final state is written just before the controller process exits.
      await sleep(100);
      continue;
    }
    return;
  }
}

export async function collectEvidence({ liveDir, replace = false } = {}) {
  const live = path.resolve(liveDir);
  let session = await readSession(live);
  if (session.simulation === true) {
    // Offline drills are explicitly allowed so the collector itself can be
    // exercised without a real client. Their labels stay visibly simulated.
  }
  if (session.state.phase === 'prepared') {
    throw new Error('this session was never started; there is no run to collect');
  }
  await waitForControllerExit(session);
  session = await readSession(live);
  const { state } = session;
  const controllerPid = state.controllerPidFinal ?? state.controllerPid;
  const processFacts = {
    controller: controllerPid ? processAlive(controllerPid) : false,
    dsh: state.dshPid ? processAlive(state.dshPid) : false,
    proxy: state.proxyPid ? processAlive(state.proxyPid) : false,
  };
  if (isActivePhase(state.phase) && controllerPid && processAlive(controllerPid)) {
    throw new Error('the controller is still running; run status again or stop the run first');
  }
  if (controllerPid && processAlive(controllerPid)) {
    throw new Error('the controller is still finalizing; run collect again after it exits');
  }
  if (processFacts.dsh || processFacts.proxy) {
    throw new Error(
      'recorded DSH/Proxy processes are still alive; use hold or cleanup --stop-owned, then collect'
    );
  }
  const target = path.resolve(session.runtimeEvidence);
  const summaryPath = path.join(target, 'run-summary.json');
  if (await readIf(summaryPath, null)) {
    if (!replace) {
      throw new Error('runtime evidence already contains run-summary.json; pass --replace only for this same session');
    }
    const old = await readJsonIf(summaryPath, null);
    if (old?.sessionId !== session.sessionId) {
      throw new Error('refusing to replace evidence from a different session');
    }
  }
  const roots = sanitizeRoots(session);
  const sanitize = (value) => sanitizeStrings(value, roots);
  const controllerEvents = await readJsonLines(
    path.join(live, 'observed', 'controller-events.jsonl')
  );
  const observedEvents = await readJsonLines(
    path.join(live, 'observed', 'dsh-events-observed.jsonl')
  );
  const proxyEvents = await readJsonLines(
    path.join(live, 'proxy-runtime', 'proxy-events.jsonl')
  );
  const proxyState =
    (await readJsonIf(path.join(live, 'proxy-runtime', 'proxy-state.json'), null)) ?? {
      receiveCount: 0,
      consumedLetterIds: [],
      tasks: {},
      finished: false,
    };
  const proxyWaiting = await readJsonIf(
    path.join(live, 'proxy-runtime', 'proxy-waiting.json'),
    null
  );
  const currentBinding = await readJsonIf(
    path.join(live, 'proxy-runtime', 'task-bindings.json'),
    null
  );
  const messengerLog = await readJsonLines(path.join(session.board, 'messenger-log.jsonl'));
  const rejections = await readJsonLines(path.join(session.decisions, 'rejections.jsonl'));
  let records = [];
  let recordsError = null;
  try {
    records = await readDecisionRecords(session);
  } catch (error) {
    recordsError = String(error?.message ?? error);
  }
  let ledger = null;
  let ledgerError = null;
  if (!recordsError) {
    try {
      ledger = deriveLedger(records);
    } catch (error) {
      ledgerError = String(error?.message ?? error);
    }
  }
  const workRecords = records.filter((record) => ['dispatch', 'revise'].includes(record.action));
  const outgoingLetters = records.filter((record) => record.outgoing).map((record) => ({
    ...record.outgoing,
    action: record.action,
    sequence: record.sequence,
  }));
  const letterFiles = [];
  const inboxDir = path.join(session.board, 'inbox');
  let inboxNames = [];
  try {
    inboxNames = (await fs.readdir(inboxDir)).filter((name) => name.endsWith('.json')).sort();
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  for (const name of inboxNames) {
    const raw = await fs.readFile(path.join(inboxDir, name));
    let envelope = null;
    try {
      envelope = JSON.parse(raw.toString('utf8'));
    } catch {
      envelope = null;
    }
    const consumedEvents = proxyEvents.filter(
      (entry) => entry.event === 'letter_consumed' && entry.envelope?.letterId === envelope?.letterId
    );
    letterFiles.push({
      file: `inbox/${name}`,
      envelope,
      sha256: fileHash(raw),
      bytes: raw.length,
      consumed:
        envelope?.letterId
          ? (proxyState.consumedLetterIds ?? []).includes(envelope.letterId)
          : false,
      consumedEventCount: consumedEvents.length,
    });
  }

  const boardStatus = {
    reports: [],
    receipts: [],
    closeAck: null,
  };
  for (const round of [...new Set(workRecords.map((record) => record.outgoing.round))].sort((a, b) => a - b)) {
    const reportRel = reportPath(round);
    const receiptRel = receiptPath(round);
    const reportRaw = await readIf(path.join(session.board, reportRel), null);
    const receiptRaw = await readIf(path.join(session.board, receiptRel), null);
    boardStatus.reports.push({
      round,
      path: reportRel,
      present: reportRaw !== null,
      sha256: reportRaw === null ? null : sha256(reportRaw),
      bytes: reportRaw === null ? null : Buffer.byteLength(reportRaw, 'utf8'),
    });
    boardStatus.receipts.push({
      round,
      path: receiptRel,
      present: receiptRaw !== null,
      sha256: receiptRaw === null ? null : sha256(receiptRaw),
      bytes: receiptRaw === null ? null : Buffer.byteLength(receiptRaw, 'utf8'),
    });
  }

  const finishRecord = [...records].reverse().find((record) => record.action === 'finish') ?? null;
  let closeAck = null;
  if (finishRecord) {
    const raw = await readIf(path.join(session.board, CLOSE_ACK_REL), null);
    let parsed = null;
    if (raw !== null) {
      try {
        parsed = JSON.parse(raw);
      } catch {
        parsed = null;
      }
    }
    const fields = {
      taskId: parsed?.taskId === finishRecord.taskId,
      round: parsed?.round === finishRecord.outgoing.round,
      letterId: parsed?.letterId === finishRecord.outgoing.letterId,
      material: parsed?.material === finishRecord.outgoing.material,
      decision: parsed?.decision === finishRecord.outgoing.decision,
      sessionAlias: parsed?.sessionAlias === session.recipient,
    };
    closeAck = {
      path: CLOSE_ACK_REL,
      present: raw !== null,
      validJson: parsed !== null && typeof parsed === 'object',
      fields,
      allFieldsMatch: Object.values(fields).every(Boolean),
      parsed,
      sha256: raw === null ? null : sha256(raw),
      bytes: raw === null ? null : Buffer.byteLength(raw, 'utf8'),
    };
  }

  const decisionAudit = {
    requiredFields: true,
    sequenceOrder: true,
    uniqueSignals: true,
    deciderLabel: true,
    simulationLabel: true,
    reviewedVersionsComplete: true,
    reviewedFilesMatch: true,
    outgoingLettersMatch: true,
    outgoingMaterialsMatch: true,
    evidenceFilesMatch: true,
    oneControllerStart: true,
    oneDshSpawn: true,
    oneInitialPrompt: true,
    oneDshSession: true,
    promptProtocolOnly: true,
    bindingMatchesLedger: true,
    bindingVersion2: true,
    lettersConsumedAtMostOnce: true,
    inboxMatchesLedger: true,
    messengerSavedOnce: true,
    rejectionsLogged: true,
    noUnexpectedAcceptance: true,
  };
  const problems = [];
  const problem = (key, message) => {
    decisionAudit[key] = false;
    problems.push({ key, message });
  };
  const seenSignals = new Set();
  let previousSequence = 0;
  for (const record of records) {
    if (!Number.isInteger(record.sequence) || record.sequence <= previousSequence) {
      problem('sequenceOrder', `decision sequence is not monotonic at ${record.sequence}`);
    }
    previousSequence = record.sequence ?? previousSequence;
    if (seenSignals.has(record.signalId)) {
      problem('uniqueSignals', `duplicate signalId ${record.signalId}`);
    }
    seenSignals.add(record.signalId);
    const baseMissing =
      !record.signalId ||
      !record.taskId ||
      !record.decider?.label ||
      !record.reason ||
      !Array.isArray(record.evidence) ||
      !record.createdAt ||
      !['dispatch', 'revise', 'finish', 'hold'].includes(record.action);
    if (baseMissing) problem('requiredFields', `decision ${record.sequence} lacks required audit fields`);
    const expectedLabel = session.simulation
      ? '离线模拟上级（非老墨）'
      : '老墨（Codex 会话）';
    const expectedKind = session.simulation ? 'offline-simulation' : 'codex-session';
    if (record.decider?.label !== expectedLabel || record.decider?.kind !== expectedKind) {
      problem(
        'deciderLabel',
        `decision ${record.sequence} decider ${record.decider?.label} is not the expected sender label`
      );
    }
    if (record.simulation !== (session.simulation === true)) {
      problem('simulationLabel', `decision ${record.sequence} simulation flag is inconsistent`);
    }
    if (['revise', 'finish'].includes(record.action)) {
      if (!record.reviewedVersion?.complete) {
        problem(
          'reviewedVersionsComplete',
          `decision ${record.sequence} ${record.action} was recorded without a complete consistent delivery`
        );
      }
    }
    if (record.action === 'finish' && record.acceptance !== 'accepted') {
      problem('noUnexpectedAcceptance', `finish ${record.sequence} lacks accepted acceptance`);
    }
    if (record.action === 'hold' && record.acceptance !== 'held') {
      problem('noUnexpectedAcceptance', `hold ${record.sequence} lacks held acceptance`);
    }
    if (['dispatch', 'revise', 'finish'].includes(record.action) && !record.outgoing) {
      problem('requiredFields', `decision ${record.sequence} has no outgoing letter reference`);
    }
    if (record.outgoing) {
      const expectedKind = record.action === 'finish' ? 'finish' : 'work';
      if (
        record.outgoing.kind !== expectedKind ||
        !record.outgoing.letterId ||
        !record.outgoing.material ||
        !record.outgoing.sha256
      ) {
        problem('outgoingLettersMatch', `decision ${record.sequence} outgoing fields are incomplete`);
      }
    }
  }
  if (ledgerError) problem('sequenceOrder', `decision ledger cannot be derived: ${ledgerError}`);
  if (recordsError) problem('requiredFields', `decision records cannot be read: ${recordsError}`);
  if (ledger) {
    if (ledger.accepted && !ledger.terminal?.decision) {
      problem('noUnexpectedAcceptance', 'accepted ledger lacks a decision');
    }
    if (!ledger.accepted && records.some((record) => record.acceptance === 'accepted')) {
      problem('noUnexpectedAcceptance', 'accepted record exists but terminal decision is not finish');
    }
    if (ledger.latestWork && ledger.latestWork.outgoing.round > MAX_WORK_ROUNDS) {
      problem('requiredFields', 'authorized work round exceeds the configured three-round maximum');
    }
  }

  // Verify each file whose hash was recorded in the decision ledger.
  const checkRecordedFile = async (key, absolute, expected, label) => {
    if (!expected) return;
    try {
      const raw = await fs.readFile(absolute);
      if (fileHash(raw) !== expected) {
        problem(key, `${label} no longer matches the hash recorded in the decision`);
      }
    } catch {
      problem(key, `${label} recorded in the decision is missing`);
    }
  };
  for (const record of records) {
    if (record.reviewedVersion?.report?.present) {
      await checkRecordedFile(
        'reviewedFilesMatch',
        path.join(session.board, record.reviewedVersion.report.path),
        record.reviewedVersion.report.sha256,
        `decision ${record.sequence} reviewed report`
      );
    }
    if (record.reviewedVersion?.receipt?.present) {
      await checkRecordedFile(
        'reviewedFilesMatch',
        path.join(session.board, record.reviewedVersion.receipt.path),
        record.reviewedVersion.receipt.sha256,
        `decision ${record.sequence} reviewed receipt`
      );
    }
    if (record.reviewedVersion?.workLetter?.present) {
      await checkRecordedFile(
        'reviewedFilesMatch',
        path.join(session.board, 'inbox', record.reviewedVersion.workLetter.fileName),
        record.reviewedVersion.workLetter.sha256,
        `decision ${record.sequence} reviewed work letter`
      );
    }
    for (const item of record.evidence ?? []) {
      const absolute = path.isAbsolute(item.ref)
        ? item.ref
        : path.resolve(session.board, item.ref);
      await checkRecordedFile(
        'evidenceFilesMatch',
        absolute,
        item.sha256,
        `decision ${record.sequence} evidence ${item.ref}`
      );
    }
    if (record.outgoing) {
      await checkRecordedFile(
        'outgoingLettersMatch',
        path.join(session.board, 'inbox', record.outgoing.fileName),
        record.outgoing.sha256,
        `decision ${record.sequence} outgoing letter`
      );
      await checkRecordedFile(
        'outgoingMaterialsMatch',
        path.resolve(session.board, record.outgoing.material),
        record.outgoing.materialSha256,
        `decision ${record.sequence} outgoing material`
      );
    }
  }
  const outgoingIds = new Set(outgoingLetters.map((letter) => letter.letterId));
  for (const letter of letterFiles) {
    if (letter.envelope && !outgoingIds.has(letter.envelope.letterId)) {
      problem(
        'inboxMatchesLedger',
        `${letter.file} has no matching decision record for ${letter.envelope.letterId}`
      );
    }
    if (letter.envelope && letter.envelope.recipient !== session.recipient) {
      problem('inboxMatchesLedger', `${letter.file} has an unexpected recipient`);
    }
    if (letter.consumedEventCount > 1) {
      problem('lettersConsumedAtMostOnce', `${letter.envelope?.letterId} was consumed more than once`);
    }
    if (letter.file) {
      // The file field is "inbox/<name>"; use the basename for the decision check.
      const actualFile = path.basename(letter.file);
      if (!outgoingLetters.some((letter) => letter.fileName === actualFile)) {
        problem('inboxMatchesLedger', `unexpected inbound file ${letter.file}`);
      }
    }
  }
  for (const letter of outgoingLetters) {
    const present = letterFiles.some((entry) => entry.envelope?.letterId === letter.letterId);
    if (!present) problem('outgoingLettersMatch', `letter ${letter.letterId} is missing from inbox`);
    const saved = messengerLog.filter(
      (entry) => entry.event === 'letter_saved' && entry.letterId === letter.letterId
    );
    if (saved.length !== 1) {
      problem(
        'messengerSavedOnce',
        `letter ${letter.letterId} has ${saved.length} letter_saved events, expected 1`
      );
    }
    const sender = saved[0]?.sender;
    const expectedLabel = session.simulation
      ? '离线模拟上级（非老墨）'
      : '老墨（Codex 会话）';
    if (sender && sender !== expectedLabel) {
      problem('deciderLabel', `letter ${letter.letterId} was logged with sender ${sender}`);
    }
  }
  const consumedIds = proxyState.consumedLetterIds ?? [];
  const consumedUnique = new Set(consumedIds);
  if (consumedIds.length !== consumedUnique.size) {
    problem('lettersConsumedAtMostOnce', 'proxy state lists a consumed letter more than once');
  }
  const letterRejectionEvents = proxyEvents.filter((entry) => entry.event === 'letter_rejected');
  const messengerSaved = messengerLog.filter((entry) => entry.event === 'letter_saved').length;
  const controllerStarted = controllerEvents.filter((entry) => entry.event === 'controller_started');
  const dshSpawned = controllerEvents.filter((entry) => entry.event === 'dsh_spawned');
  const promptSent = controllerEvents.filter((entry) => entry.event === 'initial_prompt_sent');
  if (controllerStarted.length !== 1) {
    problem('oneControllerStart', `controller_started count is ${controllerStarted.length}`);
  }
  if (dshSpawned.length > 1 || (session.state.controllerStartedAtEpoch && dshSpawned.length === 0 && state.phase !== 'failed')) {
    problem('oneDshSpawn', `dsh_spawned count is ${dshSpawned.length}`);
  }
  if (promptSent.length !== 1 || state.initialPromptCount !== 1) {
    problem('oneInitialPrompt', `initial prompt count is ${promptSent.length}/${state.initialPromptCount}`);
  }
  const distinctSessions = new Set(state.observedSessionRefs ?? []);
  if (state.startedAtEpoch && dshSpawned.length > 0 && distinctSessions.size !== 1) {
    problem('oneDshSession', `observed DSH session refs: ${distinctSessions.size}`);
  }
  const currentPrompt = initialPrompt({ recipient: session.recipient });
  if (
    sha256(currentPrompt) !== state.initialPromptSha256 ||
    initialPromptMeta().protocolOnly !== true ||
    initialPromptMeta().taskIncluded !== false ||
    initialPromptMeta().fixedRoundCountIncluded !== false
  ) {
    problem('promptProtocolOnly', 'the protocol prompt hash or metadata does not match the launch record');
  }
  if (currentBinding) {
    if (currentBinding.version !== 2) problem('bindingVersion2', 'current task binding is not version 2');
    if (ledger) {
      try {
        const expected = bindingFromRecords(session, records);
        if (!SAME_JSON(currentBinding, expected)) {
          problem('bindingMatchesLedger', 'current task binding does not match the decision ledger');
        }
      } catch (error) {
        problem('bindingMatchesLedger', `could not derive binding: ${String(error?.message ?? error)}`);
      }
    }
  } else {
    problem('bindingVersion2', 'task-bindings.json is missing');
  }

  // Historical deliveries are checked through the hashes stored in each
  // decision's reviewedVersion. Re-running checkDelivery against the CURRENT
  // task state would be wrong after a finish (the task is then legitimately
  // finished) or after a later round (the current round has advanced).

  const rejectionCounts = {};
  for (const rejection of rejections) {
    const key = rejection.event === 'decision_replay_ignored'
      ? 'replay_ignored'
      : rejection.code ?? 'error';
    rejectionCounts[key] = (rejectionCounts[key] ?? 0) + 1;
  }

  const environment = {
    generatedAt: iso(),
    platform: process.platform,
    arch: process.arch,
    node: process.version,
    dshVersion: session.dsh?.version ?? null,
    dshVersionSource: session.dsh?.versionSource ?? null,
    client:
      'DeepSeek Harness headless (single employee, isolated DSH_HOME)',
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    permissionMode: 'workspace-write',
    approvalPolicy: 'never',
    reconnectEnabled: false,
    initialPromptCount: state.initialPromptCount ?? null,
    promptMeta: initialPromptMeta(),
    simulation: session.simulation === true,
    runMode: session.simulation ? 'offline-simulation' : 'real-dsh-single-employee',
    realDshStarted: dshSpawned.length > 0,
    limits: session.limits,
    credentialContentCollected: false,
    dshSessionFilesCollected: false,
    dshModelTextCollected: false,
    note: session.simulation
      ? 'Offline simulation evidence only; no real DSH was started.'
      : 'No DSH session archive, model text, tool input/output, or credential content is copied here.',
  };
  const acceptance = {
    terminalDecision: ledger?.terminal?.action ?? null,
    acceptedByFinishRecord: ledger?.accepted === true,
    heldByHoldRecord: ledger?.held === true,
    finishRecorded: Boolean(finishRecord),
    finishLetterId: finishRecord?.outgoing?.letterId ?? null,
    finishLetterConsumed: finishRecord
      ? (proxyState.consumedLetterIds ?? []).includes(finishRecord.outgoing.letterId)
      : null,
    closeAck,
    proxyFinished: proxyState.finished === true,
    dshExit: state.dshExit ?? null,
    note: 'These are recorded facts, not 老墨’s acceptance conclusion.',
  };
  const facts = {
    taskId: session.taskId,
    recipient: session.recipient,
    sessionId: session.sessionId,
    clientSessionRefs: state.observedSessionRefs ?? [],
    observedSessionEventCount: state.observedSessionEventCount ?? 0,
    controllerMode: state.controllerMode ?? null,
    phase: state.phase,
    endReason: state.endReason,
    startedAt: state.startedAtEpoch ? iso(state.startedAtEpoch) : null,
    deadline: state.deadlineEpoch ? iso(state.deadlineEpoch) : null,
    endedAt: state.endedAtEpoch ? iso(state.endedAtEpoch) : null,
    durationMs:
      state.startedAtEpoch && state.endedAtEpoch
        ? state.endedAtEpoch - state.startedAtEpoch
        : null,
    toolCallCount: state.toolCallCount ?? 0,
    receiveCallCount: state.receiveCallCount ?? 0,
    maxToolCalls: session.limits.maxToolCalls,
    maxReceiveCalls: session.limits.maxReceiveCalls,
    limitHits: {
      toolCallLimit: state.toolCallLimitHit === true,
      receiveCallLimit: state.receiveCallLimitHit === true,
      sessionTimeLimit: state.sessionTimeLimitHit === true,
    },
    initialPromptCount: state.initialPromptCount ?? null,
    initialPromptSha256: state.initialPromptSha256 ?? null,
    promptProtocolOnly: initialPromptMeta().protocolOnly,
    decisionActions: records.map((record) => ({
      sequence: record.sequence,
      signalId: record.signalId,
      action: record.action,
      acceptance: record.acceptance,
    })),
    revisionCount: records.filter((record) => record.action === 'revise').length,
    dispatchCount: records.filter((record) => record.action === 'dispatch').length,
    letterSavedCount: messengerSaved,
    letterConsumedCount: consumedIds.length,
    letterRejectionCount: letterRejectionEvents.length,
    messengerSenderLabels: [
      ...new Set(
        messengerLog
          .filter((entry) => entry.event === 'letter_saved')
          .map((entry) => entry.sender)
      ),
    ],
    rejections: rejectionCounts,
    rejectionCount: rejections.length,
    bindings: {
      version: currentBinding?.version ?? null,
      tasks: currentBinding?.tasks ?? null,
    },
    proxyState: {
      receiveCount: proxyState.receiveCount ?? null,
      finished: proxyState.finished === true,
      consumedLetterIds: consumedIds,
      tasks: proxyState.tasks ?? null,
    },
    proxyWaitingAtCollection: proxyWaiting
      ? {
          state: proxyWaiting.state ?? null,
          receiveIndex: proxyWaiting.receiveIndex ?? null,
          letterId: proxyWaiting.letterId ?? null,
        }
      : null,
    files: {
      inbox: letterFiles.map((letter) => ({
        file: letter.file,
        sha256: letter.sha256,
        letterId: letter.envelope?.letterId ?? null,
        consumed: letter.consumed,
        consumedEventCount: letter.consumedEventCount,
      })),
      reports: boardStatus.reports,
      receipts: boardStatus.receipts,
    },
    credentialsCopyPresent: state.credentialsCopyPresent === true,
    recordedProcessAliveAtCollection: processFacts,
    controllerFinished:
      Boolean(state.closedAtEpoch) && state.phase !== 'starting' && state.phase !== 'running',
    restarts: 0,
    rebindsAfterDisconnect: 0,
    automaticDecisions: 0,
  };
  const verification = {
    schema: 'relay-rl007-structure-audit/v1',
    generatedAt: iso(),
    taskId: session.taskId,
    simulation: session.simulation === true,
    structuralChecks: decisionAudit,
    structureConsistent: Object.values(decisionAudit).every(Boolean),
    problems,
    facts,
    acceptanceFacts: acceptance,
    rejectionCounts,
    note:
      'Structural audit and traceability only. It does not decide whether the work is good and is not 老墨’s acceptance verdict. Formal conclusion belongs in the board review.md.',
  };
  const runSummary = {
    schema: 'relay-rl007-run-summary/v1',
    generatedAt: iso(),
    simulation: session.simulation === true,
    taskId: session.taskId,
    recipient: session.recipient,
    sessionId: session.sessionId,
    clientSessionRefs: facts.clientSessionRefs,
    phase: facts.phase,
    endReason: facts.endReason,
    startedAt: facts.startedAt,
    deadline: facts.deadline,
    endedAt: facts.endedAt,
    durationMs: facts.durationMs,
    limits: session.limits,
    totals: {
      toolCalls: facts.toolCallCount,
      receiveCalls: facts.receiveCallCount,
      dispatches: facts.dispatchCount,
      revisions: facts.revisionCount,
      terminals: records.filter((record) => ['finish', 'hold'].includes(record.action)).length,
      lettersSaved: facts.letterSavedCount,
      lettersConsumed: facts.letterConsumedCount,
    },
    structuralAudit: {
      structureConsistent: verification.structureConsistent,
      failedChecks: Object.entries(decisionAudit)
        .filter(([, value]) => !value)
        .map(([key]) => key),
    },
    acceptanceFacts: acceptance,
    note:
      'This summary reports documented facts. Acceptance and the engineering conclusion are written by 老墨 in the board review.md.',
  };
  const timeline = [];
  for (const entry of controllerEvents) {
    timeline.push({ source: 'controller', ...entry });
  }
  for (const entry of proxyEvents) {
    timeline.push({ source: 'proxy', ...entry });
  }
  for (const entry of records) {
    timeline.push({
      source: 'decision',
      at: entry.createdAt,
      atEpoch: entry.createdAtEpoch,
      event: `decision_${entry.action}`,
      signalId: entry.signalId,
      sequence: entry.sequence,
      acceptance: entry.acceptance,
      decider: entry.decider,
    });
  }
  timeline.sort((left, right) => (left.atEpoch ?? left.epochMs ?? 0) - (right.atEpoch ?? right.epochMs ?? 0));

  await fs.mkdir(target, { recursive: true, mode: 0o700 });
  await fs.mkdir(path.join(target, 'proxy-runtime'), { recursive: true, mode: 0o700 });
  await writeJson(summaryPath, sanitize(runSummary));
  await writeJson(path.join(target, 'verification.json'), sanitize(verification));
  await writeJson(path.join(target, 'environment.json'), sanitize(environment));
  await writeJson(path.join(target, 'letters.json'), sanitize({ letters: letterFiles }));
  await writeJson(path.join(target, 'deliverables.json'), sanitize({ files: await boardFiles(session.board) }));
  await writeJson(path.join(target, 'decision-ledger.sha256.json'), sanitize({
    files: records.map((record) => ({
      file: `decision-${String(record.sequence).padStart(4, '0')}.json`,
      sequence: record.sequence,
      sha256: simpleRecordHash(record),
    })),
  }));
  await fs.writeFile(
    path.join(target, 'decisions-summary.jsonl'),
    `${records.map((record) => JSON.stringify(sanitize(decisionSummary(record)))).join('\n')}\n`,
    { mode: 0o600 }
  );
  await fs.writeFile(
    path.join(target, 'rejections.jsonl'),
    `${rejections.map((item) => JSON.stringify(sanitize(item))).join('\n')}${rejections.length ? '\n' : ''}`,
    { mode: 0o600 }
  );
  await fs.writeFile(
    path.join(target, 'controller-events.jsonl'),
    `${controllerEvents.map((item) => JSON.stringify(sanitize(item))).join('\n')}${controllerEvents.length ? '\n' : ''}`,
    { mode: 0o600 }
  );
  await fs.writeFile(
    path.join(target, 'observed-events.jsonl'),
    `${observedEvents.map((item) => JSON.stringify(sanitize(item))).join('\n')}${observedEvents.length ? '\n' : ''}`,
    { mode: 0o600 }
  );
  await fs.writeFile(
    path.join(target, 'timeline.jsonl'),
    `${timeline.map((item) => JSON.stringify(sanitize(item))).join('\n')}${timeline.length ? '\n' : ''}`,
    { mode: 0o600 }
  );
  await writeJson(
    path.join(target, 'proxy-runtime', 'proxy-state.json'),
    sanitize(proxyState)
  );
  await fs.writeFile(
    path.join(target, 'proxy-runtime', 'proxy-events.jsonl'),
    `${proxyEvents.map((item) => JSON.stringify(sanitize(item))).join('\n')}${proxyEvents.length ? '\n' : ''}`,
    { mode: 0o600 }
  );
  if (proxyWaiting) {
    await writeJson(
      path.join(target, 'proxy-runtime', 'proxy-waiting.json'),
      sanitize(proxyWaiting)
    );
  }
  if (currentBinding) {
    await writeJson(
      path.join(target, 'proxy-runtime', 'task-bindings.json'),
      sanitize(currentBinding)
    );
  }
  await fs.writeFile(
    path.join(target, 'prompt.txt'),
    `${initialPrompt({ recipient: session.recipient })}`,
    { mode: 0o600 }
  );
  const rawStderr = await readIf(path.join(live, 'observed', 'dsh-stderr.log'), '');
  const sanitizedStderr = sanitizeStrings(rawStderr, roots)
    .replace(/\b[0-9a-f-]{36}\b/gi, '<UUID>')
    .slice(0, 32_768);
  await fs.writeFile(
    path.join(target, 'dsh-stderr.log'),
    `${sanitizedStderr}${sanitizedStderr.length >= 32_768 ? '\n<truncated at 32768 characters>\n' : ''}`,
    { mode: 0o600 }
  );

  const outputNames = [
    'run-summary.json',
    'verification.json',
    'environment.json',
    'letters.json',
    'deliverables.json',
    'decision-ledger.sha256.json',
    'decisions-summary.jsonl',
    'rejections.jsonl',
    'controller-events.jsonl',
    'observed-events.jsonl',
    'timeline.jsonl',
    'proxy-runtime/proxy-state.json',
    'proxy-runtime/proxy-events.jsonl',
    'proxy-runtime/proxy-waiting.json',
    'proxy-runtime/task-bindings.json',
    'prompt.txt',
    'dsh-stderr.log',
  ];
  const hashes = [];
  for (const name of outputNames) {
    const raw = await readIf(path.join(target, name), null);
    if (raw === null) continue;
    hashes.push({ path: name, sha256: sha256(raw), bytes: Buffer.byteLength(raw, 'utf8') });
  }
  await writeJson(path.join(target, 'files.sha256.json'), { files: hashes });
  await writeJson(path.join(live, 'control', 'collected.json'), {
    sessionId: session.sessionId,
    runtimeEvidence: target,
    collectedAt: iso(),
    collectedAtEpoch: Date.now(),
    files: hashes.length + 1,
  });
  return {
    target,
    sessionId: session.sessionId,
    structureConsistent: verification.structureConsistent,
    failedChecks: verification.problems.map((item) => item.key),
    facts: verification.facts,
    acceptanceFacts: verification.acceptanceFacts,
    verificationNote: verification.note,
  };
}
