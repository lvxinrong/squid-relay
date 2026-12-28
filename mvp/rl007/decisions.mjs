// RL-007 explicit dynamic round/decision engine.
//
// The real CLI labels decisions as 老墨（Codex 会话）. Offline drill sessions
// (session.simulation === true) get a distinct simulated-superior label. There
// is no automatic decision path: dispatch, revision, finish and hold all run
// only when one of these exported commands is invoked explicitly.

import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import {
  normalizeEnvelope,
  normalizeTaskBindings,
} from '../rl003/relay-core.mjs';
import { savePilotLetter } from '../rl006/messenger.mjs';
import {
  CLOSE_ACK_REL,
  MAX_WORK_ROUNDS,
  receiptPath,
  reportPath,
} from './config.mjs';
import {
  SAME_JSON,
  appendJsonl,
  deciderFor,
  processAlive,
  readIf,
  readJsonIf,
  readProxyState,
  readSession,
  resolveInside,
  sha256,
  writeJson,
} from './store.mjs';

export const DECISION_SCHEMA = 'relay-rl007-decision/v1';
const DECISION_FILE_RE = /^decision-(\d+)\.json$/;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class DecisionError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = 'DecisionError';
    this.code = code;
    this.details = details;
  }
}

async function fileInfo(absolutePath) {
  const stat = await fs.stat(absolutePath);
  if (!stat.isFile()) throw new Error(`not a file: ${absolutePath}`);
  const raw = await fs.readFile(absolutePath);
  return {
    sha256: sha256(raw),
    bytes: raw.length,
  };
}
async function materialInfo(session, relative) {
  if (typeof relative !== 'string' || relative.trim() === '') {
    throw new DecisionError('material_required', 'a material path is required');
  }
  let absolute;
  try {
    absolute = resolveInside(session.board, relative);
  } catch (error) {
    throw new DecisionError(
      'material_invalid',
      `material must be a file inside the trial board: ${relative}: ${String(error?.message ?? error)}`
    );
  }
  let info;
  try {
    info = await fileInfo(absolute);
  } catch (error) {
    throw new DecisionError(
      'material_not_found',
      `material file cannot be read: ${relative}: ${String(error?.message ?? error)}`
    );
  }
  const normalized = path.relative(session.board, absolute).split(path.sep).join('/');
  if (info.bytes === 0) {
    throw new DecisionError('material_empty', `material is empty: ${normalized}`);
  }
  return { path: normalized, sha256: info.sha256, bytes: info.bytes };
}
function evidenceAbsolute(session, ref) {
  if (typeof ref !== 'string' || ref.trim() === '') {
    throw new DecisionError('evidence_required', 'evidence path cannot be empty');
  }
  return path.isAbsolute(ref) ? ref : path.resolve(session.board, ref);
}
async function evidenceInfo(session, refs) {
  const out = [];
  for (const ref of refs ?? []) {
    const absolute = evidenceAbsolute(session, ref);
    let info;
    try {
      info = await fileInfo(absolute);
    } catch (error) {
      throw new DecisionError(
        'evidence_not_found',
        `evidence file cannot be read: ${ref}: ${String(error?.message ?? error)}`
      );
    }
    out.push({ ref, sha256: info.sha256, bytes: info.bytes });
  }
  out.sort((left, right) => left.ref.localeCompare(right.ref));
  return out;
}
function cleanReason(value, fallback = null) {
  if (value === undefined || value === null || value === '') return fallback;
  return String(value).trim();
}
function requireReason(value) {
  const reason = cleanReason(value);
  if (!reason) {
    throw new DecisionError('reason_required', 'a non-empty reason is required');
  }
  return reason;
}
function requireEvidence(evidence) {
  if (!Array.isArray(evidence) || evidence.length === 0) {
    throw new DecisionError(
      'evidence_required',
      'at least one existing evidence reference is required'
    );
  }
}

export async function readDecisionRecords(session) {
  let names = [];
  try {
    names = await fs.readdir(session.decisions);
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const records = [];
  for (const name of names.filter((item) => DECISION_FILE_RE.test(item)).sort()) {
    const record = await readJsonIf(path.join(session.decisions, name), null);
    if (!record) continue;
    records.push({ ...record, file: name });
  }
  records.sort((left, right) => left.sequence - right.sequence);
  return records;
}
export function deriveLedger(records) {
  const last = records.at(-1) ?? null;
  let terminal = null;
  for (let index = 0; index < records.length; index += 1) {
    const record = records[index];
    if (['finish', 'hold'].includes(record.action)) {
      if (index !== records.length - 1) {
        throw new DecisionError(
          'corrupt_ledger',
          'a decision record exists after a terminal decision'
        );
      }
      terminal = record;
    }
  }
  const latestWork =
    [...records]
      .reverse()
      .find((record) => ['dispatch', 'revise'].includes(record.action)) ?? null;
  return {
    records,
    last,
    terminal,
    accepted: terminal?.action === 'finish',
    held: terminal?.action === 'hold',
    latestWork,
    revisionCount: records.filter((record) => record.action === 'revise').length,
    dispatchCount: records.filter((record) => record.action === 'dispatch').length,
  };
}
export function latestWorkRecord(records) {
  return deriveLedger(records).latestWork;
}
function nextSequence(records) {
  return records.reduce((max, record) => Math.max(max, record.sequence ?? 0), 0) + 1;
}
function nextLetterId(records) {
  let max = 0;
  for (const record of records) {
    const match = /^RL-007-L(\d+)$/.exec(record.outgoing?.letterId ?? '');
    if (match) max = Math.max(max, Number(match[1]));
  }
  return `RL-007-L${String(max + 1).padStart(3, '0')}`;
}
function safeLetterFileName(letterId) {
  return `letter-${letterId.replace(/[^A-Za-z0-9._-]/g, '_')}.json`;
}
function outgoingLetterText(letter) {
  return `${JSON.stringify(normalizeEnvelope(letter), null, 2)}\n`;
}
function makeWorkEnvelope(session, round, letterId, material) {
  return {
    kind: 'work',
    taskId: session.taskId,
    round,
    letterId,
    material,
    recipient: session.recipient,
  };
}
function makeFinishEnvelope(session, round, letterId, material, decision) {
  return {
    kind: 'finish',
    taskId: session.taskId,
    round,
    letterId,
    material,
    recipient: session.recipient,
    decision,
  };
}
function outgoingFromEnvelope(envelope) {
  const normalized = normalizeEnvelope(envelope);
  const text = outgoingLetterText(envelope);
  return {
    ...normalized,
    fileName: safeLetterFileName(normalized.letterId),
    sha256: sha256(text),
    bytes: Buffer.byteLength(text, 'utf8'),
  };
}

export function bindingFromRecords(session, records) {
  const ledger = deriveLedger(records);
  if (ledger.held) {
    const raw = {
      version: 2,
      recipient: session.recipient,
      tasks: [{ taskId: session.taskId, workRounds: [] }],
    };
    normalizeTaskBindings(raw, session.recipient);
    return raw;
  }
  const workRounds = [];
  let finish = null;
  for (const record of records) {
    if (record.action === 'dispatch') {
      workRounds.push({
        round: record.outgoing.round,
        material: record.outgoing.material,
      });
    } else if (record.action === 'revise') {
      workRounds.push({
        round: record.outgoing.round,
        material: record.outgoing.material,
      });
    } else if (record.action === 'finish') {
      finish = {
        round: record.reviewedVersion.round,
        material: record.outgoing.material,
        decision: record.outgoing.decision,
      };
    }
  }
  const task = { taskId: session.taskId, workRounds };
  if (finish) task.finish = finish;
  const raw = {
    version: 2,
    recipient: session.recipient,
    tasks: [task],
  };
  normalizeTaskBindings(raw, session.recipient);
  return raw;
}
async function writeBinding(session, records) {
  const binding = bindingFromRecords(session, records);
  await writeJson(
    path.join(session.liveDir, 'proxy-runtime', 'task-bindings.json'),
    binding
  );
  return binding;
}
async function ensureLetter(session, record) {
  if (!record.outgoing) return null;
  // outgoing also records materialSha256/materialBytes for replay checks, but
  // the inbox envelope may contain only the fixed work/finish fields.
  const envelope = normalizeEnvelope(record.outgoing);
  return savePilotLetter({
    pilotDir: session.board,
    letter: envelope,
    sender: record.decider.label,
    tempDir: path.join(session.liveDir, 'proxy-runtime'),
  });
}
async function ensureArtifacts(session, records, record) {
  const binding = await writeBinding(session, records);
  const letter = await ensureLetter(session, record);
  if (record.action === 'hold') {
    await writeJson(
      path.join(session.liveDir, 'control', 'stop.json'),
      {
        reason: 'hold',
        signalId: record.signalId,
        taskId: session.taskId,
        requestedAtEpoch: Date.now(),
        requestedBy: record.decider.label,
      }
    );
  }
  return { binding, letter };
}

export async function checkDelivery(session, proxyState, workRecord) {
  if (!workRecord || !['dispatch', 'revise'].includes(workRecord.action)) {
    return {
      valid: false,
      code: 'no_work_authorized',
      message: 'no work record is available',
      reviewedVersion: null,
    };
  }
  const round = workRecord.outgoing.round;
  const taskState = proxyState?.tasks?.[session.taskId] ?? null;
  const receiptRelative = receiptPath(round);
  const reportRelative = reportPath(round);
  const receiptAbsolute = path.join(session.board, receiptRelative);
  const reportAbsolute = path.join(session.board, reportRelative);
  const workLetterRelative = `inbox/${workRecord.outgoing.fileName}`;
  const workLetterAbsolute = path.join(session.board, workLetterRelative);
  let receiptRaw = null;
  let receipt = null;
  let receiptStat = null;
  try {
    receiptStat = await fs.stat(receiptAbsolute);
    receiptRaw = await fs.readFile(receiptAbsolute);
    try {
      receipt = JSON.parse(receiptRaw.toString('utf8'));
    } catch {
      receipt = null;
    }
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  let reportStat = null;
  let reportRaw = null;
  try {
    reportStat = await fs.stat(reportAbsolute);
    reportRaw = await fs.readFile(reportAbsolute);
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  let workLetterRaw = null;
  try {
    workLetterRaw = await fs.readFile(workLetterAbsolute);
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const checks = {
    workAuthorized: true,
    roundMatchesAuthorized: workRecord.outgoing.kind === 'work',
    delivered:
      taskState?.maxDeliveredWorkRound === round &&
      taskState?.finished !== true,
    workLetterConsumed: (proxyState?.consumedLetterIds ?? []).includes(
      workRecord.outgoing.letterId
    ),
    workLetterPresent:
      workLetterRaw !== null &&
      sha256(workLetterRaw) === workRecord.outgoing.sha256,
    receiptPresent: receiptRaw !== null,
    receiptJson: receipt !== null && typeof receipt === 'object',
    receiptTask: receipt?.taskId === session.taskId,
    receiptRound: receipt?.round === round,
    receiptLetter: receipt?.letterId === workRecord.outgoing.letterId,
    receiptMaterial: receipt?.material === workRecord.outgoing.material,
    receiptReportPath: receipt?.reportPath === reportRelative,
    receiptSessionAlias: receipt?.sessionAlias === session.recipient,
    reportPresent: reportStat?.isFile() === true,
    reportNonEmpty: reportStat?.size > 0,
  };
  let code = null;
  let message = null;
  const fail = (nextCode, nextMessage) => {
    if (code === null) {
      code = nextCode;
      message = nextMessage;
    }
  };
  if (!checks.roundMatchesAuthorized) fail('not_work_letter', 'record is not a work authorization');
  if (!checks.delivered) fail('awaiting_delivery', `round ${round} has not been delivered`);
  if (!checks.workLetterConsumed) fail('work_letter_not_consumed', 'work letter has not been consumed');
  if (!checks.workLetterPresent) fail('work_letter_file_changed', 'stored work letter is missing or changed');
  if (!checks.receiptPresent) fail('receipt_missing', `missing ${receiptRelative}`);
  else if (!checks.receiptJson) fail('receipt_invalid', `receipt is not JSON: ${receiptRelative}`);
  else if (
    !checks.receiptTask ||
    !checks.receiptRound ||
    !checks.receiptLetter ||
    !checks.receiptMaterial ||
    !checks.receiptReportPath ||
    !checks.receiptSessionAlias
  ) {
    fail('receipt_mismatch', `receipt fields do not match round ${round}`);
  }
  if (!checks.reportPresent) fail('report_missing', `missing ${reportRelative}`);
  else if (!checks.reportNonEmpty) fail('report_empty', `empty report: ${reportRelative}`);

  const reviewedVersion = {
    round,
    workLetter: {
      letterId: workRecord.outgoing.letterId,
      fileName: workRecord.outgoing.fileName,
      material: workRecord.outgoing.material,
      sha256: workLetterRaw ? sha256(workLetterRaw) : null,
      present: workLetterRaw !== null,
    },
    report: {
      path: reportRelative,
      present: reportStat?.isFile() === true,
      sha256: reportRaw ? sha256(reportRaw) : null,
      bytes: reportRaw?.length ?? null,
    },
    receipt: {
      path: receiptRelative,
      present: receiptRaw !== null,
      sha256: receiptRaw ? sha256(receiptRaw) : null,
      bytes: receiptRaw?.length ?? null,
    },
    complete: code === null,
    status: code ?? 'complete',
    checks,
  };
  return {
    valid: code === null,
    code,
    message,
    checks,
    reviewedVersion,
  };
}
export async function inspectLatestDelivery(liveDir, round = null) {
  const session = await readSession(liveDir);
  const records = await readDecisionRecords(session);
  const ledger = deriveLedger(records);
  const workRecord = ledger.latestWork;
  const proxyState = await readProxyState(liveDir);
  if (!workRecord) {
    return { session, records, ledger, proxyState, delivery: null };
  }
  const delivery = await checkDelivery(session, proxyState, workRecord);
  return {
    session,
    records,
    ledger,
    proxyState,
    workRecord,
    delivery,
    requestedRound: round,
  };
}

function intentFor({ action, round = null, material = null, decision = null, reason, evidence }) {
  return {
    action,
    round,
    material,
    decision,
    reason,
    evidence: [...(evidence ?? [])].sort(),
  };
}
async function verifyRecordedArtifacts(session, record) {
  const mismatches = [];
  const checkFile = async (label, absolute, expected) => {
    if (!absolute || !expected) return;
    try {
      const info = await fileInfo(absolute);
      if (info.sha256 !== expected) mismatches.push(label);
    } catch {
      mismatches.push(label);
    }
  };
  const reviewed = record.reviewedVersion;
  if (reviewed?.report?.present) {
    await checkFile('reviewedReport', path.join(session.board, reviewed.report.path), reviewed.report.sha256);
  }
  if (reviewed?.receipt?.present) {
    await checkFile('reviewedReceipt', path.join(session.board, reviewed.receipt.path), reviewed.receipt.sha256);
  }
  if (reviewed?.workLetter?.present) {
    await checkFile('reviewedWorkLetter', path.join(session.board, 'inbox', reviewed.workLetter.fileName), reviewed.workLetter.sha256);
  }
  if (record.outgoing?.material) {
    const absolute = resolveInside(session.board, record.outgoing.material);
    await checkFile('outgoingMaterial', absolute, record.outgoing.materialSha256);
  }
  for (const evidence of record.evidence ?? []) {
    await checkFile(`evidence:${evidence.ref}`, evidenceAbsolute(session, evidence.ref), evidence.sha256);
  }
  if (mismatches.length > 0) {
    throw new DecisionError(
      'recorded_files_changed',
      `recorded files are missing or changed: ${mismatches.join(', ')}`
    );
  }
}

async function withDecisionLock(session, fn) {
  const lockPath = path.join(session.decisions, '.decision-lock');
  let handle = null;
  const started = Date.now();
  while (Date.now() - started < 5000) {
    try {
      handle = await fs.open(lockPath, 'wx', 0o600);
      break;
    } catch (error) {
      if (error?.code !== 'EEXIST') throw error;
      try {
        const stat = await fs.stat(lockPath);
        if (Date.now() - stat.mtimeMs > 60_000) {
          await fs.rm(lockPath, { force: true });
          continue;
        }
      } catch {
        // The lock owner may have just released it.
      }
      await sleep(50);
    }
  }
  if (!handle) {
    throw new DecisionError(
      'decision_busy',
      'another decision command holds the decision lock'
    );
  }
  try {
    return await fn();
  } finally {
    await handle.close();
    await fs.rm(lockPath, { force: true });
  }
}
async function recordRejection(session, details, error) {
  await appendJsonl(path.join(session.decisions, 'rejections.jsonl'), {
    at: new Date().toISOString(),
    atEpoch: Date.now(),
    event: 'decision_rejected',
    taskId: session.taskId,
    decider: deciderFor(session).label,
    simulation: session.simulation === true,
    ...details,
    code: error.code ?? 'error',
    message: error.message,
  });
}
async function recordReplay(session, record, error = null) {
  await appendJsonl(path.join(session.decisions, 'rejections.jsonl'), {
    at: new Date().toISOString(),
    atEpoch: Date.now(),
    event: 'decision_replay_ignored',
    taskId: record.taskId,
    signalId: record.signalId,
    action: record.action,
    decider: record.decider?.label ?? deciderFor(session).label,
    simulation: session.simulation === true,
    code: error?.code ?? 'already_applied',
    message: error?.message ?? 'duplicate submission has no additional effect',
  });
}

function assertActive(session) {
  const phase = session.state?.phase;
  if (!['starting', 'running', 'ready'].includes(phase)) {
    throw new DecisionError(
      'session_not_active',
      `session is not active (phase=${phase}); start it first or use hold`
    );
  }
  if (!session.simulation && !processAlive(session.state?.dshPid)) {
    throw new DecisionError(
      'session_process_missing',
      'the recorded DSH process is not alive; use hold or cleanup'
    );
  }
}
async function replayExisting(session, records, existing, intent) {
  if (!SAME_JSON(existing.intent, intent)) {
    throw new DecisionError(
      'signal_conflict',
      `signalId ${existing.signalId} was already used with different content`
    );
  }
  await verifyRecordedArtifacts(session, existing);
  await ensureArtifacts(session, records, existing);
  await recordReplay(session, existing);
  return {
    applied: false,
    duplicate: true,
    replayIgnored: true,
    record: existing,
  };
}
function chooseSignalId(records, sequence, requested) {
  if (requested !== undefined && requested !== null && requested !== '') {
    const value = String(requested);
    if (records.some((record) => record.signalId === value)) {
      throw new DecisionError('signal_conflict', `signalId already in use: ${value}`);
    }
    return value;
  }
  let candidate = `RL007-SIG-${String(sequence).padStart(4, '0')}`;
  let suffix = 1;
  while (records.some((record) => record.signalId === candidate)) {
    candidate = `RL007-SIG-${String(sequence).padStart(4, '0')}-${suffix}`;
    suffix += 1;
  }
  return candidate;
}

export async function dispatchTask({
  liveDir,
  material,
  reason = 'initial task assignment',
  evidence = [],
  signalId = null,
}) {
  const live = path.resolve(liveDir);
  const session = await readSession(live);
  const action = 'dispatch';
  try {
    return await withDecisionLock(session, async () => {
      const current = await readSession(live);
      const records = await readDecisionRecords(current);
      const materialMeta = await materialInfo(current, material);
      const reasonValue = cleanReason(reason, 'initial task assignment');
      const intent = intentFor({
        action,
        material: materialMeta.path,
        reason: reasonValue,
        evidence,
      });
      const existing = signalId
        ? records.find((record) => record.signalId === String(signalId))
        : null;
      if (existing) return replayExisting(current, records, existing, intent);
      assertActive(current);
      if (records.length > 0) {
        throw new DecisionError(
          'task_already_dispatched',
          'an initial task has already been dispatched in this session'
        );
      }
      const evidenceMeta = await evidenceInfo(current, evidence);
      const sequence = nextSequence(records);
      const newSignal = chooseSignalId(records, sequence, signalId);
      const letter = makeWorkEnvelope(current, 1, nextLetterId(records), materialMeta.path);
      const outgoing = outgoingFromEnvelope(letter);
      const decider = deciderFor(current);
      const record = {
        schema: DECISION_SCHEMA,
        sequence,
        signalId: newSignal,
        taskId: current.taskId,
        sessionId: current.sessionId,
        action,
        decider,
        simulation: current.simulation === true,
        createdAt: new Date().toISOString(),
        createdAtEpoch: Date.now(),
        reason: reasonValue,
        evidence: evidenceMeta,
        reviewedVersion: null,
        outgoing: {
          ...outgoing,
          materialSha256: materialMeta.sha256,
          materialBytes: materialMeta.bytes,
        },
        acceptance: null,
        nextRound: null,
        decision: null,
        intent,
      };
      await writeJson(
        path.join(current.decisions, `decision-${String(sequence).padStart(4, '0')}.json`),
        record
      );
      await ensureArtifacts(current, [...records, record], record);
      return {
        applied: true,
        duplicate: false,
        record,
        signalId: record.signalId,
        letterId: record.outgoing.letterId,
      };
    });
  } catch (error) {
    if (error instanceof DecisionError) {
      await recordRejection(session, { action, signalId, round: 1 }, error);
    }
    throw error;
  }
}

export async function decideTask({
  liveDir,
  action,
  round,
  material,
  decision = null,
  reason,
  evidence,
  signalId = null,
}) {
  if (!['revise', 'finish'].includes(action)) {
    throw new DecisionError('unsupported_action', `unsupported decision action: ${action}`);
  }
  const live = path.resolve(liveDir);
  const session = await readSession(live);
  try {
    return await withDecisionLock(session, async () => {
      const current = await readSession(live);
      const records = await readDecisionRecords(current);
      const materialMeta = await materialInfo(current, material);
      const reasonValue = requireReason(reason);
      requireEvidence(evidence);
      const numericRound = Number(round);
      if (!Number.isInteger(numericRound) || numericRound < 1) {
        throw new DecisionError('round_required', 'a positive integer --round is required');
      }
      const decisionText = action === 'finish' ? cleanReason(decision) : null;
      if (action === 'finish' && !decisionText) {
        throw new DecisionError(
          'decision_required',
          'a non-empty --decision is required for finish'
        );
      }
      const intent = intentFor({
        action,
        round: numericRound,
        material: materialMeta.path,
        decision: decisionText,
        reason: reasonValue,
        evidence,
      });
      const existing = signalId
        ? records.find((record) => record.signalId === String(signalId))
        : null;
      if (existing) return replayExisting(current, records, existing, intent);
      assertActive(current);
      const ledger = deriveLedger(records);
      if (ledger.terminal) {
        throw new DecisionError(
          'session_terminal',
          `session already has a terminal ${ledger.terminal.action} decision`
        );
      }
      const workRecord = ledger.latestWork;
      if (!workRecord) {
        throw new DecisionError('no_work_authorized', 'no work has been authorized yet');
      }
      if (workRecord.outgoing.round !== numericRound) {
        throw new DecisionError(
          'round_is_not_current',
          `decision targets round ${numericRound}, but the current authorized round is ${workRecord.outgoing.round}`
        );
      }
      const proxyState = await readProxyState(live);
      const delivery = await checkDelivery(current, proxyState, workRecord);
      if (!delivery.valid) {
        throw new DecisionError(
          delivery.code ?? 'delivery_invalid',
          delivery.message ?? 'reviewed delivery is not complete and consistent'
        );
      }
      const evidenceMeta = await evidenceInfo(current, evidence);
      const sequence = nextSequence(records);
      const newSignal = chooseSignalId(records, sequence, signalId);
      const decider = deciderFor(current);
      let record;
      if (action === 'revise') {
        if (numericRound >= MAX_WORK_ROUNDS) {
          throw new DecisionError(
            'three_unpassed_requires_hold',
            `three unsuccessful rounds require hold; round ${numericRound} cannot be revised again`
          );
        }
        const letter = makeWorkEnvelope(
          current,
          numericRound + 1,
          nextLetterId(records),
          materialMeta.path
        );
        const outgoing = outgoingFromEnvelope(letter);
        record = {
          schema: DECISION_SCHEMA,
          sequence,
          signalId: newSignal,
          taskId: current.taskId,
          sessionId: current.sessionId,
          action,
          decider,
          simulation: current.simulation === true,
          createdAt: new Date().toISOString(),
          createdAtEpoch: Date.now(),
          reason: reasonValue,
          evidence: evidenceMeta,
          reviewedVersion: delivery.reviewedVersion,
          outgoing: {
            ...outgoing,
            materialSha256: materialMeta.sha256,
            materialBytes: materialMeta.bytes,
          },
          acceptance: 'not-accepted',
          nextRound: numericRound + 1,
          decision: 'revise',
          intent,
        };
      } else {
        const letter = makeFinishEnvelope(
          current,
          numericRound,
          nextLetterId(records),
          materialMeta.path,
          decisionText
        );
        const outgoing = outgoingFromEnvelope(letter);
        record = {
          schema: DECISION_SCHEMA,
          sequence,
          signalId: newSignal,
          taskId: current.taskId,
          sessionId: current.sessionId,
          action,
          decider,
          simulation: current.simulation === true,
          createdAt: new Date().toISOString(),
          createdAtEpoch: Date.now(),
          reason: reasonValue,
          evidence: evidenceMeta,
          reviewedVersion: delivery.reviewedVersion,
          outgoing: {
            ...outgoing,
            materialSha256: materialMeta.sha256,
            materialBytes: materialMeta.bytes,
          },
          acceptance: 'accepted',
          nextRound: null,
          decision: decisionText,
          intent,
        };
      }
      await writeJson(
        path.join(current.decisions, `decision-${String(sequence).padStart(4, '0')}.json`),
        record
      );
      await ensureArtifacts(current, [...records, record], record);
      return {
        applied: true,
        duplicate: false,
        record,
        signalId: record.signalId,
        letterId: record.outgoing.letterId,
      };
    });
  } catch (error) {
    if (error instanceof DecisionError) {
      await recordRejection(session, { action, signalId, round }, error);
    }
    throw error;
  }
}

export async function holdTask({
  liveDir,
  round = null,
  reason,
  evidence,
  signalId = null,
}) {
  const live = path.resolve(liveDir);
  const session = await readSession(live);
  const action = 'hold';
  try {
    return await withDecisionLock(session, async () => {
      const current = await readSession(live);
      const records = await readDecisionRecords(current);
      const reasonValue = requireReason(reason);
      requireEvidence(evidence);
      const ledger = deriveLedger(records);
      const latestWork = ledger.latestWork;
      const numericRound =
        round !== null && round !== undefined
          ? Number(round)
          : latestWork?.outgoing.round ?? 0;
      if (!Number.isInteger(numericRound) || numericRound < 0) {
        throw new DecisionError('round_invalid', '--round must be a non-negative integer');
      }
      if (round !== null && round !== undefined && latestWork && numericRound !== latestWork.outgoing.round) {
        throw new DecisionError(
          'round_is_not_current',
          `hold targets round ${numericRound}, but the latest authorized round is ${latestWork.outgoing.round}`
        );
      }
      const intent = intentFor({
        action,
        round: numericRound,
        reason: reasonValue,
        evidence,
      });
      const existing = signalId
        ? records.find((record) => record.signalId === String(signalId))
        : null;
      if (existing) return replayExisting(current, records, existing, intent);
      if (ledger.terminal) {
        throw new DecisionError(
          'session_terminal',
          `session already has a terminal ${ledger.terminal.action} decision`
        );
      }
      const evidenceMeta = await evidenceInfo(current, evidence);
      const sequence = nextSequence(records);
      const newSignal = chooseSignalId(records, sequence, signalId);
      let reviewedVersion = null;
      if (latestWork) {
        const proxyState = await readProxyState(live);
        const delivery = await checkDelivery(current, proxyState, latestWork);
        reviewedVersion = delivery.reviewedVersion;
      } else {
        reviewedVersion = null;
      }
      const record = {
        schema: DECISION_SCHEMA,
        sequence,
        signalId: newSignal,
        taskId: current.taskId,
        sessionId: current.sessionId,
        action,
        decider: deciderFor(current),
        simulation: current.simulation === true,
        createdAt: new Date().toISOString(),
        createdAtEpoch: Date.now(),
        reason: reasonValue,
        evidence: evidenceMeta,
        reviewedVersion,
        outgoing: null,
        acceptance: 'held',
        nextRound: null,
        decision: 'hold',
        intent,
      };
      await writeJson(
        path.join(current.decisions, `decision-${String(sequence).padStart(4, '0')}.json`),
        record
      );
      await ensureArtifacts(current, [...records, record], record);
      return {
        applied: true,
        duplicate: false,
        record,
        signalId: record.signalId,
      };
    });
  } catch (error) {
    if (error instanceof DecisionError) {
      await recordRejection(session, { action, signalId, round }, error);
    }
    throw error;
  }
}

export async function describeDecisionRecords(session) {
  const records = await readDecisionRecords(session);
  const ledger = deriveLedger(records);
  return {
    ledger,
    records,
  };
}

export { CLOSE_ACK_REL, readIf };
