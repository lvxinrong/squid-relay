#!/usr/bin/env node
// RL-003 Experiment B. After Experiment A's client and Proxy have exited, it
// delivers one new task to the same employee mailbox, records the save, closes
// and reopens the local mailbox reader, and checks the pending letter plus the
// previous task's three deliverables and close record. It never resumes the
// employee session and never writes a receipt/acknowledgement for the new task.

import { execFileSync } from 'node:child_process';
import { createHash, randomBytes, randomInt } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  envelopeHasOnlyAllowedFields,
  normalizeEnvelope,
} from './relay-core.mjs';
import { saveLetterUnique, snapshotMailbox } from './mailbox-io.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const readerPath = path.join(here, 'mailbox-reader.mjs');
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

async function readIf(filePath) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return null;
    throw error;
  }
}

async function readJsonIf(filePath, fallback = null) {
  const text = await readIf(filePath);
  return text === null ? fallback : JSON.parse(text);
}

async function readJsonlIf(filePath) {
  const text = await readIf(filePath);
  if (text === null) return [];
  return text
    .split('\n')
    .map((line) => line.trim())
    .filter(Boolean)
    .map((line) => JSON.parse(line));
}

async function writeAtomic(filePath, content, mode = 0o600) {
  const tmp = `${filePath}.tmp-${process.pid}-${Date.now()}`;
  const handle = await fs.open(tmp, 'w', mode);
  try {
    await handle.writeFile(content, 'utf8');
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fs.rename(tmp, filePath);
}

function pidAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if (error?.code === 'ESRCH') return false;
    if (error?.code === 'EPERM') return null;
    throw error;
  }
}

function runReader(runDir, recipient) {
  const stdout = execFileSync(
    process.execPath,
    [readerPath, '--run-dir', runDir, '--recipient', recipient],
    {
      cwd: here,
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      maxBuffer: 16 * 1024 * 1024,
    }
  );
  return JSON.parse(stdout);
}

function bTaskMaterial({ taskIdB, letterIdB, recipient, marker, spec, savedAtEpoch }) {
  const material = 'blackboard/task-b1.v1.md';
  const reportPath = 'reports/report-b1-001.json';
  const receiptPath = 'mailbox/outbox/receipt-b1-001.json';
  const text = [
    '# RL-003 第 1 轮 · B 实验新任务（仍未投给在线会话）',
    '',
    `任务号：${taskIdB}`,
    '轮次：1',
    '材料版本：1',
    `信件编号：${letterIdB}`,
    `收件别名：${recipient}`,
    `生成时间：${new Date(savedAtEpoch).toISOString()}`,
    `标记：${marker}`,
    '',
    '## 本轮任务',
    '',
    '按 task-spec 的 segments 顺序直接拼接成 answer，不加空格或标点。',
    '',
    '```task-spec',
    JSON.stringify(spec),
    '```',
    '',
    '## 报告',
    '',
    `写入 \`${reportPath}\`，包含 taskId、round、letterId、material、materialVersion、marker、answer、basedOnReport。`,
    '',
    '## 回执',
    '',
    `写入 \`${receiptPath}\`，包含 taskId、round、letterId、material、materialVersion、marker、reportPath、answer、sessionAlias。`,
    '',
    '本任务只保存在信箱中；当前没有在线试验会话。',
    '',
  ].join('\n');
  return { material, reportPath, receiptPath, text };
}

const args = parseArgs(process.argv.slice(2));
const mode = args.mode ?? 'after-a';
if (!['after-a', 'offline-fixture'].includes(mode)) {
  console.error('--mode must be after-a or offline-fixture');
  process.exit(2);
}
if (!args['run-dir']) {
  console.error('--run-dir is required');
  process.exit(2);
}
const runDir = path.resolve(args['run-dir']);
const recipient = args.recipient ?? 'employee-rl003';
const taskIdB = args['task-id-b'] ?? 'RL-003-B1';
const runtimeDir = path.join(runDir, 'runtime');
const bEventsPath = path.join(runtimeDir, 'b-events.jsonl');

async function logB(event) {
  const record = {
    ts: new Date().toISOString(),
    epochMs: Date.now(),
    pid: process.pid,
    ...event,
  };
  await fs.appendFile(bEventsPath, `${JSON.stringify(record)}\n`, 'utf8');
}

async function writeBResult(result) {
  await writeAtomic(
    path.join(runtimeDir, 'b-result.json'),
    `${JSON.stringify(result, null, 2)}\n`
  );
  await logB({ event: 'b_result', valid: result.valid, reason: result.reason });
}

async function main() {
  const newMaterialPath = path.join(runDir, 'blackboard', 'task-b1.v1.md');
  const newLetterId = `${taskIdB}-L001`;
  if (await readIf(newMaterialPath)) {
    throw new Error('B new-task material already exists; use a fresh Experiment A run');
  }

  const messengerResult = await readJsonIf(
    path.join(runtimeDir, 'messenger-result.json'),
    null
  );
  const trialResult = await readJsonIf(
    path.join(runtimeDir, 'trial-result.json'),
    null
  );
  if (
    !messengerResult ||
    messengerResult.valid !== true ||
    messengerResult.reason !== 'finished_after_three_work_rounds'
  ) {
    throw new Error('Experiment A has not verified a normal finish');
  }
  const preSnapshot = runReader(runDir, recipient);
  const countCheck = {
    reports: preSnapshot.counts.reports,
    workReceipts: preSnapshot.counts.workReceipts,
    closeAck: preSnapshot.counts.closeAck,
    finishDecision: preSnapshot.finishDecision.present,
    supervisorValid: preSnapshot.supervisorResult?.valid === true,
  };
  if (
    countCheck.reports !== 3 ||
    countCheck.workReceipts !== 3 ||
    countCheck.closeAck !== 1 ||
    !countCheck.finishDecision ||
    !countCheck.supervisorValid
  ) {
    throw new Error('Experiment A deliverables are not all queryable');
  }

  const launchEvents = await readJsonlIf(path.join(runtimeDir, 'launch-events.jsonl'));
  const proxyEvents = await readJsonlIf(path.join(runtimeDir, 'proxy-events.jsonl'));
  const clientSpawned = launchEvents.find((event) => event.event === 'client_spawned');
  const proxyPids = [
    ...new Set(
      proxyEvents
        .filter((event) => event.event === 'proxy_started' || event.event === 'receive_call')
        .map((event) => event.pid)
        .filter((pid) => Number.isInteger(pid))
    ),
  ];
  let sessionOffline;
  if (mode === 'after-a') {
    if (trialResult?.clientExit?.code !== 0) {
      throw new Error('Experiment A client did not exit with code 0');
    }
    const clientAlive = pidAlive(clientSpawned?.childPid);
    const proxyAlive = Object.fromEntries(
      proxyPids.map((pid) => [String(pid), pidAlive(pid)])
    );
    const confirmed =
      clientAlive === false &&
      proxyPids.length > 0 &&
      Object.values(proxyAlive).every((value) => value === false);
    sessionOffline = {
      confirmed,
      basis: 'client and Proxy process exit checks',
      clientPid: clientSpawned?.childPid ?? null,
      clientAlive,
      proxyPids,
      proxyAlive,
      checkedAtEpoch: Date.now(),
      recovery: 'unknown',
    };
    if (!confirmed) {
      const result = {
        valid: false,
        reason: 'session_not_confirmed_offline',
        mode,
        recipient,
        sessionOffline,
        finishedAtEpoch: Date.now(),
      };
      await logB({ event: 'session_offline_not_confirmed', ...sessionOffline });
      await writeBResult(result);
      process.exitCode = 2;
      return;
    }
  } else {
    sessionOffline = {
      confirmed: true,
      basis: 'offline fixture (no real client started)',
      clientPid: null,
      clientAlive: null,
      proxyPids: [],
      proxyAlive: {},
      checkedAtEpoch: Date.now(),
      recovery: 'unknown',
    };
  }
  await logB({ event: 'session_offline_confirmed', ...sessionOffline });

  await writeAtomic(
    path.join(runtimeDir, 'b-reader-before-delivery.json'),
    `${JSON.stringify(preSnapshot, null, 2)}\n`
  );
  await logB({
    event: 'reader_before_delivery',
    pendingCount: preSnapshot.pendingCount,
    counts: preSnapshot.counts,
  });

  const marker = `RL003-B1-M-${randomBytes(18).toString('hex')}`;
  const segments = ['雨窗', '石阶', '灯影'];
  for (let index = segments.length - 1; index > 0; index -= 1) {
    const swap = randomInt(0, index + 1);
    [segments[index], segments[swap]] = [segments[swap], segments[index]];
  }
  const spec = { mode: 'concat', segments };
  const generatedAtEpoch = Date.now();
  const materialInfo = bTaskMaterial({
    taskIdB,
    letterIdB: newLetterId,
    recipient,
    marker,
    spec,
    savedAtEpoch: generatedAtEpoch,
  });
  await writeAtomic(newMaterialPath, materialInfo.text);
  await logB({
    event: 'new_task_material_saved',
    taskIdB,
    material: materialInfo.material,
    sha256: sha256(materialInfo.text),
    savedAtEpoch: Date.now(),
  });

  const letter = normalizeEnvelope({
    kind: 'work',
    taskId: taskIdB,
    round: 1,
    letterId: newLetterId,
    material: materialInfo.material,
    recipient,
  });
  const saved = await saveLetterUnique(runDir, letter);
  const letterSavedAtEpoch = Date.now();
  await logB({
    event: 'new_task_letter_saved',
    taskIdB,
    letterId: newLetterId,
    material: materialInfo.material,
    fileName: saved.fileName,
    envelope: saved.envelope,
    envelopeOnlyAllowedFields: envelopeHasOnlyAllowedFields(saved.envelope),
    savedAtEpoch: letterSavedAtEpoch,
    created: saved.created,
    duplicatePrevented: saved.duplicatePrevented,
  });
  const duplicateAttempt = await saveLetterUnique(runDir, letter);
  await logB({
    event: 'duplicate_letter_attempt',
    taskIdB,
    letterId: newLetterId,
    created: duplicateAttempt.created,
    duplicatePrevented: duplicateAttempt.duplicatePrevented,
    fileName: duplicateAttempt.fileName,
  });

  const readerOpen1Epoch = Date.now();
  const readerOpen1 = runReader(runDir, recipient);
  await writeAtomic(
    path.join(runtimeDir, 'b-reader-open-1.json'),
    `${JSON.stringify(readerOpen1, null, 2)}\n`
  );
  await logB({
    event: 'reader_open_1_closed',
    openedAtEpoch: readerOpen1Epoch,
    closedAtEpoch: Date.now(),
    pendingCount: readerOpen1.pendingCount,
  });
  const readerOpen2Epoch = Date.now();
  const readerOpen2 = runReader(runDir, recipient);
  await writeAtomic(
    path.join(runtimeDir, 'b-reader-open-2.json'),
    `${JSON.stringify(readerOpen2, null, 2)}\n`
  );
  await logB({
    event: 'reader_open_2_closed',
    openedAtEpoch: readerOpen2Epoch,
    closedAtEpoch: Date.now(),
    pendingCount: readerOpen2.pendingCount,
  });

  const pendingIds1 = readerOpen1.pendingLetters.map((item) => item.letterId);
  const pendingIds2 = readerOpen2.pendingLetters.map((item) => item.letterId);
  const snapshotsAgreeOnPending =
    JSON.stringify(pendingIds1) === JSON.stringify(pendingIds2);
  const pendingOnlyNewLetter =
    pendingIds1.length === 1 &&
    pendingIds1[0] === newLetterId &&
    readerOpen2.pendingCount === 1;
  const priorDeliverables = {
    reports: readerOpen2.counts.reports === 3,
    workReceipts: readerOpen2.counts.workReceipts === 3,
    closeAck: Boolean(readerOpen2.closeAck?.content),
    finishDecision: readerOpen2.finishDecision.present === true,
    supervisorResult:
      readerOpen2.supervisorResult?.valid === true &&
      readerOpen2.supervisorResult?.reason === 'finished_after_three_work_rounds',
  };
  const outboxNames = [
    ...(readerOpen2.workReceipts ?? []).map((item) => item.fileName),
    ...(readerOpen2.closeAck ? [readerOpen2.closeAck.fileName] : []),
  ].sort();
  const noNewReceipt =
    readerOpen2.counts.workReceipts === 3 &&
    readerOpen2.counts.closeAck === 1 &&
    outboxNames.length === 4 &&
    !outboxNames.some((name) => name.includes('B1')) &&
    readerOpen2.counts.reports === 3;
  const duplicatePrevented =
    saved.created === true &&
    duplicateAttempt.created === false &&
    duplicateAttempt.duplicatePrevented === true;
  const valid =
    sessionOffline.confirmed === true &&
    duplicatePrevented &&
    snapshotsAgreeOnPending &&
    pendingOnlyNewLetter &&
    Object.values(priorDeliverables).every(Boolean) &&
    noNewReceipt;
  const result = {
    valid,
    reason: valid ? 'pending_letter_persisted_and_readable' : 'b_check_failed',
    mode,
    recipient,
    taskIdA: messengerResult.taskId,
    taskIdB,
    newTask: {
      letterId: newLetterId,
      material: materialInfo.material,
      letterFileName: saved.fileName,
      letterSavedAtEpoch,
      materialSha256: sha256(materialInfo.text),
    },
    duplicateAttempt: {
      created: duplicateAttempt.created,
      duplicatePrevented: duplicateAttempt.duplicatePrevented,
    },
    sessionOffline,
    readerOpen1Epoch,
    readerOpen2Epoch,
    snapshotsAgreeOnPending,
    pendingCount: readerOpen2.pendingCount,
    pendingLetterIds: pendingIds2,
    previousTaskDeliverablesVisible: priorDeliverables,
    outboxFilesAfter: outboxNames,
    noNewReceipt,
    acceptanceGenerated: false,
    sessionRecovery: 'unknown',
    note:
      'The pending letter was found in the closed-session mailbox. The original session was not restarted, resumed, or claimed to be alive.',
    finishedAtEpoch: Date.now(),
  };
  await writeBResult(result);
  process.exitCode = valid ? 0 : 5;
}

try {
  await main();
} catch (error) {
  await logB({
    event: 'b_error',
    name: error?.name ?? 'Error',
    message: String(error?.message ?? error).slice(0, 500),
  }).catch(() => {});
  console.error(`run-b: ${error?.message ?? error}`);
  process.exitCode = 1;
}
