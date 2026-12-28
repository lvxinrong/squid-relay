#!/usr/bin/env node
// Sanitize and independently check RL-003 Experiment B evidence.

import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  envelopeHasOnlyAllowedFields,
  normalizeEnvelope,
} from './relay-core.mjs';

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

function cleanText(text) {
  if (typeof text !== 'string') return text;
  return text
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

const args = parseArgs(process.argv.slice(2));
if (!args['run-dir'] || !args['out-dir']) {
  console.error('--run-dir and --out-dir are required');
  process.exit(2);
}
const runDir = path.resolve(args['run-dir']);
const outDir = path.resolve(args['out-dir']);
const artifactsDir = path.join(outDir, 'artifacts');
const runtimeDir = path.join(runDir, 'runtime');

const bResult = await readJsonIf(path.join(runtimeDir, 'b-result.json'), null);
const bEvents = await readJsonlIf(path.join(runtimeDir, 'b-events.jsonl'));
const readerBefore = await readJsonIf(
  path.join(runtimeDir, 'b-reader-before-delivery.json'),
  null
);
const readerOpen1 = await readJsonIf(
  path.join(runtimeDir, 'b-reader-open-1.json'),
  null
);
const readerOpen2 = await readJsonIf(
  path.join(runtimeDir, 'b-reader-open-2.json'),
  null
);

const newTask = bResult?.newTask ?? {};
const newLetterId = newTask.letterId;
const newMaterialText = await readIf(
  path.join(runDir, 'blackboard', 'task-b1.v1.md'),
  ''
);
const newLetterText = await readIf(
  path.join(
    runDir,
    'mailbox',
    'inbox',
    newTask.letterFileName ?? 'letter-RL-003-B1-L001.json'
  ),
  ''
);
let newLetter = null;
try {
  newLetter = normalizeEnvelope(JSON.parse(newLetterText));
} catch {
  newLetter = null;
}
let newLetterRaw = null;
try {
  newLetterRaw = JSON.parse(newLetterText);
} catch {
  newLetterRaw = null;
}
const newMarker = newMaterialText.match(/^标记：(.+)$/m)?.[1]?.trim() ?? null;
const newLetterHasNoMarker =
  newMarker !== null &&
  !newLetterText.includes(newMarker) &&
  !JSON.stringify(newLetter ?? {}).includes(newMarker);

const pending1 = readerOpen1?.pendingLetters ?? [];
const pending2 = readerOpen2?.pendingLetters ?? [];
const pendingIds1 = pending1.map((letter) => letter.letterId);
const pendingIds2 = pending2.map((letter) => letter.letterId);
const snapshotsAgreeOnPending = JSON.stringify(pendingIds1) === JSON.stringify(pendingIds2);
const pendingOnlyNewLetter =
  pendingIds1.length === 1 &&
  pendingIds1[0] === newLetterId &&
  pendingIds2.length === 1 &&
  pendingIds2[0] === newLetterId &&
  pending1[0]?.kind === 'work' &&
  pending1[0]?.recipient === bResult?.recipient;

const previousTask = readerOpen2?.supervisorResult;
const previousTaskVisible = {
  reports: readerOpen2?.counts?.reports === 3,
  workReceipts: readerOpen2?.counts?.workReceipts === 3,
  closeAck: Boolean(readerOpen2?.closeAck?.content),
  finishDecision: readerOpen2?.finishDecision?.present === true,
  supervisorValid:
    previousTask?.valid === true &&
    previousTask?.reason === 'finished_after_three_work_rounds',
};
const previousTaskVisibleBothOpens =
  JSON.stringify(readerOpen1?.counts) === JSON.stringify(readerOpen2?.counts) &&
  JSON.stringify(readerOpen1?.closeAck?.content) ===
    JSON.stringify(readerOpen2?.closeAck?.content);
const outboxNames = [
  ...(readerOpen2?.workReceipts ?? []).map((item) => item.fileName),
  ...(readerOpen2?.closeAck ? [readerOpen2.closeAck.fileName] : []),
].sort();
const outboxNamesBefore = [
  ...(readerBefore?.workReceipts ?? []).map((item) => item.fileName),
  ...(readerBefore?.closeAck ? [readerBefore.closeAck.fileName] : []),
].sort();
const noNewReceipt =
  readerOpen2?.counts?.workReceipts === 3 &&
  readerOpen2?.counts?.closeAck === 1 &&
  readerOpen2?.counts?.reports === 3 &&
  JSON.stringify(outboxNames) === JSON.stringify(outboxNamesBefore) &&
  !outboxNames.some((name) => name.includes('B1')) &&
  !(readerOpen2?.workReceipts ?? []).some((receipt) =>
    JSON.stringify(receipt.content ?? {}).includes(newLetterId)
  );
const sessionOfflineConfirmed =
  bResult?.sessionOffline?.confirmed === true &&
  (bResult?.mode === 'offline-fixture' ||
    (bResult?.sessionOffline?.clientAlive === false &&
      Object.values(bResult?.sessionOffline?.proxyAlive ?? {}).length > 0 &&
      Object.values(bResult?.sessionOffline?.proxyAlive ?? {}).every(
        (value) => value === false
      )));
const duplicatePrevented =
  bResult?.duplicateAttempt?.created === false &&
  bResult?.duplicateAttempt?.duplicatePrevented === true;
const noFourthAReport =
  readerOpen2?.counts?.reports === 3 &&
  !(readerOpen2?.reports ?? []).some((report) =>
    String(report.fileName).includes('b1')
  );
const newLetterOnlyAllowedFields =
  newLetterRaw !== null &&
  envelopeHasOnlyAllowedFields(newLetterRaw) &&
  newLetter?.taskId === bResult?.taskIdB &&
  newLetter?.round === 1 &&
  newLetter?.letterId === newLetterId &&
  newLetter?.kind === 'work' &&
  newLetter?.recipient === bResult?.recipient &&
  newLetter?.material === newTask.material;
const newTaskMaterialExists = newMaterialText.length > 0 &&
  sha256(newMaterialText) === newTask.materialSha256;

const primaryChecks = {
  bResultValid:
    bResult?.valid === true &&
    bResult?.reason === 'pending_letter_persisted_and_readable',
  sessionOfflineConfirmed,
  sessionRecoveryUnknown: bResult?.sessionRecovery === 'unknown',
  duplicatePrevented,
  snapshotsAgreeOnPending,
  pendingOnlyNewLetter,
  previousTaskVisible: Object.values(previousTaskVisible).every(Boolean),
  previousTaskVisibleBothOpens,
  noNewReceipt,
  noFourthAReport,
  newLetterOnlyAllowedFields,
  newLetterHasNoMarker,
  newTaskMaterialExists,
  acceptanceNotGenerated: bResult?.acceptanceGenerated === false,
};
const outcome = Object.values(primaryChecks).every(Boolean) ? 'pass' : 'not-pass';

const verification = {
  generatedAt: new Date().toISOString(),
  mode: 'B',
  outcome,
  taskIdA: bResult?.taskIdA ?? null,
  taskIdB: bResult?.taskIdB ?? null,
  recipient: bResult?.recipient ?? null,
  newPendingLetter: {
    letterId: newLetterId ?? null,
    material: newTask.material ?? null,
    savedAtEpoch: newTask.letterSavedAtEpoch ?? null,
    markerSha256: newMarker ? sha256(newMarker) : null,
    letterEnvelope: newLetter,
  },
  sessionOffline: bResult?.sessionOffline ?? null,
  sessionRecovery: 'unknown',
  reader: {
    beforeDeliveryPendingCount: readerBefore?.pendingCount ?? null,
    open1Epoch: bResult?.readerOpen1Epoch ?? null,
    open2Epoch: bResult?.readerOpen2Epoch ?? null,
    open1PendingIds: pendingIds1,
    open2PendingIds: pendingIds2,
    pendingCount: readerOpen2?.pendingCount ?? null,
    previousTaskCounts: readerOpen2?.counts ?? null,
    outboxFiles: outboxNames,
  },
  previousTaskDeliverablesVisible: previousTaskVisible,
  primaryChecks,
  note:
    'The pending letter was read from the disk mailbox after the client and Proxy exited. No original-session recovery or delivery receipt was fabricated.',
  environment: {
    os: {
      platform: os.platform(),
      release: os.release(),
      arch: os.arch(),
    },
    node: process.version,
    timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
  },
};

await fs.mkdir(artifactsDir, { recursive: true });
await writeJson(path.join(outDir, 'verification.json'), verification);
await writeJson(
  path.join(outDir, 'b-result.json'),
  cleanDeep(bResult ?? {})
);
await writeText(
  path.join(outDir, 'b-events.jsonl'),
  bEvents.map((event) => JSON.stringify(cleanDeep(event))).join('\n') + '\n'
);
for (const [name, value] of [
  ['reader-before-delivery.json', readerBefore],
  ['reader-open-1.json', readerOpen1],
  ['reader-open-2.json', readerOpen2],
]) {
  await writeJson(path.join(outDir, name), cleanDeep(value ?? {}));
}
await writeText(
  path.join(artifactsDir, 'task-b1.v1.md'),
  cleanText(newMaterialText)
);
await writeText(
  path.join(artifactsDir, newTask.letterFileName ?? 'letter-new.json'),
  cleanText(newLetterText)
);
const summary = [
  '# RL-003 Experiment B evidence slice',
  '',
  `- Outcome: **${outcome}**`,
  `- Mode: ${bResult?.mode ?? 'unknown'}`,
  `- Recipient: ${bResult?.recipient ?? 'unknown'}`,
  `- New pending task / letter: ${bResult?.taskIdB ?? 'unknown'} / ${newLetterId ?? 'unknown'}`,
  `- Saved at epoch: ${newTask.letterSavedAtEpoch ?? 'unknown'}`,
  `- Duplicate save prevented: ${duplicatePrevented}`,
  `- Pending count after reader reopen: ${readerOpen2?.pendingCount ?? 'unknown'}`,
  `- Previous task reports / receipts / close ack: ${readerOpen2?.counts?.reports ?? 'unknown'} / ${readerOpen2?.counts?.workReceipts ?? 'unknown'} / ${readerOpen2?.counts?.closeAck ?? 'unknown'}`,
  `- Original session recovery: ${bResult?.sessionRecovery ?? 'unknown'}`,
  '',
  'The new letter is pending in the closed-session mailbox. No new receipt, report, or acceptance was generated.',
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
      newLetterId,
      pendingCount: readerOpen2?.pendingCount ?? null,
      previousTaskCounts: readerOpen2?.counts ?? null,
    },
    null,
    2
  )
);
