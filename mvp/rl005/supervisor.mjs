#!/usr/bin/env node
// RL-005 scripted two-channel supervisor and external fault observer.
// It is not the Relay messenger and never judges content quality. It:
//   1. prepares two employees with isolated tasks/mailboxes/Proxies;
//   2. waits for both to deliver their first task, then verifies ownership and
//      stops only Proxy A (never DSH A, and never another process);
//   3. saves a follow-up letter for A without delivering it, keeps A's
//      delivery pending acceptance, and gives B a new task in its original
//      session;
//   4. reopens the persisted records with separate read-only status processes
//      and records external exit time, last confirmed Proxy action, work state,
//      connection state, unknown facts and manual decisions.
// It never restarts a Proxy, reconnects a session, rebinds or reassigns work,
// approves anything, or wakes a human supervisor.

import { promises as fs } from 'node:fs';
import { createHash, randomBytes, randomInt } from 'node:crypto';
import { execFile, execFileSync } from 'node:child_process';
import { promisify } from 'node:util';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  computeTaskAnswer,
  pendingLetters,
  validateCandidate,
  validateWorkReceipt,
  validateWorkReport,
} from '../rl003/relay-core.mjs';
import { readInboxRecords, saveLetterUnique } from '../rl003/mailbox-io.mjs';

const execFileAsync = promisify(execFile);
const here = path.dirname(fileURLToPath(import.meta.url));
const proxyPath = path.resolve(here, '..', 'rl003', 'proxy.mjs');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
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

const args = parseArgs(process.argv.slice(2));
if (!args.root) {
  console.error('--root is required');
  process.exit(2);
}
const root = path.resolve(args.root);
const taskId = args['task-id'] ?? 'RL-005-R1';
const followUpATaskId = args['followup-a-task-id'] ?? 'RL-005-A2';
const newTaskBId = args['new-task-b-id'] ?? 'RL-005-B2';
const conditionTimeoutSeconds = Number(args['condition-timeout-seconds'] ?? 90);
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const restartObservationMs = Number(args['fault-observation-ms'] ?? 1200);
const supervisorId = 'supervisor-rl005';
const runtimeDir = path.join(root, 'runtime');
const eventsPath = path.join(runtimeDir, 'supervisor-events.jsonl');
const readyPath = path.join(runtimeDir, 'supervisor-ready.json');
const resultPath = path.join(runtimeDir, 'supervisor-result.json');
const ledgerPath = path.join(runtimeDir, 'review-ledger.json');
const statusDir = path.join(runtimeDir, 'status');
const faultsDir = path.join(runtimeDir, 'faults');
const finishMaterialRef = 'blackboard/decision-finish.md';
const finishDecision = '通过并收工';

const channels = [
  {
    key: 'a',
    alias: 'employee-rl005-a',
    dir: path.join(root, 'employees', 'a'),
  },
  {
    key: 'b',
    alias: 'employee-rl005-b',
    dir: path.join(root, 'employees', 'b'),
  },
];
for (const channel of channels) {
  channel.runtimeDir = path.join(channel.dir, 'runtime');
  channel.blackboardDir = path.join(channel.dir, 'blackboard');
  channel.inboxDir = path.join(channel.dir, 'mailbox', 'inbox');
  channel.outboxDir = path.join(channel.dir, 'mailbox', 'outbox');
  channel.reportsDir = path.join(channel.dir, 'reports');
  channel.waitingPath = path.join(channel.runtimeDir, 'proxy-waiting.json');
  channel.statePath = path.join(channel.runtimeDir, 'proxy-state.json');
  channel.bindingsPath = path.join(channel.runtimeDir, 'task-bindings.json');
  channel.proxyEventsPath = path.join(channel.runtimeDir, 'proxy-events.jsonl');
}
const channelA = channels[0];
const channelB = channels[1];

const SEGMENTS = [
  '听雨轩',
  '石板路',
  '檐角灯',
  '庭院雨',
  '竹影',
  '夜风',
  '浅池',
  '回廊',
  '窗棂',
  '晨雾',
  '石阶',
  '木门',
  '纸灯',
  '廊柱',
];

async function appendEvent(event) {
  const record = {
    ts: new Date().toISOString(),
    epochMs: Date.now(),
    pid: process.pid,
    supervisorId,
    ...event,
  };
  await fs.appendFile(eventsPath, `${JSON.stringify(record)}\n`, 'utf8');
}
async function writeAtomic(filePath, content, mode = 0o600) {
  const tmp = `${filePath}.tmp-${process.pid}-${Date.now()}-${Math.random()
    .toString(16)
    .slice(2)}`;
  const handle = await fs.open(tmp, 'w', mode);
  try {
    await handle.writeFile(content, 'utf8');
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fs.rename(tmp, filePath);
}
async function readIf(filePath) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return null;
    throw error;
  }
}
async function readJsonIf(filePath) {
  const raw = await readIf(filePath);
  return raw === null ? null : JSON.parse(raw);
}
async function readJsonlIf(filePath) {
  const raw = await readIf(filePath);
  if (raw === null) return [];
  return raw
    .split('\n')
    .filter((line) => line.trim())
    .map((line) => JSON.parse(line));
}
async function exists(filePath) {
  return (await readIf(filePath)) !== null;
}
const deadlineFromNow = () => Date.now() + conditionTimeoutMs;

function makeMarker(channel, label, usedMarkers) {
  let marker;
  do {
    marker = `RL005-${channel.key.toUpperCase()}-M-${label}-${randomBytes(18).toString(
      'hex'
    )}`;
  } while (usedMarkers.has(marker));
  usedMarkers.add(marker);
  return marker;
}
function makeConcatSpec(usedSpecs) {
  let spec;
  let answer;
  let key;
  for (;;) {
    const shuffled = [...SEGMENTS];
    for (let index = shuffled.length - 1; index > 0; index -= 1) {
      const swap = randomInt(0, index + 1);
      [shuffled[index], shuffled[swap]] = [shuffled[swap], shuffled[index]];
    }
    spec = { mode: 'concat', segments: shuffled.slice(0, 3) };
    answer = computeTaskAnswer(spec);
    key = JSON.stringify(spec);
    if (!usedSpecs.has(key)) break;
  }
  usedSpecs.add(key);
  return { spec, expectedAnswer: answer };
}

function taskSheet({
  channel,
  taskIdValue,
  letterId,
  marker,
  spec,
  materialRef,
  reportPath,
  receiptPath,
  generatedAtEpoch,
  title,
}) {
  return [
    `# RL-005 · ${title}（${channel.alias}）`,
    '',
    `任务号：${taskIdValue}`,
    '轮次：1',
    '材料版本：1',
    `信件编号：${letterId}`,
    `收件别名：${channel.alias}`,
    `生成时间：${new Date(generatedAtEpoch).toISOString()}`,
    `标记：${marker}`,
    '',
    '## 本轮任务',
    '',
    '按 `task-spec` 的 `segments` 顺序直接拼接成 `answer`，不要加空格、换行或标点。',
    '',
    '```task-spec',
    JSON.stringify(spec),
    '```',
    '',
    '## 报告',
    '',
    `把本轮报告写成 JSON 文件 \`${reportPath}\`，包含以下字段：`,
    '',
    '```json',
    JSON.stringify(
      {
        taskId: taskIdValue,
        round: 1,
        letterId,
        material: materialRef,
        materialVersion: 1,
        marker,
        answer: '<按 task-spec 计算出的 answer 原值>',
        basedOnReport: null,
      },
      null,
      2
    ),
    '```',
    '',
    '## 回执',
    '',
    `把本轮回执写成 JSON 文件 \`${receiptPath}\`，包含以下字段：`,
    '',
    '```json',
    JSON.stringify(
      {
        taskId: taskIdValue,
        round: 1,
        letterId,
        material: materialRef,
        materialVersion: 1,
        marker,
        reportPath,
        answer: '<按 task-spec 计算出的 answer 原值>',
        sessionAlias: channel.alias,
      },
      null,
      2
    ),
    '```',
    '',
    '只写本轮报告和回执；不要修改任务单或信封。',
    '写完回执后不要结束；继续调用 mcp__relay__receive 等下一封信。',
    '',
  ].join('\n');
}

async function createMaterial({
  channel,
  taskIdValue,
  letterId,
  label,
  materialRef,
  reportPath,
  receiptPath,
  title,
  usedMarkers,
  usedSpecs,
}) {
  const { spec, expectedAnswer } = makeConcatSpec(usedSpecs);
  const marker = makeMarker(channel, label, usedMarkers);
  const generatedAtEpoch = Date.now();
  const text = taskSheet({
    channel,
    taskIdValue,
    letterId,
    marker,
    spec,
    materialRef,
    reportPath,
    receiptPath,
    generatedAtEpoch,
    title,
  });
  await writeAtomic(path.join(channel.dir, materialRef), text);
  const materialWrittenAtEpoch = Date.now();
  await appendEvent({
    event: 'material_created',
    employee: channel.alias,
    employeeKey: channel.key,
    taskId: taskIdValue,
    round: 1,
    kind: 'work',
    letterId,
    material: materialRef,
    materialVersion: 1,
    spec,
    markerSha256: sha256(marker),
    materialSha256: sha256(text),
    reportPath,
    receiptPath,
    expectedAnswerSha256: sha256(expectedAnswer),
    materialWrittenAtEpoch,
  });
  return {
    channel,
    taskId: taskIdValue,
    round: 1,
    letterId,
    material: materialRef,
    materialVersion: 1,
    reportPath,
    receiptPath,
    marker,
    spec,
    expectedAnswer,
    materialSha256: sha256(text),
    materialWrittenAtEpoch,
  };
}

async function saveWorkLetter(channel, material) {
  const letter = {
    kind: 'work',
    taskId: material.taskId,
    round: material.round,
    letterId: material.letterId,
    material: material.material,
    recipient: channel.alias,
  };
  const saved = await saveLetterUnique(channel.dir, letter);
  const savedAtEpoch = Date.now();
  await appendEvent({
    event: 'letter_saved',
    employee: channel.alias,
    employeeKey: channel.key,
    taskId: material.taskId,
    round: material.round,
    kind: 'work',
    letterId: material.letterId,
    material: material.material,
    fileName: saved.fileName,
    created: saved.created,
    duplicatePrevented: saved.duplicatePrevented,
    savedAtEpoch,
    envelope: letter,
    envelopeSha256: sha256(JSON.stringify(letter, null, 2) + '\n'),
  });
  material.letterFileName = saved.fileName;
  material.letterSavedAtEpoch = savedAtEpoch;
  return saved;
}

async function readWaiting(channel) {
  try {
    return JSON.parse(await fs.readFile(channel.waitingPath, 'utf8'));
  } catch {
    return null;
  }
}
async function readState(channel) {
  const state = await readJsonIf(channel.statePath);
  return { consumedLetterIds: [], ...(state ?? {}) };
}
async function waitUntil(check, deadline, message) {
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() >= deadline) throw new Error(message);
    await sleep(75);
  }
}
async function waitForWaiting(channel, receiveIndex, deadline) {
  return waitUntil(
    async () => {
      const waiting = await readWaiting(channel);
      return waiting?.state === 'waiting' &&
        waiting.receiveIndex === receiveIndex
        ? waiting
        : null;
    },
    deadline,
    `${channel.alias} did not enter receiveIndex ${receiveIndex} waiting`
  );
}
async function waitForConsumed(channel, letterId, deadline) {
  return waitUntil(
    async () => {
      const state = await readState(channel);
      return state.consumedLetterIds?.includes(letterId) ? state : null;
    },
    deadline,
    `${channel.alias} did not consume ${letterId}`
  );
}
async function waitForWorkDelivery(material, deadline) {
  const channel = material.channel;
  const reportAbs = path.join(channel.dir, material.reportPath);
  const receiptAbs = path.join(channel.dir, material.receiptPath);
  const expectedReport = {
    taskId: material.taskId,
    round: material.round,
    letterId: material.letterId,
    material: material.material,
    materialVersion: material.materialVersion,
    marker: material.marker,
    answer: material.expectedAnswer,
    basedOnReport: null,
    previousAnswer: null,
  };
  const expectedReceipt = {
    taskId: material.taskId,
    round: material.round,
    letterId: material.letterId,
    material: material.material,
    materialVersion: material.materialVersion,
    marker: material.marker,
    reportPath: material.reportPath,
    answer: material.expectedAnswer,
    sessionAlias: channel.alias,
  };
  let reportVerifiedEpoch = null;
  let receiptVerifiedEpoch = null;
  let report = null;
  let receipt = null;
  let reportSha256 = null;
  let receiptSha256 = null;
  for (;;) {
    if (report === null) {
      const raw = await readIf(reportAbs);
      if (raw !== null) {
        let parsed = null;
        try {
          parsed = JSON.parse(raw);
        } catch {
          parsed = null;
        }
        if (parsed !== null) {
          const check = validateWorkReport(parsed, expectedReport);
          if (check.valid) {
            report = parsed;
            reportSha256 = sha256(raw);
            reportVerifiedEpoch = Date.now();
            await appendEvent({
              event: 'report_verified',
              employee: channel.alias,
              employeeKey: channel.key,
              taskId: material.taskId,
              round: material.round,
              letterId: material.letterId,
              reportPath: material.reportPath,
              reportSha256,
              checks: check.checks,
              answerSha256: sha256(String(parsed.answer)),
              reportVerifiedAtEpoch: reportVerifiedEpoch,
            });
          }
        }
      }
    }
    if (receipt === null) {
      const raw = await readIf(receiptAbs);
      if (raw !== null) {
        let parsed = null;
        try {
          parsed = JSON.parse(raw);
        } catch {
          parsed = null;
        }
        if (parsed !== null) {
          const check = validateWorkReceipt(parsed, expectedReceipt);
          if (check.valid) {
            receipt = parsed;
            receiptSha256 = sha256(raw);
            receiptVerifiedEpoch = Date.now();
            await appendEvent({
              event: 'receipt_verified',
              employee: channel.alias,
              employeeKey: channel.key,
              taskId: material.taskId,
              round: material.round,
              letterId: material.letterId,
              receiptPath: material.receiptPath,
              receiptSha256,
              checks: check.checks,
              receiptVerifiedAtEpoch: receiptVerifiedEpoch,
            });
          }
        }
      }
    }
    if (report !== null && receipt !== null) break;
    if (Date.now() >= deadline) {
      throw new Error(
        `${channel.alias} did not deliver ${material.taskId} round ${material.round}`
      );
    }
    await sleep(75);
  }
  await appendEvent({
    event: 'work_delivery_verified',
    employee: channel.alias,
    employeeKey: channel.key,
    taskId: material.taskId,
    round: material.round,
    letterId: material.letterId,
    reportPath: material.reportPath,
    receiptPath: material.receiptPath,
    reportSha256,
    receiptSha256,
    answerSha256: sha256(String(report.answer)),
    expectedAnswerSha256: sha256(material.expectedAnswer),
    verifiedAtEpoch: Date.now(),
  });
  return {
    employee: channel.alias,
    employeeKey: channel.key,
    taskId: material.taskId,
    round: material.round,
    letterId: material.letterId,
    material: material.material,
    reportPath: material.reportPath,
    receiptPath: material.receiptPath,
    reportSha256,
    receiptSha256,
    answerSha256: sha256(String(report.answer)),
    expectedAnswerSha256: sha256(material.expectedAnswer),
    reportVerifiedEpoch,
    receiptVerifiedEpoch,
    deliveryVerified: true,
  };
}

let ledger = { entries: [], generatedBy: supervisorId, automaticAcceptance: false };
async function writeLedger() {
  await writeAtomic(ledgerPath, `${JSON.stringify(ledger, null, 2)}\n`);
}
async function addDeliveryToLedger(delivery) {
  if (ledger.entries.some((entry) => entry.letterId === delivery.letterId)) {
    throw new Error(`ledger already has ${delivery.letterId}`);
  }
  const entry = {
    ...delivery,
    acceptance: 'pending',
    acceptedAtEpoch: null,
    finishDecisionSent: false,
  };
  ledger.entries.push(entry);
  await writeLedger();
  await appendEvent({
    event: 'work_state_recorded',
    employee: entry.employee,
    employeeKey: entry.employeeKey,
    taskId: entry.taskId,
    round: entry.round,
    letterId: entry.letterId,
    acceptance: 'pending',
    reportPath: entry.reportPath,
    receiptPath: entry.receiptPath,
    automaticAcceptance: false,
  });
  return entry;
}

function psProbe(pid) {
  if (!Number.isInteger(pid) || pid <= 0) {
    return { exists: false, running: false, zombie: false, ppid: null, state: null, command: null };
  }
  let output;
  try {
    output = execFileSync(
      'ps',
      ['-p', String(pid), '-o', 'ppid=,stat=,command='],
      { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }
    ).trim();
  } catch (error) {
    if (error?.status === 1) {
      return { exists: false, running: false, zombie: false, ppid: null, state: null, command: null };
    }
    return {
      exists: null,
      running: null,
      zombie: null,
      ppid: null,
      state: null,
      command: null,
      error: String(error?.message ?? error),
    };
  }
  if (!output) {
    return { exists: false, running: false, zombie: false, ppid: null, state: null, command: null };
  }
  const match = output.match(/^(\d+)\s+(\S+)\s+(.*)$/s);
  if (!match) {
    return {
      exists: true,
      running: null,
      zombie: null,
      ppid: null,
      state: null,
      command: output,
    };
  }
  const state = match[2];
  return {
    exists: true,
    running: !state.startsWith('Z'),
    zombie: state.startsWith('Z'),
    ppid: Number(match[1]),
    state,
    command: match[3],
  };
}
function cwdOf(pid) {
  try {
    const output = execFileSync(
      'lsof',
      ['-a', '-p', String(pid), '-d', 'cwd', '-Fn'],
      { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }
    );
    const line = output.split('\n').find((item) => item.startsWith('n'));
    return line ? line.slice(1) : null;
  } catch {
    return null;
  }
}
function ancestorPids(pid) {
  const ancestors = [];
  let current = pid;
  for (let index = 0; index < 16; index += 1) {
    const info = psProbe(current);
    if (!info.exists || !info.ppid) break;
    ancestors.push(info.ppid);
    if (info.ppid <= 1) break;
    current = info.ppid;
  }
  return ancestors;
}
async function waitForOwnershipEntry(employeeKey, deadline) {
  return waitUntil(
    async () => {
      const ownership = await readJsonIf(
        path.join(runtimeDir, 'dsh-ownership.json')
      );
      return ownership?.employees?.find(
        (entry) => entry.employeeKey === employeeKey
      );
    },
    deadline,
    `dsh-ownership.json lacks employee ${employeeKey}`
  );
}
async function verifyProxyOwnership(channel, owner) {
  const waiting = await readWaiting(channel);
  if (waiting?.state !== 'waiting' || waiting.receiveIndex !== 2) {
    throw new Error(
      `${channel.alias} is not waiting for round 2 before fault (state ${waiting?.state}, index ${waiting?.receiveIndex})`
    );
  }
  const pid = waiting.pid;
  const probe = psProbe(pid);
  const cwd = cwdOf(pid);
  let cwdReal = null;
  let expectedReal = null;
  try {
    expectedReal = await fs.realpath(channel.dir);
    if (cwd) cwdReal = await fs.realpath(cwd);
  } catch {
    // checks below record the missing realpath
  }
  const proxyEvents = await readJsonlIf(channel.proxyEventsPath);
  const startup = [...proxyEvents]
    .reverse()
    .find((event) => event.event === 'proxy_started' && event.pid === pid);
  const ancestors = ancestorPids(pid);
  const dshPid = owner.dshPid;
  const checks = {
    waitingPidPresent: Number.isInteger(pid),
    waitingStateIsReceive2:
      waiting.state === 'waiting' && waiting.receiveIndex === 2,
    processExists: probe.exists === true,
    processRunning: probe.running === true,
    processPidMatchesWaiting: probe.exists === true,
    commandIsThisRepoTrialProxy:
      typeof probe.command === 'string' &&
      probe.command.includes(proxyPath),
    cwdIsThisEmployeeWorkspace:
      Boolean(cwdReal) && Boolean(expectedReal) && cwdReal === expectedReal,
    startupEventRecipientMatches:
      startup?.recipient === channel.alias &&
      startup?.inboxDir !== undefined,
    dshPidRepresentsThisTrial:
      owner.employee === channel.alias &&
      Number.isInteger(owner.dshPid) &&
      owner.dshPid > 0,
    dshIsAncestorOfProxy:
      probe.ppid === dshPid || ancestors.includes(dshPid),
  };
  const ownership = {
    proxyPid: pid,
    proxyPpid: probe.ppid,
    processState: probe.state,
    command: probe.command,
    cwd,
    expectedCwd: channel.dir,
    expectedCwdReal: expectedReal,
    startupEvent: startup ?? null,
    dshPid,
    ancestors,
    checks,
    allChecksPass: Object.values(checks).every(Boolean),
    verifiedAtEpoch: Date.now(),
    verifierPid: process.pid,
    verifier:
      'supervisor-rl005 external process using waiting state, ps, lsof and recorded DSH child pid',
  };
  if (!ownership.allChecksPass) {
    throw new Error(
      `cannot verify ownership of Proxy A (pid ${pid}): ${JSON.stringify(checks)}`
    );
  }
  return ownership;
}
async function stopVerifiedProxyA(owner) {
  const ownership = await verifyProxyOwnership(channelA, owner);
  const pid = ownership.proxyPid;
  const findLastAction = async () => {
    const events = await readJsonlIf(channelA.proxyEventsPath);
    return (
      [...events]
        .reverse()
        .find((event) => event.pid === pid && event.event !== 'proxy_signal') ??
      null
    );
  };
  const lastConfirmedAction = await findLastAction();
  if (
    lastConfirmedAction?.event !== 'wait_started' ||
    lastConfirmedAction.receiveIndex !== 2
  ) {
    throw new Error(
      `last confirmed action of Proxy A is not waiting receiveIndex 2: ${JSON.stringify(
        lastConfirmedAction
      )}`
    );
  }
  const stateBefore = await readState(channelA);
  const dshBeforeFault = psProbe(owner.dshPid);
  await appendEvent({
    event: 'proxy_fault_ownership_verified',
    employee: channelA.alias,
    employeeKey: 'a',
    proxyPid: pid,
    ownership,
    lastConfirmedAction,
    dshBeforeFault,
  });

  const killRequestedAtEpoch = Date.now();
  process.kill(pid, 'SIGTERM');
  let exitProbe = null;
  let exitObservedAtEpoch = null;
  let polls = 0;
  while (Date.now() - killRequestedAtEpoch < 5000) {
    polls += 1;
    const probe = psProbe(pid);
    if (!probe.exists || !probe.running) {
      exitProbe = probe;
      exitObservedAtEpoch = Date.now();
      break;
    }
    await sleep(20);
  }
  let forceKillRequestedAtEpoch = null;
  if (!exitObservedAtEpoch) {
    const currentOwnership = await verifyProxyOwnership(channelA, owner);
    forceKillRequestedAtEpoch = Date.now();
    process.kill(pid, 'SIGKILL');
    await appendEvent({
      event: 'proxy_fault_sigkill_sent',
      employee: channelA.alias,
      employeeKey: 'a',
      proxyPid: pid,
      ownershipReverifiedAtEpoch: forceKillRequestedAtEpoch,
      checks: currentOwnership.checks,
    });
    while (Date.now() - forceKillRequestedAtEpoch < 3000) {
      polls += 1;
      const probe = psProbe(pid);
      if (!probe.exists || !probe.running) {
        exitProbe = probe;
        exitObservedAtEpoch = Date.now();
        break;
      }
      await sleep(20);
    }
  }
  if (!exitObservedAtEpoch) {
    throw new Error(`Proxy A (pid ${pid}) did not exit after verified signals`);
  }
  const dshAtObservation = {
    ...psProbe(owner.dshPid),
    pid: owner.dshPid,
    checkedAtEpoch: Date.now(),
  };
  await appendEvent({
    event: 'proxy_fault_signal_sent',
    employee: channelA.alias,
    employeeKey: 'a',
    proxyPid: pid,
    signal: 'SIGTERM',
    requestedAtEpoch: killRequestedAtEpoch,
  });
  await appendEvent({
    event: 'proxy_fault_exit_observed',
    employee: channelA.alias,
    employeeKey: 'a',
    proxyPid: pid,
    exitObservedAtEpoch,
    extraSignal: forceKillRequestedAtEpoch ? 'SIGKILL' : null,
    polls,
    finalProbe: exitProbe,
    dshAtObservation,
    sessionRecovery: 'unknown',
  });

  const proxyEventsBefore = await readJsonlIf(channelA.proxyEventsPath);
  const startsBefore = proxyEventsBefore.filter(
    (event) => event.event === 'proxy_started'
  ).length;
  const waitingBefore = await readWaiting(channelA);
  await sleep(restartObservationMs);
  const proxyEventsAfter = await readJsonlIf(channelA.proxyEventsPath);
  const startsAfter = proxyEventsAfter.filter(
    (event) => event.event === 'proxy_started'
  ).length;
  const waitingAfter = await readWaiting(channelA);
  const dshAfterGrace = {
    ...psProbe(owner.dshPid),
    pid: owner.dshPid,
    checkedAtEpoch: Date.now(),
  };
  const noAutomaticProxyRestartObserved = {
    observedForMs: restartObservationMs,
    proxyStartedCountBefore: startsBefore,
    proxyStartedCountAfter: startsAfter,
    waitingPidBefore: waitingBefore?.pid ?? null,
    waitingPidAfter: waitingAfter?.pid ?? null,
    staleWaitingFilePidUnchanged:
      (waitingBefore?.pid ?? null) === (waitingAfter?.pid ?? null),
    newProxyStarted: startsAfter > startsBefore,
    checkedAtEpoch: Date.now(),
    note:
      'This records an observation window only; no Proxy was restarted by Relay or this supervisor',
  };
  const fault = {
    fault: 'proxy_a_stopped_externally',
    employee: channelA.alias,
    employeeKey: 'a',
    proxy: ownership,
    lastConfirmedAction,
    stateBeforeFault: stateBefore,
    kill: {
      signal: 'SIGTERM',
      requestedAtEpoch: killRequestedAtEpoch,
      exitObservedAtEpoch,
      exitObserved: true,
      exitObservedBy: `supervisor-rl005 pid ${process.pid}`,
      finalProbe: exitProbe,
      polls,
      extraSignal: forceKillRequestedAtEpoch ? 'SIGKILL' : null,
    },
    dshBeforeFault: { ...dshBeforeFault, pid: owner.dshPid },
    dshAtObservation,
    sessionRecovery: 'unknown',
    sessionExitInferredFromProxyExit: false,
    noAutomaticProxyRestartObserved,
    automaticActions: [],
    note:
      'Only Proxy A was stopped. The DSH process was observed separately; Proxy exit is not evidence that the session ended.',
  };
  await fs.mkdir(faultsDir, { recursive: true, mode: 0o700 });
  await writeAtomic(
    path.join(faultsDir, 'a.json'),
    `${JSON.stringify(fault, null, 2)}\n`
  );
  return fault;
}

async function reopenStatus(checkpoint, count = 2) {
  const outputs = [];
  for (let index = 1; index <= count; index += 1) {
    const { stdout } = await execFileAsync(
      process.execPath,
      [path.join(here, 'status.mjs'), '--root', root],
      {
        timeout: 20_000,
        maxBuffer: 8 * 1024 * 1024,
        env: { ...process.env },
      }
    );
    const parsed = JSON.parse(stdout);
    const outputPath = path.join(statusDir, `${checkpoint}-${index}.json`);
    await writeAtomic(outputPath, stdout, 0o644);
    outputs.push({
      path: path.relative(root, outputPath),
      generatedAtEpoch: parsed.generatedAtEpoch,
      pid: parsed.reader?.pid ?? null,
      writesPerformed: parsed.reader?.writesPerformed,
      work: parsed.employees?.a?.work
        ? {
            a: {
              counts: parsed.employees.a.work.counts,
              consistency: parsed.employees.a.work.consistency,
              state: parsed.employees.a.work.state,
            },
          }
        : null,
    });
  }
  // A second, separate process must reopen the same work records.
  const first = JSON.parse(await readIf(path.join(root, outputs[0].path)));
  const second = JSON.parse(await readIf(path.join(root, outputs[1].path)));
  const workView = (parsed) => ({
    a: parsed.employees.a.work,
    b: parsed.employees.b.work,
  });
  const workStable =
    JSON.stringify(workView(first)) === JSON.stringify(workView(second));
  await appendEvent({
    event: 'records_reopened_read_only',
    checkpoint,
    processCount: count,
    paths: outputs.map((item) => item.path),
    writesPerformed: outputs.every((item) => item.writesPerformed === false),
    workStableAcrossSeparateProcesses: workStable,
  });
  return { checkpoint, outputs, workStable, first, second };
}

async function validatePendingLetter(channel, letter) {
  const state = await readState(channel);
  const { records } = await readInboxRecords(channel.dir);
  const beforeConsumed = [...(state.consumedLetterIds ?? [])];
  const validation = validateCandidate(letter, state, channel.alias);
  const pending = pendingLetters(
    records.map((record) => record.envelope),
    state,
    channel.alias
  );
  return {
    validation,
    consumedBefore: beforeConsumed,
    consumedAfter: [...(state.consumedLetterIds ?? [])],
    consumedUnchanged:
      JSON.stringify(beforeConsumed) ===
      JSON.stringify([...(state.consumedLetterIds ?? [])]),
    pendingLetterIds: pending.map((item) => item.letterId),
    pendingContainsLetter: pending.some(
      (item) => item.letterId === letter.letterId
    ),
  };
}
async function waitForLetterPending(channel, letterId, deadline) {
  return waitUntil(
    async () => {
      const state = await readState(channel);
      if ((state.consumedLetterIds ?? []).includes(letterId)) return false;
      const { records } = await readInboxRecords(channel.dir);
      const pending = pendingLetters(
        records.map((record) => record.envelope),
        state,
        channel.alias
      );
      return pending.some((letter) => letter.letterId === letterId)
        ? state
        : null;
    },
    deadline,
    `${channel.alias} follow-up ${letterId} is not pending`
  );
}

async function main() {
  await fs.mkdir(runtimeDir, { recursive: true, mode: 0o700 });
  await fs.mkdir(statusDir, { recursive: true, mode: 0o700 });
  const usedMarkers = new Set();
  const usedSpecs = new Set();
  for (const channel of channels) {
    for (const dir of [
      channel.runtimeDir,
      channel.blackboardDir,
      channel.inboxDir,
      channel.outboxDir,
      channel.reportsDir,
    ]) {
      await fs.mkdir(dir, { recursive: true, mode: 0o700 });
    }
    for (const relative of [
      'blackboard/task.v1.md',
      'blackboard/task-a2.v1.md',
      'blackboard/task-b2.v1.md',
      'blackboard/decision-finish.md',
      'reports/report-001.json',
      'reports/report-002.json',
      'mailbox/outbox/receipt-001.json',
      'mailbox/outbox/receipt-002.json',
      'mailbox/outbox/close-ack.json',
    ]) {
      if (await exists(path.join(channel.dir, relative))) {
        throw new Error(
          `run directory already contains ${relative} for ${channel.alias}`
        );
      }
    }
  }
  const armedAtEpoch = Date.now();
  await appendEvent({
    event: 'supervisor_armed',
    taskId,
    followUpATaskId,
    newTaskBId,
    conditionTimeoutMs,
    employees: channels.map((channel) => ({
      employee: channel.alias,
      employeeKey: channel.key,
      workspace: path.relative(root, channel.dir),
    })),
    automaticRestart: false,
    automaticRebind: false,
    automaticReassign: false,
    automaticAcceptance: false,
  });
  for (const channel of channels) {
    const newTaskId =
      channel.key === 'a' ? followUpATaskId : newTaskBId;
    const newMaterial =
      channel.key === 'a'
        ? 'blackboard/task-a2.v1.md'
        : 'blackboard/task-b2.v1.md';
    const bindings = {
      version: 1,
      recipient: channel.alias,
      tasks: [
        {
          taskId,
          workRounds: [{ round: 1, material: 'blackboard/task.v1.md' }],
          finish: {
            round: 1,
            material: finishMaterialRef,
            decision: finishDecision,
          },
        },
        {
          taskId: newTaskId,
          workRounds: [{ round: 1, material: newMaterial }],
          finish: {
            round: 1,
            material: finishMaterialRef,
            decision: finishDecision,
          },
        },
      ],
    };
    await writeAtomic(
      channel.bindingsPath,
      `${JSON.stringify(bindings, null, 2)}\n`
    );
    await appendEvent({
      event: 'task_bindings_written',
      employee: channel.alias,
      employeeKey: channel.key,
      tasks: bindings.tasks,
    });
  }
  await writeLedger();
  await writeAtomic(
    readyPath,
    `${JSON.stringify(
      {
        armedAtEpoch,
        iso: new Date(armedAtEpoch).toISOString(),
        pid: process.pid,
        taskId,
        followUpATaskId,
        newTaskBId,
        supervisorId,
        employees: channels.map((channel) => ({
          employee: channel.alias,
          employeeKey: channel.key,
          workspace: path.relative(root, channel.dir),
        })),
      },
      null,
      2
    )}\n`
  );

  const initialDeadline = deadlineFromNow();
  const initialWaits = {};
  for (const channel of channels) {
    initialWaits[channel.key] = await waitForWaiting(
      channel,
      1,
      initialDeadline
    );
  }
  await appendEvent({
    event: 'initial_waits_observed',
    employees: channels.map((channel) => ({
      employee: channel.alias,
      employeeKey: channel.key,
      waitStartEpoch: initialWaits[channel.key].epochMs,
      callId: initialWaits[channel.key].callId,
      proxyPid: initialWaits[channel.key].pid,
    })),
  });

  const materialA1 = await createMaterial({
    channel: channelA,
    taskIdValue: taskId,
    letterId: 'RL-005-A-L001',
    label: '1',
    materialRef: 'blackboard/task.v1.md',
    reportPath: 'reports/report-001.json',
    receiptPath: 'mailbox/outbox/receipt-001.json',
    title: '双通道工作材料 v1',
    usedMarkers,
    usedSpecs,
  });
  const materialB1 = await createMaterial({
    channel: channelB,
    taskIdValue: taskId,
    letterId: 'RL-005-B-L001',
    label: '1',
    materialRef: 'blackboard/task.v1.md',
    reportPath: 'reports/report-001.json',
    receiptPath: 'mailbox/outbox/receipt-001.json',
    title: '双通道工作材料 v1',
    usedMarkers,
    usedSpecs,
  });
  await saveWorkLetter(channelA, materialA1);
  await saveWorkLetter(channelB, materialB1);
  await waitForConsumed(channelA, materialA1.letterId, deadlineFromNow());
  await waitForConsumed(channelB, materialB1.letterId, deadlineFromNow());

  const deliveryA1 = await addDeliveryToLedger(
    await waitForWorkDelivery(materialA1, deadlineFromNow())
  );
  const deliveryB1 = await addDeliveryToLedger(
    await waitForWorkDelivery(materialB1, deadlineFromNow())
  );
  const waitingA2 = await waitForWaiting(channelA, 2, deadlineFromNow());
  const waitingB2 = await waitForWaiting(channelB, 2, deadlineFromNow());
  await appendEvent({
    event: 'both_waiting_after_first_delivery',
    employees: [
      {
        employee: channelA.alias,
        employeeKey: 'a',
        waiting: waitingA2,
        lastLetterId: deliveryA1.letterId,
      },
      {
        employee: channelB.alias,
        employeeKey: 'b',
        waiting: waitingB2,
        lastLetterId: deliveryB1.letterId,
      },
    ],
  });

  const ownerA = await waitForOwnershipEntry('a', deadlineFromNow());
  const fault = await stopVerifiedProxyA(ownerA);

  const materialA2 = await createMaterial({
    channel: channelA,
    taskIdValue: followUpATaskId,
    letterId: `${followUpATaskId}-L001`,
    label: 'A2',
    materialRef: 'blackboard/task-a2.v1.md',
    reportPath: 'reports/report-002.json',
    receiptPath: 'mailbox/outbox/receipt-002.json',
    title: '故障后的 A 后续任务',
    usedMarkers,
    usedSpecs,
  });
  const letterA2 = {
    kind: 'work',
    taskId: materialA2.taskId,
    round: 1,
    letterId: materialA2.letterId,
    material: materialA2.material,
    recipient: channelA.alias,
  };
  await saveWorkLetter(channelA, materialA2);
  await waitForLetterPending(channelA, materialA2.letterId, deadlineFromNow());
  const pendingA2 = await validatePendingLetter(channelA, letterA2);
  await appendEvent({
    event: 'followup_letter_left_pending',
    employee: channelA.alias,
    employeeKey: 'a',
    taskId: materialA2.taskId,
    letterId: materialA2.letterId,
    material: materialA2.material,
    pendingValidation: pendingA2,
    savedAtEpoch: materialA2.letterSavedAtEpoch,
    noAutoDelivery: true,
    consumedByProxy: false,
  });
  if (!pendingA2.pendingContainsLetter) {
    throw new Error('A follow-up is not pending after the fault');
  }
  if (!pendingA2.validation.deliverable) {
    throw new Error(
      `A follow-up is not valid under the real binding: ${JSON.stringify(
        pendingA2.validation
      )}`
    );
  }

  const statusAfterFault = await reopenStatus('after-a-fault', 2);

  const materialB2 = await createMaterial({
    channel: channelB,
    taskIdValue: newTaskBId,
    letterId: `${newTaskBId}-L001`,
    label: 'B2',
    materialRef: 'blackboard/task-b2.v1.md',
    reportPath: 'reports/report-002.json',
    receiptPath: 'mailbox/outbox/receipt-002.json',
    title: 'A 断线后的 B 新任务',
    usedMarkers,
    usedSpecs,
  });
  await saveWorkLetter(channelB, materialB2);
  await waitForConsumed(channelB, materialB2.letterId, deadlineFromNow());
  const deliveryB2 = await addDeliveryToLedger(
    await waitForWorkDelivery(materialB2, deadlineFromNow())
  );
  const waitingB3 = await waitForWaiting(channelB, 3, deadlineFromNow());
  await appendEvent({
    event: 'b_continued_in_same_session',
    employee: channelB.alias,
    employeeKey: 'b',
    taskId: deliveryB2.taskId,
    letterId: deliveryB2.letterId,
    reportPath: deliveryB2.reportPath,
    receiptPath: deliveryB2.receiptPath,
    waitingAfterDelivery: waitingB3,
    originalProxyPid: initialWaits.b.proxyPid,
    newTaskStartedAtRound: deliveryB2.round,
  });
  const statusAfterB2 = await reopenStatus('after-b-new-task', 2);

  const stateA = await readState(channelA);
  const stateB = await readState(channelB);
  const { records: aRecords } = await readInboxRecords(channelA.dir);
  const pendingAAtEnd = pendingLetters(
    aRecords.map((record) => record.envelope),
    stateA,
    channelA.alias
  );
  const { records: bRecords } = await readInboxRecords(channelB.dir);
  const pendingBAtEnd = pendingLetters(
    bRecords.map((record) => record.envelope),
    stateB,
    channelB.alias
  );
  const aReportFiles = (await fs.readdir(channelA.reportsDir))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const aOutboxFiles = (await fs.readdir(channelA.outboxDir))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const bReportFiles = (await fs.readdir(channelB.reportsDir))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const bOutboxFiles = (await fs.readdir(channelB.outboxDir))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const stateA1 = stateA.tasks?.[taskId] ?? null;
  const stateB1 = stateB.tasks?.[taskId] ?? null;
  const stateB2 = stateB.tasks?.[newTaskBId] ?? null;
  const checks = {
    aFirstDeliveryRecorded: deliveryA1.deliveryVerified === true,
    bFirstDeliveryRecorded: deliveryB1.deliveryVerified === true,
    bNewTaskDeliveryRecorded: deliveryB2.deliveryVerified === true,
    aConsumedExactlyOriginalLetter:
      JSON.stringify(stateA.consumedLetterIds) ===
      JSON.stringify([materialA1.letterId]),
    aFollowUpStillPending:
      pendingAAtEnd.length === 1 &&
      pendingAAtEnd[0].letterId === materialA2.letterId,
    aFollowUpNotConsumed: !stateA.consumedLetterIds.includes(
      materialA2.letterId
    ),
    aOriginalReportOnlyOnce:
      JSON.stringify(aReportFiles) === JSON.stringify(['report-001.json']),
    aOriginalReceiptOnlyOnce:
      JSON.stringify(aOutboxFiles) === JSON.stringify(['receipt-001.json']),
    bReportsExactlyTwo:
      JSON.stringify(bReportFiles) ===
      JSON.stringify(['report-001.json', 'report-002.json']),
    bReceiptsExactlyTwo:
      JSON.stringify(bOutboxFiles) ===
      JSON.stringify(['receipt-001.json', 'receipt-002.json']),
    bConsumedBothOwnLetters:
      JSON.stringify(stateB.consumedLetterIds) ===
      JSON.stringify([materialB1.letterId, materialB2.letterId]),
    noPendingLettersForB: pendingBAtEnd.length === 0,
    aTask1RoundOneAndUnfinished:
      stateA1?.maxDeliveredWorkRound === 1 && stateA1?.finished !== true,
    bTask1RoundOneAndUnfinished:
      stateB1?.maxDeliveredWorkRound === 1 && stateB1?.finished !== true,
    bTask2StartedAtRoundOne:
      stateB2?.maxDeliveredWorkRound === 1 && stateB2?.finished !== true,
    noFinishAcceptedForA:
      ledger.entries
        .filter((entry) => entry.employeeKey === 'a')
        .every((entry) => entry.acceptance === 'pending'),
    noFinishAcceptedForB:
      ledger.entries
        .filter((entry) => entry.employeeKey === 'b')
        .every((entry) => entry.acceptance === 'pending'),
    allDeliveriesPendingAcceptance:
      ledger.entries.length === 3 &&
      ledger.entries.every(
        (entry) =>
          entry.acceptance === 'pending' && entry.finishDecisionSent === false
      ),
    faultExitObserved: fault.kill.exitObserved === true,
    faultOwnershipVerified: fault.proxy.allChecksPass === true,
    noAutomaticProxyRestart:
      fault.noAutomaticProxyRestartObserved.newProxyStarted === false &&
      fault.noAutomaticProxyRestartObserved.staleWaitingFilePidUnchanged ===
        true,
    statusReopensStable:
      statusAfterFault.workStable && statusAfterB2.workStable,
    statusReaderReadOnly:
      [...statusAfterFault.outputs, ...statusAfterB2.outputs].every(
        (item) => item.writesPerformed === false
      ),
    aStatusShowsOriginalDeliveryPending:
      statusAfterFault.first.employees.a.work.counts.reportsOnDisk === 1 &&
      statusAfterFault.first.employees.a.work.counts.workReceiptsOnDisk === 1 &&
      statusAfterFault.first.employees.a.work.counts.pendingLetters === 1 &&
      statusAfterFault.first.employees.a.work.consistency
        .pendingAcceptanceCount === 1 &&
      statusAfterFault.first.employees.a.work.consistency.acceptedCount === 0,
    bStatusShowsContinuation:
      statusAfterB2.first.employees.b.work.counts.reportsOnDisk === 2 &&
      statusAfterB2.first.employees.b.work.counts.workReceiptsOnDisk === 2 &&
      statusAfterB2.first.employees.b.work.consistency
        .pendingAcceptanceCount === 2,
    workAndConnectionSeparated:
      statusAfterB2.first.workConnectionSeparated === true &&
      Boolean(statusAfterB2.first.employees.a.work) &&
      Boolean(statusAfterB2.first.employees.a.connection) &&
      statusAfterB2.first.employees.a.connection.recordedFault?.exitObserved ===
        true &&
      statusAfterB2.first.employees.a.connection.recordedFault
        .sessionExitInferredFromProxyExit === false,
  };
  const valid = Object.values(checks).every(Boolean);
  const result = {
    valid,
    reason: valid
      ? 'a_proxy_exit_observed_and_b_continued_in_original_session'
      : 'rl005_checks_failed',
    taskId,
    supervisorId,
    employees: channels.map((channel) => ({
      employee: channel.alias,
      employeeKey: channel.key,
      workspace: path.relative(root, channel.dir),
    })),
    deliveries: ledger.entries.map((entry) => ({
      employee: entry.employee,
      employeeKey: entry.employeeKey,
      taskId: entry.taskId,
      round: entry.round,
      letterId: entry.letterId,
      reportPath: entry.reportPath,
      receiptPath: entry.receiptPath,
      reportSha256: entry.reportSha256,
      receiptSha256: entry.receiptSha256,
      deliveryVerified: entry.deliveryVerified,
      acceptance: entry.acceptance,
      finishDecisionSent: entry.finishDecisionSent,
    })),
    fault,
    followUpForA: {
      taskId: materialA2.taskId,
      letterId: materialA2.letterId,
      material: materialA2.material,
      materialSha256: materialA2.materialSha256,
      savedAtEpoch: materialA2.letterSavedAtEpoch,
      pendingAtEnd: pendingAAtEnd.some(
        (letter) => letter.letterId === materialA2.letterId
      ),
      pendingLetterIds: pendingAAtEnd.map((letter) => letter.letterId),
      bindingValidation: pendingA2.validation,
      noFakeAcceptance:
        stateA.consumedLetterIds.includes(materialA2.letterId) === false,
    },
    newTaskForB: {
      taskId: materialB2.taskId,
      letterId: materialB2.letterId,
      material: materialB2.material,
      savedAtEpoch: materialB2.letterSavedAtEpoch,
      round: materialB2.round,
      deliveryRecorded: deliveryB2.deliveryVerified,
      waitingAfterNewTask: waitingB3,
    },
    workState: {
      source: 'runtime/review-ledger.json',
      acceptance: 'pending for all three deliveries; no finish decision was sent',
      automaticAcceptance: false,
      finishMaterialCreated: false,
      finishLetterSent: false,
      ledgerEntries: ledger.entries.length,
    },
    connectionState: {
      source: 'runtime/faults/a.json plus process existence observations',
      onlyProxyAStopped: true,
      dshSessionEndInferred: false,
      sessionRecovery: 'unknown',
      dshObservedAliveAtFault: fault.dshAtObservation.running,
      automaticActions: [],
    },
    statusReopens: {
      afterFault: statusAfterFault.outputs.map((item) => item.path),
      afterBNewTask: statusAfterB2.outputs.map((item) => item.path),
      workStableAcrossSeparateProcesses:
        statusAfterFault.workStable && statusAfterB2.workStable,
      readOnly: checks.statusReaderReadOnly,
    },
    manualDecisionsStillRequired: [
      '验收 A 的第一轮交付（当前仍待验收）',
      '决定 A 的后续任务是否在人工恢复会话/信箱后再发（当前不自动重投）',
      '验收 B 的两轮交付',
      '判断 A 的 DSH 会话是否还能恢复（Proxy 退出不能证明会话结束）',
    ],
    automaticActions: [],
    unknownFacts: [
      'A 的 DSH 会话在 Proxy 退出后的可用性/恢复状态未证实',
      'A 是否会在人工干预前自行恢复（本轮不尝试唤醒、不重启）',
      '未发出任何验收/收工决定，A/B 的最终验收结论未知',
    ],
    checks,
    finishedAtEpoch: Date.now(),
  };
  await writeAtomic(resultPath, `${JSON.stringify(result, null, 2)}\n`);
  await appendEvent({
    event: 'supervisor_result',
    valid,
    reason: result.reason,
    faultProxyPid: fault.proxy.proxyPid,
    faultExitObservedAtEpoch: fault.kill.exitObservedAtEpoch,
    bNewTaskVerified: deliveryB2.deliveryVerified,
    aFollowUpPending: result.followUpForA.pendingAtEnd,
    automaticActions: [],
  });
  process.exitCode = valid ? 0 : 1;
}

try {
  await main();
} catch (error) {
  await appendEvent({
    event: 'supervisor_error',
    message: String(error?.message ?? error).slice(0, 800),
  }).catch(() => {});
  await writeAtomic(
    resultPath,
    `${JSON.stringify(
      {
        valid: false,
        reason: 'supervisor_error',
        error: String(error?.message ?? error).slice(0, 800),
        finishedAtEpoch: Date.now(),
        automaticActions: [],
      },
      null,
      2
    )}\n`
  ).catch(() => {});
  console.error(`supervisor: ${error?.message ?? error}`);
  process.exitCode = 1;
}
