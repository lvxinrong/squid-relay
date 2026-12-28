#!/usr/bin/env node
// RL-004 two-employee scripted supervisor / pure-program messenger.
// Two channels share the same task number and rounds but have different
// employee recipients, letter IDs, blackboards, reports and receipts.
// Delivery order: B round 1, confirm A still waiting, A round 1; after both
// return to wait, A round 2, confirm B still waiting, B round 2; then two
// scripted finish decisions. No model calls, no content judging by a proxy.

import { promises as fs } from 'node:fs';
import { createHash, randomBytes, randomInt } from 'node:crypto';
import path from 'node:path';
import {
  computeTaskAnswer,
  validateCloseAck,
  validateWorkReceipt,
  validateWorkReport,
} from '../rl003/relay-core.mjs';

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
const taskId = args['task-id'] ?? 'RL-004-R1';
const conditionTimeoutSeconds = Number(args['condition-timeout-seconds'] ?? 90);
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const supervisorId = 'supervisor-rl004';
const runtimeDir = path.join(root, 'runtime');
const eventsPath = path.join(runtimeDir, 'supervisor-events.jsonl');
const readyPath = path.join(runtimeDir, 'supervisor-ready.json');
const resultPath = path.join(runtimeDir, 'supervisor-result.json');
const finishDecision = '通过并收工';
const finishMaterialRef = 'blackboard/decision-finish.md';

const channels = [
  {
    key: 'a',
    alias: 'employee-rl004-a',
    prefix: 'RL-004-A',
    dir: path.join(root, 'employees', 'a'),
  },
  {
    key: 'b',
    alias: 'employee-rl004-b',
    prefix: 'RL-004-B',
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
}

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
];
const PREFIXES = ['〔序〕', '〔启〕', '◇甲◇', '【初】', '〔回廊〕'];
const SUFFIXES = ['〔尾〕', '〔收〕', '◇乙◇', '【终】', '〔檐角〕'];

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const sha256 = (text) => createHash('sha256').update(text).digest('hex');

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
  const text = await readIf(filePath);
  return text === null ? null : JSON.parse(text);
}
async function exists(filePath) {
  return (await readIf(filePath)) !== null;
}
const deadlineFromNow = () => Date.now() + conditionTimeoutMs;

function randItem(list) {
  return list[randomInt(0, list.length)];
}
function makeMarker(channel, round, usedMarkers) {
  let marker;
  do {
    marker = `RL004-${channel.key.toUpperCase()}-M${round}-${randomBytes(18).toString('hex')}`;
  } while (usedMarkers.has(marker));
  usedMarkers.add(marker);
  return marker;
}
function taskSheet({
  channel,
  round,
  letterId,
  marker,
  spec,
  previousReport,
  reportPath,
  receiptPath,
  generatedAtEpoch,
}) {
  const material = `blackboard/task.v${round}.md`;
  const taskText =
    round === 1
      ? '按 `task-spec` 的 `segments` 顺序直接拼接成 `answer`，不要加空格、换行或标点。'
      : `本轮是修订。先读取上一轮报告 \`${previousReport}\`，取其中的 \`answer\`；按 \`task-spec\` 的 \`prefix\` + 上一轮 \`answer\` + \`suffix\` 直接拼接。必须使用上一轮报告的实际答案，不能照抄上一轮答案。`;
  return [
    `# RL-004 · 临时试验板（${channel.alias} / 工作材料 v${round}）`,
    '',
    `任务号：${taskId}`,
    `轮次：${round}`,
    `材料版本：${round}`,
    `信件编号：${letterId}`,
    `收件别名：${channel.alias}`,
    `生成时间：${new Date(generatedAtEpoch).toISOString()}`,
    `标记：${marker}`,
    '',
    '## 本轮任务',
    '',
    taskText,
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
        taskId,
        round,
        letterId,
        material,
        materialVersion: round,
        marker,
        answer: '<按 task-spec 计算出的 answer 原值>',
        basedOnReport: previousReport,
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
        taskId,
        round,
        letterId,
        material,
        materialVersion: round,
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
function finishMaterial({ channel, letterId, savedAtEpoch }) {
  return [
    '# RL-004 · 收工决定',
    '',
    `任务号：${taskId}`,
    '轮次：2',
    `信件编号：${letterId}`,
    `材料：${finishMaterialRef}`,
    `决定：${finishDecision}`,
    `生成时间：${new Date(savedAtEpoch).toISOString()}`,
    '',
    '上级已核验此前全部报告与回执。',
    '',
    '请把收工确认写成 JSON 文件 `mailbox/outbox/close-ack.json`，包含：',
    '',
    '```json',
    JSON.stringify(
      {
        taskId,
        round: 2,
        letterId,
        material: finishMaterialRef,
        decision: finishDecision,
        sessionAlias: channel.alias,
      },
      null,
      2
    ),
    '```',
    '',
    '写完收工确认后，简短回复“收到，收工”并结束。',
    '不要生成第三份工作报告或第三份工作回执。',
    '',
  ].join('\n');
}

async function createWorkMaterial({
  channel,
  round,
  previousReport,
  usedMarkers,
  usedSpecs,
  promptText,
}) {
  let marker;
  let spec;
  let expectedAnswer;
  let key;
  for (;;) {
    marker = makeMarker(channel, round, usedMarkers);
    if (round === 1) {
      const shuffled = [...SEGMENTS];
      for (let index = shuffled.length - 1; index > 0; index -= 1) {
        const swap = randomInt(0, index + 1);
        [shuffled[index], shuffled[swap]] = [shuffled[swap], shuffled[index]];
      }
      spec = { mode: 'concat', segments: shuffled.slice(0, 3) };
    } else {
      spec = {
        mode: 'wrap_previous',
        previousReport: previousReport.path,
        prefix: randItem(PREFIXES),
        suffix: randItem(SUFFIXES),
      };
    }
    expectedAnswer = computeTaskAnswer(spec, previousReport?.answer ?? null);
    key = `${round}:${JSON.stringify(spec)}:${expectedAnswer}`;
    if (!usedSpecs.has(key)) break;
  }
  usedSpecs.add(key);
  if (promptText.includes(marker)) {
    throw new Error('initial prompt unexpectedly contains a marker');
  }
  const sequence = round;
  const letterId = `${channel.prefix}-L00${sequence}`;
  const material = `blackboard/task.v${round}.md`;
  const reportPath = `reports/report-00${round}.json`;
  const receiptPath = `mailbox/outbox/receipt-00${round}.json`;
  const basedOnReport = round === 1 ? null : previousReport.path;
  const generatedAtEpoch = Date.now();
  const text = taskSheet({
    channel,
    round,
    letterId,
    marker,
    spec,
    previousReport: basedOnReport,
    reportPath,
    receiptPath,
    generatedAtEpoch,
  });
  await writeAtomic(path.join(channel.blackboardDir, `task.v${round}.md`), text);
  const writtenAtEpoch = Date.now();
  await appendEvent({
    event: 'material_created',
    employee: channel.alias,
    employeeKey: channel.key,
    taskId,
    round,
    materialVersion: round,
    path: material,
    letterId,
    kind: 'work',
    spec,
    markerSha256: sha256(marker),
    markerGeneratedAtEpoch: generatedAtEpoch,
    writtenAtEpoch,
    materialSha256: sha256(text),
    reportPath,
    receiptPath,
    basedOnReport,
    expectedAnswerSha256: sha256(expectedAnswer),
  });
  return {
    channel,
    round,
    letterId,
    material,
    materialVersion: round,
    reportPath,
    receiptPath,
    marker,
    markerSha256: sha256(marker),
    spec,
    expectedAnswer,
    expectedAnswerSha256: sha256(expectedAnswer),
    basedOnReport,
    previousAnswer: previousReport?.answer ?? null,
    materialWrittenAtEpoch: writtenAtEpoch,
  };
}

async function saveWorkLetter(material) {
  const channel = material.channel;
  const letter = {
    kind: 'work',
    taskId,
    round: material.round,
    letterId: material.letterId,
    material: material.material,
    recipient: channel.alias,
  };
  const text = `${JSON.stringify(letter, null, 2)}\n`;
  await writeAtomic(
    path.join(channel.inboxDir, `letter-00${material.round}.json`),
    text
  );
  const savedAtEpoch = Date.now();
  material.letterSavedAtEpoch = savedAtEpoch;
  await appendEvent({
    event: 'letter_saved',
    employee: channel.alias,
    employeeKey: channel.key,
    sequence: material.round,
    kind: 'work',
    round: material.round,
    taskId,
    letterId: material.letterId,
    material: material.material,
    envelope: letter,
    envelopeSha256: sha256(text),
    savedAtEpoch,
    markerInEnvelope: false,
  });
}

async function createFinishMaterial({ channel, previousReport, usedMarkers }) {
  const letterId = `${channel.prefix}-L003`;
  const generatedAtEpoch = Date.now();
  const text = finishMaterial({ channel, letterId, savedAtEpoch: generatedAtEpoch });
  await writeAtomic(path.join(channel.blackboardDir, 'decision-finish.md'), text);
  const writtenAtEpoch = Date.now();
  await appendEvent({
    event: 'finish_material_created',
    employee: channel.alias,
    employeeKey: channel.key,
    taskId,
    round: 2,
    letterId,
    path: finishMaterialRef,
    decision: finishDecision,
    materialSha256: sha256(text),
    writtenAtEpoch,
  });
  return {
    channel,
    round: 2,
    letterId,
    material: finishMaterialRef,
    materialWrittenAtEpoch: writtenAtEpoch,
  };
}

async function saveFinishLetter(finish) {
  const channel = finish.channel;
  const letter = {
    kind: 'finish',
    taskId,
    round: 2,
    letterId: finish.letterId,
    material: finishMaterialRef,
    recipient: channel.alias,
    decision: finishDecision,
  };
  const text = `${JSON.stringify(letter, null, 2)}\n`;
  await writeAtomic(path.join(channel.inboxDir, 'letter-003.json'), text);
  const savedAtEpoch = Date.now();
  finish.letterSavedAtEpoch = savedAtEpoch;
  await appendEvent({
    event: 'letter_saved',
    employee: channel.alias,
    employeeKey: channel.key,
    sequence: 3,
    kind: 'finish',
    round: 2,
    taskId,
    letterId: finish.letterId,
    material: finishMaterialRef,
    decision: finishDecision,
    envelope: letter,
    envelopeSha256: sha256(text),
    savedAtEpoch,
    markerInEnvelope: false,
  });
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
async function waitUntil(check, deadline, onTimeout) {
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() >= deadline) throw new Error(onTimeout);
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
async function waitForWorkRound(material, deadline) {
  const channel = material.channel;
  const reportAbs = path.join(channel.dir, material.reportPath);
  const receiptAbs = path.join(channel.dir, material.receiptPath);
  const expectedReport = {
    taskId,
    round: material.round,
    letterId: material.letterId,
    material: material.material,
    materialVersion: material.materialVersion,
    marker: material.marker,
    answer: material.expectedAnswer,
    basedOnReport: material.basedOnReport,
    previousAnswer: material.previousAnswer,
  };
  const expectedReceipt = {
    taskId,
    round: material.round,
    letterId: material.letterId,
    material: material.material,
    materialVersion: material.materialVersion,
    marker: material.marker,
    reportPath: material.reportPath,
    answer: material.expectedAnswer,
    sessionAlias: channel.alias,
  };
  let report = null;
  let receipt = null;
  let reportVerifiedEpoch = null;
  let receiptVerifiedEpoch = null;
  let lastReportSha = null;
  let lastReceiptSha = null;
  let lastReportChecks = null;
  let lastReceiptChecks = null;
  for (;;) {
    if (reportVerifiedEpoch === null) {
      const raw = await readIf(reportAbs);
      if (raw !== null) {
        let parsed = null;
        try {
          parsed = JSON.parse(raw);
        } catch {
          parsed = null;
        }
        if (parsed !== null) {
          const digest = sha256(raw);
          const check = validateWorkReport(parsed, expectedReport);
          if (check.valid) {
            report = parsed;
            reportVerifiedEpoch = Date.now();
            await appendEvent({
              event: 'report_verified',
              employee: channel.alias,
              employeeKey: channel.key,
              taskId,
              round: material.round,
              letterId: material.letterId,
              checks: check.checks,
              reportPath: material.reportPath,
              reportSha256: digest,
              answerSha256: sha256(String(parsed.answer)),
              expectedAnswerSha256: material.expectedAnswerSha256,
              reportVerifiedAtEpoch: reportVerifiedEpoch,
            });
          } else if (digest !== lastReportSha) {
            lastReportSha = digest;
            lastReportChecks = check.checks;
            await appendEvent({
              event: 'report_rejected',
              employee: channel.alias,
              employeeKey: channel.key,
              round: material.round,
              letterId: material.letterId,
              checks: check.checks,
              reportSha256: digest,
            });
          }
        }
      }
    }
    if (receiptVerifiedEpoch === null) {
      const raw = await readIf(receiptAbs);
      if (raw !== null) {
        let parsed = null;
        try {
          parsed = JSON.parse(raw);
        } catch {
          parsed = null;
        }
        if (parsed !== null) {
          const digest = sha256(raw);
          const check = validateWorkReceipt(parsed, expectedReceipt);
          if (check.valid) {
            receipt = parsed;
            receiptVerifiedEpoch = Date.now();
            await appendEvent({
              event: 'receipt_verified',
              employee: channel.alias,
              employeeKey: channel.key,
              taskId,
              round: material.round,
              letterId: material.letterId,
              checks: check.checks,
              receiptPath: material.receiptPath,
              receiptSha256: digest,
              answerSha256: sha256(String(parsed.answer)),
              expectedAnswerSha256: material.expectedAnswerSha256,
              receiptSeenAtEpoch: receiptVerifiedEpoch,
            });
          } else if (digest !== lastReceiptSha) {
            lastReceiptSha = digest;
            lastReceiptChecks = check.checks;
            await appendEvent({
              event: 'receipt_rejected',
              employee: channel.alias,
              employeeKey: channel.key,
              round: material.round,
              letterId: material.letterId,
              checks: check.checks,
              receiptSha256: digest,
            });
          }
        }
      }
    }
    if (reportVerifiedEpoch !== null && receiptVerifiedEpoch !== null) {
      const reportRaw = await fs.readFile(reportAbs, 'utf8');
      const receiptRaw = await fs.readFile(receiptAbs, 'utf8');
      const verified = {
        employee: channel.alias,
        employeeKey: channel.key,
        round: material.round,
        letterId: material.letterId,
        material: material.material,
        materialVersion: material.materialVersion,
        markerSha256: material.markerSha256,
        reportPath: material.reportPath,
        receiptPath: material.receiptPath,
        reportSha256: sha256(reportRaw),
        receiptSha256: sha256(receiptRaw),
        answerSha256: sha256(String(report.answer)),
        expectedAnswerSha256: material.expectedAnswerSha256,
        reportVerifiedEpoch,
        receiptVerifiedEpoch,
        roundAcceptedEpoch: Date.now(),
        basedOnReport: material.basedOnReport,
        copiedPreviousAnswer: material.previousAnswer === report.answer,
        report,
        lastReportChecks,
        lastReceiptChecks,
      };
      await appendEvent({ event: 'work_round_verified', ...verified, report: undefined });
      return verified;
    }
    if (Date.now() >= deadline) {
      const error = new Error(
        `${channel.alias} round ${material.round} was not verified before deadline`
      );
      error.checks = { lastReportChecks, lastReceiptChecks };
      throw error;
    }
    await sleep(100);
  }
}
async function waitForCloseAck(finish, deadline) {
  const channel = finish.channel;
  const ackPath = path.join(channel.outboxDir, 'close-ack.json');
  const expected = {
    taskId,
    round: 2,
    letterId: finish.letterId,
    material: finishMaterialRef,
    decision: finishDecision,
    sessionAlias: channel.alias,
  };
  let lastAckSha = null;
  let lastChecks = null;
  for (;;) {
    const raw = await readIf(ackPath);
    if (raw !== null) {
      let parsed = null;
      try {
        parsed = JSON.parse(raw);
      } catch {
        parsed = null;
      }
      if (parsed !== null) {
        const digest = sha256(raw);
        const check = validateCloseAck(parsed, expected);
        if (check.valid) {
          const epochMs = Date.now();
          await appendEvent({
            event: 'close_ack_verified',
            employee: channel.alias,
            employeeKey: channel.key,
            taskId,
            round: 2,
            letterId: finish.letterId,
            decision: finishDecision,
            checks: check.checks,
            closeAckPath: 'mailbox/outbox/close-ack.json',
            closeAckSha256: digest,
            closedAtEpoch: epochMs,
          });
          return { closeAckSha256: digest, closedAtEpoch: epochMs, checks: check.checks };
        }
        if (digest !== lastAckSha) {
          lastAckSha = digest;
          lastChecks = check.checks;
          await appendEvent({
            event: 'close_ack_rejected',
            employee: channel.alias,
            employeeKey: channel.key,
            round: 2,
            letterId: finish.letterId,
            checks: check.checks,
            closeAckSha256: digest,
          });
        }
      }
    }
    if (Date.now() >= deadline) {
      const error = new Error(`${channel.alias} close-ack was not verified`);
      error.checks = lastChecks;
      throw error;
    }
    await sleep(100);
  }
}

async function main() {
  await fs.mkdir(runtimeDir, { recursive: true, mode: 0o700 });
  const usedMarkers = new Set();
  const usedSpecs = new Set();
  const promptTexts = {};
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
    for (const file of [
      path.join(channel.blackboardDir, 'task.v1.md'),
      path.join(channel.blackboardDir, 'task.v2.md'),
      path.join(channel.blackboardDir, 'decision-finish.md'),
      path.join(channel.inboxDir, 'letter-001.json'),
      path.join(channel.inboxDir, 'letter-002.json'),
      path.join(channel.inboxDir, 'letter-003.json'),
      path.join(channel.outboxDir, 'receipt-001.json'),
      path.join(channel.outboxDir, 'receipt-002.json'),
      path.join(channel.outboxDir, 'close-ack.json'),
    ]) {
      if (await exists(file)) {
        throw new Error(`run directory already contains ${path.relative(channel.dir, file)} for ${channel.alias}`);
      }
    }
    promptTexts[channel.key] = (await readIf(path.join(channel.dir, 'prompt.txt'))) ?? '';
  }

  const armedAtEpoch = Date.now();
  await appendEvent({
    event: 'supervisor_armed',
    taskId,
    employees: channels.map((channel) => ({
      employee: channel.alias,
      employeeKey: channel.key,
      workspace: path.relative(root, channel.dir),
      letterPrefix: channel.prefix,
    })),
    conditionTimeoutMs,
  });
  for (const channel of channels) {
    const bindings = {
      version: 1,
      recipient: channel.alias,
      tasks: [
        {
          taskId,
          workRounds: [
            { round: 1, material: 'blackboard/task.v1.md' },
            { round: 2, material: 'blackboard/task.v2.md' },
          ],
          finish: {
            round: 2,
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
      taskId,
      workRounds: bindings.tasks[0].workRounds,
      finish: bindings.tasks[0].finish,
    });
  }
  await writeAtomic(
    readyPath,
    `${JSON.stringify(
      {
        armedAtEpoch,
        iso: new Date(armedAtEpoch).toISOString(),
        pid: process.pid,
        taskId,
        employees: channels.map((channel) => ({
          employee: channel.alias,
          employeeKey: channel.key,
          dir: channel.dir,
        })),
      },
      null,
      2
    )}\n`
  );

  // Both Proxies must already be blocked in receive() before any marker,
  // task material, or letter is created.
  let initialDeadline = deadlineFromNow();
  const initialWaits = {};
  for (const channel of channels) {
    initialWaits[channel.key] = await waitForWaiting(channel, 1, initialDeadline);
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

  // Write both round-1 boards after both initial waits. Only B's letter is
  // saved first; A remains on its own waiting receive.
  const round1Materials = {};
  for (const channel of channels) {
    round1Materials[channel.key] = await createWorkMaterial({
      channel,
      round: 1,
      previousReport: null,
      usedMarkers,
      usedSpecs,
      promptText: promptTexts[channel.key],
    });
  }
  const channelA = channels[0];
  const channelB = channels[1];
  await saveWorkLetter(round1Materials.b);
  await waitForConsumed(channelB, round1Materials.b.letterId, deadlineFromNow());
  const aWaitingDuringBFirst = await readWaiting(channelA);
  if (
    aWaitingDuringBFirst?.state !== 'waiting' ||
    aWaitingDuringBFirst?.receiveIndex !== 1
  ) {
    throw new Error('A was not still waiting when B received its first letter');
  }
  await appendEvent({
    event: 'a_still_waiting_after_b_first_letter',
    employee: channelA.alias,
    employeeKey: channelA.key,
    waitStartEpoch: aWaitingDuringBFirst.epochMs,
    callId: aWaitingDuringBFirst.callId,
    proxyPid: aWaitingDuringBFirst.pid,
    bLetterId: round1Materials.b.letterId,
    observedAtEpoch: Date.now(),
  });
  await saveWorkLetter(round1Materials.a);

  const round1Results = {};
  for (const channel of channels) {
    round1Results[channel.key] = await waitForWorkRound(
      round1Materials[channel.key],
      deadlineFromNow()
    );
  }
  const round1NextWaits = {};
  for (const channel of channels) {
    round1NextWaits[channel.key] = await waitForWaiting(
      channel,
      2,
      deadlineFromNow()
    );
  }
  await appendEvent({
    event: 'both_waiting_for_round2',
    employees: channels.map((channel) => ({
      employee: channel.alias,
      employeeKey: channel.key,
      waitStartEpoch: round1NextWaits[channel.key].epochMs,
      callId: round1NextWaits[channel.key].callId,
      proxyPid: round1NextWaits[channel.key].pid,
    })),
  });

  // Round 2: create both boards after both returned to waiting, deliver A
  // first, verify B is still waiting, then deliver B.
  const round2Materials = {};
  for (const channel of channels) {
    round2Materials[channel.key] = await createWorkMaterial({
      channel,
      round: 2,
      previousReport: {
        round: 1,
        path: round1Materials[channel.key].reportPath,
        answer: round1Results[channel.key].report.answer,
      },
      usedMarkers,
      usedSpecs,
      promptText: promptTexts[channel.key],
    });
  }
  await saveWorkLetter(round2Materials.a);
  await waitForConsumed(channelA, round2Materials.a.letterId, deadlineFromNow());
  const bWaitingDuringARound2 = await readWaiting(channelB);
  if (
    bWaitingDuringARound2?.state !== 'waiting' ||
    bWaitingDuringARound2?.receiveIndex !== 2
  ) {
    throw new Error('B was not still waiting when A received its second letter');
  }
  await appendEvent({
    event: 'b_still_waiting_after_a_second_letter',
    employee: channelB.alias,
    employeeKey: channelB.key,
    waitStartEpoch: bWaitingDuringARound2.epochMs,
    callId: bWaitingDuringARound2.callId,
    proxyPid: bWaitingDuringARound2.pid,
    aLetterId: round2Materials.a.letterId,
    observedAtEpoch: Date.now(),
  });
  await saveWorkLetter(round2Materials.b);

  const round2Results = {};
  for (const channel of channels) {
    round2Results[channel.key] = await waitForWorkRound(
      round2Materials[channel.key],
      deadlineFromNow()
    );
  }
  const round2NextWaits = {};
  for (const channel of channels) {
    round2NextWaits[channel.key] = await waitForWaiting(
      channel,
      3,
      deadlineFromNow()
    );
  }
  await appendEvent({
    event: 'both_waiting_for_finish',
    employees: channels.map((channel) => ({
      employee: channel.alias,
      employeeKey: channel.key,
      waitStartEpoch: round2NextWaits[channel.key].epochMs,
      callId: round2NextWaits[channel.key].callId,
      proxyPid: round2NextWaits[channel.key].pid,
    })),
  });

  const finishes = {};
  for (const channel of channels) {
    finishes[channel.key] = await createFinishMaterial({
      channel,
      previousReport: {
        round: 2,
        path: round2Materials[channel.key].reportPath,
        answer: round2Results[channel.key].report.answer,
      },
      usedMarkers,
    });
  }
  await saveFinishLetter(finishes.a);
  await saveFinishLetter(finishes.b);

  const closeAcks = {};
  for (const channel of channels) {
    closeAcks[channel.key] = await waitForCloseAck(
      finishes[channel.key],
      deadlineFromNow()
    );
  }
  const finalDeliverables = {};
  for (const channel of channels) {
    const reportFiles = (await fs.readdir(channel.reportsDir))
      .filter((name) => name.endsWith('.json'))
      .sort();
    const outboxFiles = (await fs.readdir(channel.outboxDir))
      .filter((name) => name.endsWith('.json'))
      .sort();
    finalDeliverables[channel.key] = {
      employee: channel.alias,
      employeeKey: channel.key,
      reportFiles,
      outboxFiles,
      noThirdWorkReport:
        JSON.stringify(reportFiles) ===
        JSON.stringify(['report-001.json', 'report-002.json']),
      noExtraWorkReceipt:
        JSON.stringify(outboxFiles) ===
        JSON.stringify([
          'close-ack.json',
          'receipt-001.json',
          'receipt-002.json',
        ]),
    };
  }
  const valid = channels.every(
    (channel) =>
      finalDeliverables[channel.key].noThirdWorkReport &&
      finalDeliverables[channel.key].noExtraWorkReceipt
  );
  const result = {
    valid,
    reason: valid ? 'two_employees_two_rounds_completed' : 'final_deliverables_invalid',
    taskId,
    supervisorId,
    employees: channels.map((channel) => ({
      employee: channel.alias,
      employeeKey: channel.key,
      workspace: path.relative(root, channel.dir),
      letterPrefix: channel.prefix,
      rounds: [
        {
          ...round1Results[channel.key],
          report: undefined,
          letterSavedAtEpoch: round1Materials[channel.key].letterSavedAtEpoch,
          nextWaitStartEpoch: round1NextWaits[channel.key].epochMs,
        },
        {
          ...round2Results[channel.key],
          report: undefined,
          letterSavedAtEpoch: round2Materials[channel.key].letterSavedAtEpoch,
          nextWaitStartEpoch: round2NextWaits[channel.key].epochMs,
        },
      ],
      finish: {
        letterId: finishes[channel.key].letterId,
        decision: finishDecision,
        letterSavedAtEpoch: finishes[channel.key].letterSavedAtEpoch,
        closeAck: closeAcks[channel.key],
      },
      finalDeliverables: finalDeliverables[channel.key],
    })),
    conditionTimeoutMs,
    finishedAtEpoch: Date.now(),
  };
  await writeAtomic(resultPath, `${JSON.stringify(result, null, 2)}\n`);
  await appendEvent({ event: 'supervisor_result', result });
  process.exitCode = valid ? 0 : 5;
}

try {
  await main();
} catch (error) {
  await appendEvent({
    event: 'supervisor_error',
    name: error?.name ?? 'Error',
    message: String(error?.message ?? error).slice(0, 500),
    checks: error?.checks ?? null,
  }).catch(() => {});
  await writeAtomic(
    resultPath,
    `${JSON.stringify(
      {
        valid: false,
        reason: 'supervisor_error',
        error: String(error?.message ?? error).slice(0, 500),
        finishedAtEpoch: Date.now(),
      },
      null,
      2
    )}\n`
  ).catch(() => {});
  console.error(`supervisor: ${error?.message ?? error}`);
  process.exitCode = 1;
}
