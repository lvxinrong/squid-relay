#!/usr/bin/env node
// RL-003 supervisor script (pure program, no model). It plays the superior
// according to a preset fictional script: first work order, first revision,
// second revision, then one matching finish decision. It only creates task
// materials and letters, verifies employee-written reports/receipts, and books
// timings. It never writes a report, receipt, or close acknowledgement.

import { promises as fs } from 'node:fs';
import { createHash, randomBytes, randomInt } from 'node:crypto';
import path from 'node:path';
import {
  computeTaskAnswer,
  validateCloseAck,
  validateWorkReceipt,
  validateWorkReport,
} from './relay-core.mjs';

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

const args = parseArgs(process.argv.slice(2));
const runDir = path.resolve(args['run-dir'] ?? process.env.RELAY_RUN_DIR ?? '');
if (!args['run-dir'] && !process.env.RELAY_RUN_DIR) {
  console.error('--run-dir or RELAY_RUN_DIR is required');
  process.exit(2);
}

const taskId = args['task-id'] ?? 'RL-003-R1';
const sessionAlias =
  args['session-alias'] ?? process.env.RELAY_SESSION_ALIAS ?? 'employee-rl003';
const roundDelaysSeconds = String(
  args['round-delays-seconds'] ??
    process.env.RELAY_ROUND_DELAYS_SECONDS ??
    '30,5,0'
)
  .split(',')
  .map((value) => Number(value.trim()));
const conditionTimeoutSeconds = Number(
  args['condition-timeout-seconds'] ??
    process.env.RELAY_CONDITION_TIMEOUT_SECONDS ??
    90
);
const finalAckTimeoutSeconds = Number(
  args['final-ack-timeout-seconds'] ??
    process.env.RELAY_FINAL_ACK_TIMEOUT_SECONDS ??
    90
);

if (
  roundDelaysSeconds.length !== 3 ||
  !roundDelaysSeconds.every(
    (value) => Number.isFinite(value) && value >= 0
  )
) {
  throw new Error('--round-delays-seconds requires three non-negative values');
}
if (
  !Number.isFinite(conditionTimeoutSeconds) ||
  conditionTimeoutSeconds <= 0 ||
  !Number.isFinite(finalAckTimeoutSeconds) ||
  finalAckTimeoutSeconds <= 0
) {
  throw new Error('timeouts must be positive finite numbers');
}
const roundDelaysMs = roundDelaysSeconds.map((value) => Math.round(value * 1000));
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const finalAckTimeoutMs = Math.round(finalAckTimeoutSeconds * 1000);

const runtimeDir = path.join(runDir, 'runtime');
const eventsPath = path.join(runtimeDir, 'messenger-events.jsonl');
const armedPath = path.join(runtimeDir, 'messenger-armed.json');
const readyPath = path.join(runtimeDir, 'messenger-letter1-saved.json');
const resultPath = path.join(runtimeDir, 'messenger-result.json');
const waitingPath = path.join(runtimeDir, 'proxy-waiting.json');
const promptPath = path.join(runDir, 'prompt.txt');
const blackboardDir = path.join(runDir, 'blackboard');
const inboxDir = path.join(runDir, 'mailbox', 'inbox');
const outboxDir = path.join(runDir, 'mailbox', 'outbox');
const reportsDir = path.join(runDir, 'reports');
const closeAckPath = path.join(outboxDir, 'close-ack.json');
const finishMaterialPath = path.join(blackboardDir, 'decision-finish.md');
const finishLetterId = `${taskId}-L004`;
const finishMaterialRef = 'blackboard/decision-finish.md';
const finishDecision = '通过并收工';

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
    ...event,
  };
  await fs.appendFile(eventsPath, `${JSON.stringify(record)}\n`, 'utf8');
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
  if (text === null) return null;
  return JSON.parse(text);
}

async function exists(filePath) {
  return (await readIf(filePath)) !== null;
}

async function writeResult(result) {
  await writeAtomic(resultPath, `${JSON.stringify(result, null, 2)}\n`);
  await appendEvent({ event: 'messenger_result', result });
}

function randItem(list) {
  return list[randomInt(0, list.length)];
}

function makeMarker(round, usedMarkers) {
  let marker;
  do {
    marker = `RL003-M${round}-${randomBytes(18).toString('hex')}`;
  } while (usedMarkers.has(marker));
  usedMarkers.add(marker);
  return marker;
}

function taskSheet({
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
    `# RL-003 第 1 轮 · 临时试验板（工作材料 v${round}）`,
    '',
    `任务号：${taskId}`,
    `轮次：${round}`,
    `材料版本：${round}`,
    `信件编号：${letterId}`,
    `收件别名：${sessionAlias}`,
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
        sessionAlias,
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

function finishMaterial({ letterSavedAtEpoch }) {
  return [
    '# RL-003 第 1 轮 · 收工决定',
    '',
    `任务号：${taskId}`,
    '轮次：3',
    `信件编号：${finishLetterId}`,
    `材料：${finishMaterialRef}`,
    `决定：${finishDecision}`,
    `生成时间：${new Date(letterSavedAtEpoch).toISOString()}`,
    '',
    '上级已核验三轮报告与回执。',
    '',
    '请把收工确认写成 JSON 文件 `mailbox/outbox/close-ack.json`，包含：',
    '',
    '```json',
    JSON.stringify(
      {
        taskId,
        round: 3,
        letterId: finishLetterId,
        material: finishMaterialRef,
        decision: finishDecision,
        sessionAlias,
      },
      null,
      2
    ),
    '```',
    '',
    '写完收工确认后，简短回复“收到，收工”并结束。',
    '不要生成第四份工作报告或第四份工作回执。',
    '',
  ].join('\n');
}

function workLetter({ round, letterId, material }) {
  return {
    kind: 'work',
    letterId,
    material,
    recipient: sessionAlias,
    round,
    taskId,
  };
}

function finishLetter(letterSavedAtEpoch) {
  return {
    kind: 'finish',
    taskId,
    round: 3,
    letterId: finishLetterId,
    material: finishMaterialRef,
    recipient: sessionAlias,
    decision: finishDecision,
  };
}

async function createWorkMaterial({
  round,
  previousReport,
  usedMarkers,
}) {
  const marker = makeMarker(round, usedMarkers);
  let spec;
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
  const expectedAnswer = computeTaskAnswer(
    spec,
    previousReport?.answer ?? null
  );
  const letterId = `${taskId}-L00${round}`;
  const material = `blackboard/task.v${round}.md`;
  const reportPath = `reports/report-00${round}.json`;
  const receiptPath = `mailbox/outbox/receipt-00${round}.json`;
  const basedOnReport = round === 1 ? null : previousReport.path;
  const generatedAtEpoch = Date.now();
  const text = taskSheet({
    round,
    letterId,
    marker,
    spec,
    previousReport: basedOnReport,
    reportPath,
    receiptPath,
    generatedAtEpoch,
  });
  await writeAtomic(path.join(blackboardDir, `task.v${round}.md`), text);
  const writtenAtEpoch = Date.now();
  await appendEvent({
    event: 'material_created',
    round,
    materialVersion: round,
    path: material,
    roundLabel: `work-${round}`,
    letterId,
    kind: 'work',
    spec,
    markerSha256: sha256(marker),
    markerGeneratedAtEpoch: generatedAtEpoch,
    writtenAtEpoch,
    taskSpecSha256: sha256(JSON.stringify(spec)),
    materialSha256: sha256(text),
    reportPath,
    receiptPath,
    basedOnReport,
    expectedAnswerSha256: sha256(expectedAnswer),
  });
  const letter = workLetter({ round, letterId, material });
  const letterText = `${JSON.stringify(letter, null, 2)}\n`;
  const letterPath = path.join(inboxDir, `letter-00${round}.json`);
  await writeAtomic(letterPath, letterText);
  const letterSavedAtEpoch = Date.now();
  await appendEvent({
    event: 'letter_saved',
    sequence: round,
    kind: 'work',
    round,
    letterId,
    material,
    envelope: letter,
    envelopeSha256: sha256(letterText),
    savedAtEpoch: letterSavedAtEpoch,
    markerInEnvelope: false,
  });
  return {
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
    letterSavedAtEpoch,
    materialWrittenAtEpoch: writtenAtEpoch,
  };
}

async function waitForRound({ material, nextReceiveIndex }) {
  const reportAbs = path.join(runDir, material.reportPath);
  const receiptAbs = path.join(runDir, material.receiptPath);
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
    sessionAlias,
  };
  const deadlineEpoch = material.letterSavedAtEpoch + conditionTimeoutMs;
  await appendEvent({
    event: 'round_wait_started',
    round: material.round,
    letterId: material.letterId,
    deadlineEpoch,
  });
  let report = null;
  let receipt = null;
  let reportVerifiedEpoch = null;
  let receiptVerifiedEpoch = null;
  let roundAcceptedEpoch = null;
  let nextWaitStartEpoch = null;
  let nextWaitCallId = null;
  let nextWaitPid = null;
  let lastReportSha = null;
  let lastReceiptSha = null;
  let lastReceiptChecks = null;
  let lastReportChecks = null;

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
              round: material.round,
              letterId: material.letterId,
              checks: check.checks,
              reportPath: material.reportPath,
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
              round: material.round,
              letterId: material.letterId,
              checks: check.checks,
              receiptPath: material.receiptPath,
              receiptSha256: digest,
            });
          }
        }
      }
    }

    if (
      report !== null &&
      receipt !== null &&
      reportVerifiedEpoch !== null &&
      receiptVerifiedEpoch !== null &&
      roundAcceptedEpoch === null
    ) {
      roundAcceptedEpoch = Date.now();
      const reportRaw = await fs.readFile(reportAbs, 'utf8');
      const receiptRaw = await fs.readFile(receiptAbs, 'utf8');
      await appendEvent({
        event: 'work_round_verified',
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
        roundAcceptedEpoch,
        basedOnReport: material.basedOnReport,
        copiedPreviousAnswer: material.previousAnswer === report.answer,
      });
    }

    if (nextWaitStartEpoch === null) {
      const waitingRaw = await readIf(waitingPath);
      if (waitingRaw !== null) {
        let waiting = null;
        try {
          waiting = JSON.parse(waitingRaw);
        } catch {
          waiting = null;
        }
        if (
          waiting?.state === 'waiting' &&
          waiting.receiveIndex === nextReceiveIndex &&
          Number.isFinite(waiting.epochMs)
        ) {
          nextWaitStartEpoch = waiting.epochMs;
          nextWaitCallId = waiting.callId ?? null;
          nextWaitPid = waiting.pid ?? null;
          await appendEvent({
            event: 'next_receive_wait_observed',
            round: material.round,
            nextReceiveIndex,
            waitStartEpoch: nextWaitStartEpoch,
            waitStartIso: new Date(nextWaitStartEpoch).toISOString(),
            proxyCallId: nextWaitCallId,
            proxyPid: nextWaitPid,
            observedAtEpoch: Date.now(),
          });
        }
      }
    }

    if (
      roundAcceptedEpoch !== null &&
      nextWaitStartEpoch !== null &&
      report !== null &&
      receipt !== null
    ) {
      return {
        report,
        receipt,
        reportVerifiedEpoch,
        receiptVerifiedEpoch,
        roundAcceptedEpoch,
        nextWaitStartEpoch,
        nextWaitCallId,
        nextWaitPid,
        lastReceiptChecks,
        lastReportChecks,
      };
    }

    if (Date.now() >= deadlineEpoch) {
      return {
        timeout: true,
        deadlineEpoch,
        reportVerified: reportVerifiedEpoch !== null,
        receiptVerified: receiptVerifiedEpoch !== null,
        nextReceiveWaitingObserved: nextWaitStartEpoch !== null,
        lastReceiptChecks,
        lastReportChecks,
      };
    }
    await sleep(100);
  }
}

async function main() {
  for (const file of [
    path.join(blackboardDir, 'task.v1.md'),
    path.join(blackboardDir, 'task.v2.md'),
    path.join(blackboardDir, 'task.v3.md'),
    finishMaterialPath,
    path.join(inboxDir, 'letter-001.json'),
    path.join(inboxDir, 'letter-002.json'),
    path.join(inboxDir, 'letter-003.json'),
    path.join(inboxDir, 'letter-004.json'),
    closeAckPath,
  ]) {
    if (await exists(file)) {
      throw new Error(`run directory already contains ${path.relative(runDir, file)}`);
    }
  }
  await fs.mkdir(reportsDir, { recursive: true, mode: 0o700 });
  const promptText = (await readIf(promptPath)) ?? '';
  const armedAtEpoch = Date.now();
  await appendEvent({
    event: 'messenger_armed',
    armedAtEpoch,
    taskId,
    sessionAlias,
    roundDelaysMs,
    conditionTimeoutMs,
    finalAckTimeoutMs,
  });
  await writeAtomic(
    armedPath,
    `${JSON.stringify(
      {
        armedAtEpoch,
        iso: new Date(armedAtEpoch).toISOString(),
        pid: process.pid,
        taskId,
      },
      null,
      2
    )}\n`
  );
  const taskBindings = {
    version: 1,
    recipient: sessionAlias,
    tasks: [
      {
        taskId,
        workRounds: [
          { round: 1, material: 'blackboard/task.v1.md' },
          { round: 2, material: 'blackboard/task.v2.md' },
          { round: 3, material: 'blackboard/task.v3.md' },
        ],
        finish: {
          round: 3,
          material: finishMaterialRef,
          decision: finishDecision,
        },
      },
    ],
  };
  await writeAtomic(
    path.join(runtimeDir, 'task-bindings.json'),
    `${JSON.stringify(taskBindings, null, 2)}\n`
  );
  await appendEvent({
    event: 'task_bindings_written',
    path: 'runtime/task-bindings.json',
    taskId,
    workRounds: taskBindings.tasks[0].workRounds,
    finish: taskBindings.tasks[0].finish,
  });

  const usedMarkers = new Set();
  let previousReport = null;
  let current = await createWorkMaterial({
    round: 1,
    previousReport: null,
    usedMarkers,
  });
  if (promptText.includes(current.marker)) {
    throw new Error('initial prompt unexpectedly contains marker 1');
  }
  await writeAtomic(
    readyPath,
    `${JSON.stringify(
      {
        letterId: current.letterId,
        round: 1,
        material: current.material,
        letterSavedAtEpoch: current.letterSavedAtEpoch,
      },
      null,
      2
    )}\n`
  );

  const roundResults = [];
  for (let round = 1; round <= 3; round += 1) {
    const result = await waitForRound({
      material: current,
      nextReceiveIndex: round + 1,
    });
    if (result.timeout) {
      const failure = {
        valid: false,
        reason: 'round_condition_timeout',
        taskId,
        sessionAlias,
        round,
        timeout: result,
        roundResults,
        finishedAtEpoch: Date.now(),
      };
      await appendEvent({ event: 'round_condition_timeout', ...failure });
      await writeResult(failure);
      process.exitCode = 4;
      return;
    }

    previousReport = {
      round,
      path: current.reportPath,
      answer: result.report.answer,
    };
    const timerStartEpoch = Math.max(
      result.receiptVerifiedEpoch,
      result.nextWaitStartEpoch
    );
    const delayMs = roundDelaysMs[round - 1];
    const releaseEpoch = timerStartEpoch + delayMs;
    await appendEvent({
      event: 'transition_timer_started',
      round,
      letterId: current.letterId,
      receiptVerifiedEpoch: result.receiptVerifiedEpoch,
      nextWaitStartEpoch: result.nextWaitStartEpoch,
      timerStartEpoch,
      delayMs,
      releaseEpoch,
      laterCondition:
        result.receiptVerifiedEpoch > result.nextWaitStartEpoch
          ? 'receipt_verified'
          : result.nextWaitStartEpoch > result.receiptVerifiedEpoch
            ? 'next_receive_wait_started'
            : 'both_same_epoch',
    });

    const roundRecord = {
      round,
      letterId: current.letterId,
      material: current.material,
      materialVersion: current.materialVersion,
      letterSavedAtEpoch: current.letterSavedAtEpoch,
      materialWrittenAtEpoch: current.materialWrittenAtEpoch,
      markerSha256: current.markerSha256,
      reportPath: current.reportPath,
      receiptPath: current.receiptPath,
      expectedAnswerSha256: current.expectedAnswerSha256,
      reportVerifiedEpoch: result.reportVerifiedEpoch,
      receiptVerifiedEpoch: result.receiptVerifiedEpoch,
      roundAcceptedEpoch: result.roundAcceptedEpoch,
      nextReceiveIndex: round + 1,
      nextWaitStartEpoch: result.nextWaitStartEpoch,
      nextWaitCallId: result.nextWaitCallId,
      nextWaitPid: result.nextWaitPid,
      timerStartEpoch,
      delayMs,
      releaseEpoch,
      basedOnReport: current.basedOnReport,
    };
    roundResults.push(roundRecord);

    for (;;) {
      const remaining = releaseEpoch - Date.now();
      if (remaining <= 0) break;
      await sleep(Math.min(remaining, 1000));
    }
    await appendEvent({
      event: 'transition_wait_elapsed',
      round,
      elapsedSinceTimerStartMs: Date.now() - timerStartEpoch,
      requiredDelayMs: delayMs,
      releaseEpoch,
    });

    if (round < 3) {
      current = await createWorkMaterial({
        round: round + 1,
        previousReport,
        usedMarkers,
      });
      if (promptText.includes(current.marker)) {
        throw new Error(`initial prompt unexpectedly contains marker ${round + 1}`);
      }
    } else {
      const finishLetterSavedAtEpoch = Date.now();
      const finishText = finishMaterial({ letterSavedAtEpoch: finishLetterSavedAtEpoch });
      await writeAtomic(finishMaterialPath, finishText);
      await appendEvent({
        event: 'finish_material_created',
        round: 3,
        path: finishMaterialRef,
        decision: finishDecision,
        materialSha256: sha256(finishText),
        writtenAtEpoch: Date.now(),
      });
      const letter = finishLetter(finishLetterSavedAtEpoch);
      const letterText = `${JSON.stringify(letter, null, 2)}\n`;
      await writeAtomic(path.join(inboxDir, 'letter-004.json'), letterText);
      const savedAtEpoch = Date.now();
      await appendEvent({
        event: 'letter_saved',
        sequence: 4,
        kind: 'finish',
        round: 3,
        letterId: finishLetterId,
        material: finishMaterialRef,
        decision: finishDecision,
        envelope: letter,
        envelopeSha256: sha256(letterText),
        savedAtEpoch,
        markerInEnvelope: false,
      });
      roundRecord.finishLetterSavedAtEpoch = savedAtEpoch;
      break;
    }
  }

  const finishLetterSavedAtEpoch = roundResults[2].finishLetterSavedAtEpoch;
  const ackDeadlineEpoch = finishLetterSavedAtEpoch + finalAckTimeoutMs;
  await appendEvent({
    event: 'finish_ack_wait_started',
    letterId: finishLetterId,
    deadlineEpoch: ackDeadlineEpoch,
    timeoutMs: finalAckTimeoutMs,
  });
  let closeAck = null;
  let closeAckVerifiedEpoch = null;
  let lastAckSha = null;
  let lastAckChecks = null;
  for (;;) {
    const raw = await readIf(closeAckPath);
    if (raw !== null) {
      let parsed = null;
      try {
        parsed = JSON.parse(raw);
      } catch {
        parsed = null;
      }
      if (parsed !== null) {
        const digest = sha256(raw);
        const check = validateCloseAck(parsed, {
          taskId,
          round: 3,
          letterId: finishLetterId,
          material: finishMaterialRef,
          decision: finishDecision,
          sessionAlias,
        });
        if (check.valid) {
          closeAck = parsed;
          closeAckVerifiedEpoch = Date.now();
          await appendEvent({
            event: 'close_ack_verified',
            round: 3,
            letterId: finishLetterId,
            decision: finishDecision,
            checks: check.checks,
            closeAckPath: 'mailbox/outbox/close-ack.json',
            closeAckSha256: digest,
            closedAtEpoch: closeAckVerifiedEpoch,
          });
          break;
        } else if (digest !== lastAckSha) {
          lastAckSha = digest;
          lastAckChecks = check.checks;
          await appendEvent({
            event: 'close_ack_rejected',
            round: 3,
            letterId: finishLetterId,
            checks: check.checks,
            closeAckSha256: digest,
          });
        }
      }
    }
    if (Date.now() >= ackDeadlineEpoch) {
      const failure = {
        valid: false,
        reason: 'finish_ack_timeout',
        taskId,
        sessionAlias,
        timeoutEpoch: ackDeadlineEpoch,
        lastAckChecks,
        roundResults,
        finishedAtEpoch: Date.now(),
      };
      await appendEvent({ event: 'finish_ack_timeout', ...failure });
      await writeResult(failure);
      process.exitCode = 4;
      return;
    }
    await sleep(100);
  }

  const reportNames = (await fs.readdir(reportsDir))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const outboxNames = (await fs.readdir(outboxDir))
    .filter((name) => name.endsWith('.json'))
    .sort();
  const expectedReports = [
    'report-001.json',
    'report-002.json',
    'report-003.json',
  ];
  const expectedReceipts = [
    'close-ack.json',
    'receipt-001.json',
    'receipt-002.json',
    'receipt-003.json',
  ];
  const extraReports = reportNames.filter((name) => !expectedReports.includes(name));
  const extraReceipts = outboxNames.filter(
    (name) => !expectedReceipts.includes(name)
  );
  const finalDeliverables = {
    reportFiles: reportNames,
    outboxFiles: outboxNames,
    extraReports,
    extraReceipts,
    noFourthWorkReport: reportNames.length === 3 && extraReports.length === 0,
    noExtraWorkReceipt:
      outboxNames.filter((name) => name.startsWith('receipt-')).length === 3 &&
      extraReceipts.length === 0,
  };
  await appendEvent({ event: 'final_deliverables', ...finalDeliverables });

  const valid =
    roundResults.length === 3 &&
    roundResults.every(
      (item) =>
        item.reportVerifiedEpoch !== null &&
        item.receiptVerifiedEpoch !== null &&
        item.nextWaitStartEpoch !== null
    ) &&
    closeAck !== null &&
    finalDeliverables.noFourthWorkReport &&
    finalDeliverables.noExtraWorkReceipt;
  const result = {
    valid,
    reason: valid ? 'finished_after_three_work_rounds' : 'finish_state_invalid',
    taskId,
    sessionAlias,
    roundResults,
    finish: {
      letterId: finishLetterId,
      material: finishMaterialRef,
      decision: finishDecision,
      letterSavedAtEpoch: finishLetterSavedAtEpoch,
      closeAckVerifiedEpoch,
      closeAckPath: 'mailbox/outbox/close-ack.json',
    },
    roundDelaysMs,
    conditionTimeoutMs,
    finalAckTimeoutMs,
    finalDeliverables,
    finishedAtEpoch: Date.now(),
  };
  await writeResult(result);
  process.exitCode = valid ? 0 : 5;
}

try {
  await main();
} catch (error) {
  try {
    await appendEvent({
      event: 'messenger_error',
      name: error?.name ?? 'Error',
      message: String(error?.message ?? error).slice(0, 500),
    });
  } catch {}
  try {
    await writeResult({
      valid: false,
      reason: 'messenger_error',
      error: String(error?.message ?? error).slice(0, 500),
      finishedAtEpoch: Date.now(),
    });
  } catch {}
  console.error(`messenger: ${error?.message ?? error}`);
  process.exitCode = 1;
}
