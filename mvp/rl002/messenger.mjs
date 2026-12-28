#!/usr/bin/env node
// RL-002 pure-program messenger. It writes marker A only into task.v1.md and
// saves letter 1 before the client starts. It waits for both (a) receipt 1
// verified and (b) the Proxy confirming a second receive() is waiting, then
// waits at least 30 more seconds before generating marker B, writing task.v2.md,
// and saving letter 2. It never reads the blackboard and never writes a receipt.

import { promises as fs } from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import path from 'node:path';
import {
  computeSecondLetterReleaseEpoch,
  validateReceipt,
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

const taskId = args['task-id'] ?? 'RL-002-R1';
const minDelaySeconds = Number(
  args['min-delay-seconds'] ?? process.env.RELAY_MIN_DELAY_SECONDS ?? 30
);
const conditionTimeoutSeconds = Number(
  args['condition-timeout-seconds'] ??
    process.env.RELAY_CONDITION_TIMEOUT_SECONDS ??
    120
);
const receiptTimeoutSeconds = Number(
  args['receipt-timeout-seconds'] ??
    process.env.RELAY_RECEIPT_TIMEOUT_SECONDS ??
    120
);
const sessionAlias =
  args['session-alias'] ?? process.env.RELAY_SESSION_ALIAS ?? 'employee-rl001';
const minDelayMs = Math.round(minDelaySeconds * 1000);

const runtimeDir = path.join(runDir, 'runtime');
const eventsPath = path.join(runtimeDir, 'messenger-events.jsonl');
const waitingPath = path.join(runtimeDir, 'proxy-waiting.json');
const armedPath = path.join(runtimeDir, 'messenger-armed.json');
const readyPath = path.join(runtimeDir, 'messenger-letter1-saved.json');
const resultPath = path.join(runtimeDir, 'messenger-result.json');
const promptPath = path.join(runDir, 'prompt.txt');
const blackboardV1 = path.join(runDir, 'blackboard', 'task.v1.md');
const blackboardV2 = path.join(runDir, 'blackboard', 'task.v2.md');
const letter1Path = path.join(runDir, 'mailbox', 'inbox', 'letter-001.json');
const letter2Path = path.join(runDir, 'mailbox', 'inbox', 'letter-002.json');
const receipt1Path = path.join(
  runDir,
  'mailbox',
  'outbox',
  'receipt-001.json'
);
const receipt2Path = path.join(
  runDir,
  'mailbox',
  'outbox',
  'receipt-002.json'
);
const letter1Id = `${taskId}-L001`;
const letter2Id = `${taskId}-L002`;
const material1 = 'blackboard/task.v1.md';
const material2 = 'blackboard/task.v2.md';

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

async function exists(filePath) {
  try {
    await fs.access(filePath);
    return true;
  } catch {
    return false;
  }
}

async function readIf(filePath) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return null;
    throw error;
  }
}

async function writeResult(result) {
  await writeAtomic(resultPath, `${JSON.stringify(result, null, 2)}\n`);
  await appendEvent({ event: 'messenger_result', result });
}

function makeMarker(label) {
  return `RL002-${label}-${randomBytes(18).toString('hex')}`;
}

function taskSheet({
  round,
  version,
  letterId,
  marker,
  receiptPath,
  generatedAtEpoch,
  lastRound,
}) {
  const material = `blackboard/task.v${version}.md`;
  return [
    `# RL-002 第 1 轮 · 临时试验板（第 ${round} 封）`,
    '',
    `任务号：${taskId}`,
    `轮次：${round}`,
    `材料版本：${version}`,
    `信件编号：${letterId}`,
    `生成时间：${new Date(generatedAtEpoch).toISOString()}`,
    `标记：${marker}`,
    '',
    '## 回执要求',
    '',
    `把“标记”的原值写入当前试验目录的 \`${receiptPath}\`。`,
    '回执必须是 JSON 对象，包含以下字段：',
    '',
    '```json',
    JSON.stringify(
      {
        letterId,
        taskId,
        round,
        material,
        materialVersion: version,
        marker: '<本任务单“标记”字段的原值>',
        sessionAlias,
      },
      null,
      2
    ),
    '```',
    '',
    '只写这一份回执；不要修改任务单或信封。',
    lastRound
      ? '写完本轮回执后，简短回复“两封已回传”并结束。'
      : '写完本轮回执后不要结束；继续调用 mcp__relay__receive 等下一封信。',
    '',
  ].join('\n');
}

async function main() {
  if (!Number.isFinite(minDelaySeconds) || minDelaySeconds < 0) {
    throw new Error(`invalid --min-delay-seconds: ${minDelaySeconds}`);
  }
  if (
    !Number.isFinite(conditionTimeoutSeconds) ||
    conditionTimeoutSeconds <= 0 ||
    !Number.isFinite(receiptTimeoutSeconds) ||
    receiptTimeoutSeconds <= 0
  ) {
    throw new Error('timeouts must be positive finite numbers');
  }
  if (
    (await exists(blackboardV1)) ||
    (await exists(blackboardV2)) ||
    (await exists(letter1Path)) ||
    (await exists(letter2Path)) ||
    (await exists(receipt1Path)) ||
    (await exists(receipt2Path))
  ) {
    throw new Error('run directory already contains RL-002 trial files');
  }

  const armedAtEpoch = Date.now();
  await appendEvent({
    event: 'messenger_armed',
    armedAtEpoch,
    taskId,
    sessionAlias,
    minDelayMs,
    conditionTimeoutMs: Math.round(conditionTimeoutSeconds * 1000),
    receiptTimeoutMs: Math.round(receiptTimeoutSeconds * 1000),
  });
  await writeAtomic(
    armedPath,
    `${JSON.stringify(
      {
        armedAtEpoch,
        iso: new Date(armedAtEpoch).toISOString(),
        pid: process.pid,
        taskId,
        minDelayMs,
      },
      null,
      2
    )}\n`
  );

  const promptText = (await readIf(promptPath)) ?? '';
  const markerA = makeMarker('A');
  const markerASha256 = sha256(markerA);
  if (promptText.includes(markerA)) {
    throw new Error('initial prompt unexpectedly contains marker A');
  }
  const markerAGeneratedAtEpoch = Date.now();
  const taskV1 = taskSheet({
    round: 1,
    version: 1,
    letterId: letter1Id,
    marker: markerA,
    receiptPath: 'mailbox/outbox/receipt-001.json',
    generatedAtEpoch: markerAGeneratedAtEpoch,
    lastRound: false,
  });
  await writeAtomic(blackboardV1, taskV1);
  const taskV1WrittenAtEpoch = Date.now();
  await appendEvent({
    event: 'board_v1_written',
    path: material1,
    round: 1,
    materialVersion: 1,
    sha256: sha256(taskV1),
    markerSha256: markerASha256,
    markerGeneratedAtEpoch: markerAGeneratedAtEpoch,
    writtenAtEpoch: taskV1WrittenAtEpoch,
    markerInPrompt: false,
  });

  const envelope1 = {
    letterId: letter1Id,
    material: material1,
    round: 1,
    taskId,
  };
  const letter1Text = `${JSON.stringify(envelope1, null, 2)}\n`;
  if (letter1Text.includes(markerA)) {
    throw new Error('refusing to save a letter 1 containing marker A');
  }
  await writeAtomic(letter1Path, letter1Text);
  const letter1SavedAtEpoch = Date.now();
  await appendEvent({
    event: 'letter_saved',
    sequence: 1,
    letterId: letter1Id,
    round: 1,
    material: material1,
    envelope: envelope1,
    envelopeSha256: sha256(letter1Text),
    savedAtEpoch: letter1SavedAtEpoch,
    elapsedSinceReadyMs: 0,
    markerInEnvelope: false,
    phase: 'before_client_start',
  });
  await writeAtomic(
    readyPath,
    `${JSON.stringify(
      {
        letterId: letter1Id,
        round: 1,
        material: material1,
        envelopeSha256: sha256(letter1Text),
        letterSavedAtEpoch: letter1SavedAtEpoch,
        iso: new Date(letter1SavedAtEpoch).toISOString(),
      },
      null,
      2
    )}\n`
  );

  const expected1 = {
    letterId: letter1Id,
    taskId,
    round: 1,
    material: material1,
    materialVersion: 1,
    marker: markerA,
    sessionAlias,
  };
  const expected2 = {
    letterId: letter2Id,
    taskId,
    round: 2,
    material: material2,
    materialVersion: 2,
    marker: null,
    sessionAlias,
  };

  const conditionDeadlineEpoch =
    letter1SavedAtEpoch + Math.round(conditionTimeoutSeconds * 1000);
  await appendEvent({
    event: 'condition_wait_started',
    conditionDeadlineEpoch,
    conditionTimeoutMs: Math.round(conditionTimeoutSeconds * 1000),
  });

  let receipt1VerifiedEpoch = null;
  let secondWaitStartEpoch = null;
  let secondWaitCallId = null;
  let secondWaitPid = null;
  let lastReceipt1Sha256 = null;
  let lastReceipt1Checks = null;

  for (;;) {
    let receipt1Raw = null;
    try {
      receipt1Raw = await fs.readFile(receipt1Path, 'utf8');
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
    if (receipt1Raw !== null) {
      let receipt1 = null;
      try {
        receipt1 = JSON.parse(receipt1Raw);
      } catch {
        receipt1 = null;
      }
      if (receipt1 !== null) {
        const receiptSha256 = sha256(receipt1Raw);
        const check = validateReceipt(receipt1, expected1);
        if (receipt1VerifiedEpoch === null) {
          if (check.valid) {
            receipt1VerifiedEpoch = Date.now();
            await appendEvent({
              event: 'receipt1_verified',
              letterId: letter1Id,
              round: 1,
              checks: check.checks,
              receiptSha256,
              markerSha256: markerASha256,
              receiptSeenAtEpoch: receipt1VerifiedEpoch,
              verifiedAtEpoch: receipt1VerifiedEpoch,
            });
          } else if (receiptSha256 !== lastReceipt1Sha256) {
            lastReceipt1Sha256 = receiptSha256;
            lastReceipt1Checks = check.checks;
            await appendEvent({
              event: 'receipt1_rejected',
              letterId: letter1Id,
              round: 1,
              checks: check.checks,
              receiptSha256,
            });
          }
        }
      }
    }

    if (secondWaitStartEpoch === null) {
      const waiting = await readIf(waitingPath);
      if (waiting !== null) {
        let parsed = null;
        try {
          parsed = JSON.parse(waiting);
        } catch {
          parsed = null;
        }
        if (
          parsed?.state === 'waiting' &&
          parsed.receiveIndex === 2 &&
          Number.isFinite(parsed.epochMs)
        ) {
          secondWaitStartEpoch = parsed.epochMs;
          secondWaitCallId = parsed.callId ?? null;
          secondWaitPid = parsed.pid ?? null;
          await appendEvent({
            event: 'receive2_wait_observed',
            receiveIndex: 2,
            waitStartEpoch: secondWaitStartEpoch,
            waitStartIso: new Date(secondWaitStartEpoch).toISOString(),
            proxyCallId: secondWaitCallId,
            proxyPid: secondWaitPid,
            observedAtEpoch: Date.now(),
          });
        }
      }
    }

    if (
      receipt1VerifiedEpoch !== null &&
      secondWaitStartEpoch !== null
    ) {
      break;
    }
    if (Date.now() >= conditionDeadlineEpoch) {
      const result = {
        valid: false,
        reason: 'condition_timeout',
        taskId,
        lettersSaved: [letter1Id],
        receipt1Verified: receipt1VerifiedEpoch !== null,
        secondReceiveWaitingObserved: secondWaitStartEpoch !== null,
        receipt1VerifiedEpoch,
        secondWaitStartEpoch,
        conditionDeadlineEpoch,
        markerBGenerated: false,
        finishedAtEpoch: Date.now(),
      };
      await appendEvent({ event: 'condition_timeout', ...result });
      await writeResult(result);
      process.exitCode = 4;
      return;
    }
    await sleep(100);
  }

  const timerStartEpoch = Math.max(
    receipt1VerifiedEpoch,
    secondWaitStartEpoch
  );
  const releaseEpoch = computeSecondLetterReleaseEpoch({
    receipt1VerifiedEpoch,
    secondWaitStartEpoch,
    minDelayMs,
  });
  const conditionsMetAtEpoch = Date.now();
  await appendEvent({
    event: 'conditions_met',
    receipt1VerifiedEpoch,
    secondWaitStartEpoch,
    timerStartEpoch,
    conditionsMetAtEpoch,
    minDelayMs,
    releaseEpoch,
    laterCondition:
      receipt1VerifiedEpoch > secondWaitStartEpoch
        ? 'receipt1_verified'
        : secondWaitStartEpoch > receipt1VerifiedEpoch
          ? 'receive2_wait_started'
          : 'both_same_epoch',
  });

  for (;;) {
    const remaining = releaseEpoch - Date.now();
    if (remaining <= 0) break;
    await sleep(Math.min(remaining, 1000));
  }
  const secondWaitElapsedEpoch = Date.now();
  await appendEvent({
    event: 'second_wait_elapsed',
    elapsedSinceTimerStartMs: secondWaitElapsedEpoch - timerStartEpoch,
    elapsedSinceConditionsMetMs:
      secondWaitElapsedEpoch - conditionsMetAtEpoch,
    requiredMs: minDelayMs,
    releaseEpoch,
  });

  let markerB = makeMarker('B');
  while (markerB === markerA) markerB = makeMarker('B');
  const markerBSha256 = sha256(markerB);
  const markerBGeneratedAtEpoch = Date.now();
  if (promptText.includes(markerB) || taskV1.includes(markerB)) {
    throw new Error('marker B unexpectedly appeared before its board write');
  }
  const taskV2 = taskSheet({
    round: 2,
    version: 2,
    letterId: letter2Id,
    marker: markerB,
    receiptPath: 'mailbox/outbox/receipt-002.json',
    generatedAtEpoch: markerBGeneratedAtEpoch,
    lastRound: true,
  });
  if (taskV2.includes(markerA)) {
    throw new Error('task.v2.md unexpectedly contains marker A');
  }
  await writeAtomic(blackboardV2, taskV2);
  const taskV2WrittenAtEpoch = Date.now();
  await appendEvent({
    event: 'board_v2_written',
    path: material2,
    round: 2,
    materialVersion: 2,
    sha256: sha256(taskV2),
    markerSha256: markerBSha256,
    markerGeneratedAtEpoch: markerBGeneratedAtEpoch,
    writtenAtEpoch: taskV2WrittenAtEpoch,
    elapsedSinceTimerStartMs: taskV2WrittenAtEpoch - timerStartEpoch,
    elapsedSinceConditionsMetMs:
      taskV2WrittenAtEpoch - conditionsMetAtEpoch,
    markerInPrompt: false,
  });

  const envelope2 = {
    letterId: letter2Id,
    material: material2,
    round: 2,
    taskId,
  };
  const letter2Text = `${JSON.stringify(envelope2, null, 2)}\n`;
  if (letter2Text.includes(markerB)) {
    throw new Error('refusing to save a letter 2 containing marker B');
  }
  await writeAtomic(letter2Path, letter2Text);
  const letter2SavedAtEpoch = Date.now();
  await appendEvent({
    event: 'letter_saved',
    sequence: 2,
    letterId: letter2Id,
    round: 2,
    material: material2,
    envelope: envelope2,
    envelopeSha256: sha256(letter2Text),
    savedAtEpoch: letter2SavedAtEpoch,
    elapsedSinceTimerStartMs: letter2SavedAtEpoch - timerStartEpoch,
    markerInEnvelope: false,
    phase: 'after_both_conditions',
  });

  expected2.marker = markerB;
  const receiptDeadlineEpoch =
    letter2SavedAtEpoch + Math.round(receiptTimeoutSeconds * 1000);
  await appendEvent({
    event: 'receipt2_wait_started',
    receiptDeadlineEpoch,
    receiptTimeoutMs: Math.round(receiptTimeoutSeconds * 1000),
  });

  let lastReceipt2Sha256 = null;
  let lastReceipt2Checks = null;
  for (;;) {
    let receipt2Raw = null;
    try {
      receipt2Raw = await fs.readFile(receipt2Path, 'utf8');
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
    if (receipt2Raw !== null) {
      let receipt2 = null;
      try {
        receipt2 = JSON.parse(receipt2Raw);
      } catch {
        receipt2 = null;
      }
      if (receipt2 !== null) {
        const receiptSha256 = sha256(receipt2Raw);
        const check2 = validateReceipt(receipt2, expected2);
        if (check2.valid) {
          const receipt2VerifiedEpoch = Date.now();
          const receipt1Raw = await fs.readFile(receipt1Path, 'utf8');
          const receipt1 = JSON.parse(receipt1Raw);
          const check1 = validateReceipt(receipt1, expected1);
          const receiptsDistinct =
            receipt1.letterId !== receipt2.letterId &&
            receipt1.round !== receipt2.round &&
            receipt1.materialVersion !== receipt2.materialVersion &&
            receipt1.material !== receipt2.material &&
            receipt1.marker !== receipt2.marker &&
            sha256(receipt1Raw) !== receiptSha256;
          const valid =
            check1.valid &&
            check2.valid &&
            receiptsDistinct &&
            markerA !== markerB;
          const result = {
            valid,
            reason: valid ? 'both_receipts_verified' : 'receipt_binding_mismatch',
            taskId,
            letters: [
              {
                sequence: 1,
                letterId: letter1Id,
                round: 1,
                material: material1,
                materialVersion: 1,
                markerSha256: markerASha256,
                savedAtEpoch: letter1SavedAtEpoch,
              },
              {
                sequence: 2,
                letterId: letter2Id,
                round: 2,
                material: material2,
                materialVersion: 2,
                markerSha256: markerBSha256,
                savedAtEpoch: letter2SavedAtEpoch,
              },
            ],
            receiptChecks: { first: check1.checks, second: check2.checks },
            receiptsDistinct,
            markersDistinct: markerA !== markerB,
            receipt1Sha256: sha256(receipt1Raw),
            receipt2Sha256: receiptSha256,
            receipt1VerifiedEpoch,
            receipt2VerifiedEpoch,
            receipt2SeenAtEpoch: receipt2VerifiedEpoch,
            secondWaitTimer: {
              receipt1VerifiedEpoch,
              secondWaitStartEpoch,
              timerStartEpoch,
              minDelayMs,
              conditionsMetAtEpoch,
              releaseEpoch,
              secondWaitElapsedEpoch,
              boardV2WrittenEpoch: taskV2WrittenAtEpoch,
              letter2SavedAtEpoch,
            },
            requiredMinDelayMs: minDelayMs,
          };
          await appendEvent({ event: 'receipt2_verified', ...result });
          await writeResult(result);
          process.exitCode = result.valid ? 0 : 5;
          return;
        }
        if (receiptSha256 !== lastReceipt2Sha256) {
          lastReceipt2Sha256 = receiptSha256;
          lastReceipt2Checks = check2.checks;
          await appendEvent({
            event: 'receipt2_rejected',
            letterId: letter2Id,
            round: 2,
            checks: check2.checks,
            receiptSha256,
          });
        }
      }
    }
    if (Date.now() >= receiptDeadlineEpoch) {
      const result = {
        valid: false,
        reason: 'receipt2_timeout',
        taskId,
        letters: [
          { sequence: 1, letterId: letter1Id, round: 1, material: material1 },
          { sequence: 2, letterId: letter2Id, round: 2, material: material2 },
        ],
        receipt2DeadlineEpoch,
        lastReceipt2Checks,
        markerBGenerated: true,
        finishedAtEpoch: Date.now(),
      };
      await appendEvent({ event: 'receipt2_timeout', ...result });
      await writeResult(result);
      process.exitCode = 3;
      return;
    }
    await sleep(100);
  }
}

try {
  await main();
} catch (error) {
  try {
    await appendEvent({
      event: 'messenger_error',
      name: error?.name ?? 'Error',
      message: String(error?.message ?? error).slice(0, 300),
    });
  } catch {
    // Best effort when the run directory itself is unavailable.
  }
  console.error(`messenger: ${error?.message ?? error}`);
  process.exitCode = 1;
}
