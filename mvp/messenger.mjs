#!/usr/bin/env node
// RL-001 Round 1 messenger: a pure program, no model calls.
// It waits for the proxy to confirm an active receive(), waits the required
// wall-clock interval, writes one new marker only into a new blackboard task
// version, sends an envelope referencing that material, then verifies the
// employee's receipt. It never creates or edits the receipt.

import { promises as fs } from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import path from 'node:path';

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

const taskId = args['task-id'] ?? process.env.RELAY_TASK_ID ?? 'RL-001-R1';
const round = Number(args.round ?? process.env.RELAY_ROUND ?? 1);
const waitSeconds = Number(
  args['wait-seconds'] ?? process.env.RELAY_WAIT_SECONDS ?? 600
);
const armTimeoutSeconds = Number(
  args['arm-timeout-seconds'] ?? process.env.RELAY_ARM_TIMEOUT_SECONDS ?? 120
);
const receiptTimeoutSeconds = Number(
  args['receipt-timeout-seconds'] ??
    process.env.RELAY_RECEIPT_TIMEOUT_SECONDS ??
    180
);
const sessionAlias =
  args['session-alias'] ?? process.env.RELAY_SESSION_ALIAS ?? 'employee-rl001';
const requiredMs = Math.round(waitSeconds * 1000);

const runtimeDir = path.join(runDir, 'runtime');
const eventsPath = path.join(runtimeDir, 'messenger-events.jsonl');
const waitingPath = path.join(runtimeDir, 'proxy-waiting.json');
const armedPath = path.join(runtimeDir, 'messenger-armed.json');
const resultPath = path.join(runtimeDir, 'messenger-result.json');
const blackboardV1 = path.join(runDir, 'blackboard', 'task.v1.md');
const blackboardV2 = path.join(runDir, 'blackboard', 'task.v2.md');
const envelopePath = path.join(runDir, 'mailbox', 'inbox', 'letter-001.json');
const receiptPath = path.join(runDir, 'mailbox', 'outbox', 'receipt-001.json');
const materialRef = 'blackboard/task.v2.md';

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

async function writeResult(result) {
  await writeAtomic(resultPath, `${JSON.stringify(result, null, 2)}\n`);
  await appendEvent({ event: 'messenger_result', result });
}

async function exists(filePath) {
  try {
    await fs.access(filePath);
    return true;
  } catch {
    return false;
  }
}

async function main() {
  if (!Number.isFinite(waitSeconds) || waitSeconds < 0) {
    throw new Error(`invalid wait seconds: ${waitSeconds}`);
  }
  if (!Number.isInteger(round)) throw new Error(`invalid round: ${round}`);
  if (!(await exists(blackboardV1))) {
    throw new Error('blackboard/task.v1.md is missing');
  }
  if (await exists(blackboardV2)) {
    throw new Error('blackboard/task.v2.md already exists; use a fresh run directory');
  }
  if (await exists(envelopePath)) {
    throw new Error('inbox/letter-001.json already exists; use a fresh run directory');
  }

  const armedAtEpoch = Date.now();
  await appendEvent({
    event: 'messenger_armed',
    armedAtEpoch,
    requiredWaitMs: requiredMs,
    taskId,
    round,
    sessionAlias,
  });
  await writeAtomic(
    armedPath,
    `${JSON.stringify(
      {
        armedAtEpoch,
        iso: new Date(armedAtEpoch).toISOString(),
        pid: process.pid,
        requiredWaitMs: requiredMs,
      },
      null,
      2
    )}\n`
  );

  // The wait starts only when the Proxy confirms that its MCP receive() call
  // is actually blocked. A merely started messenger is not enough.
  const armDeadline = armedAtEpoch + Math.round(armTimeoutSeconds * 1000);
  let waiting = null;
  while (Date.now() < armDeadline) {
    try {
      const parsed = JSON.parse(await fs.readFile(waitingPath, 'utf8'));
      if (parsed?.state === 'waiting' && Number.isFinite(parsed.epochMs)) {
        waiting = parsed;
        break;
      }
    } catch (error) {
      if (error?.code !== 'ENOENT') {
        // A non-atomic read can fail transiently while the Proxy replaces the
        // state file. Keep waiting until the arm deadline.
      }
    }
    await sleep(100);
  }

  if (!waiting) {
    const result = {
      valid: false,
      reason: 'proxy_wait_not_observed',
      taskId,
      round,
      requiredWaitMs: requiredMs,
      finishedAtEpoch: Date.now(),
    };
    await writeResult(result);
    process.exitCode = 4;
    return;
  }

  const waitStartEpoch = waiting.epochMs;
  await appendEvent({
    event: 'proxy_wait_observed',
    waitStartEpoch,
    waitStartIso: new Date(waitStartEpoch).toISOString(),
    proxyCallId: waiting.callId,
    proxyPid: waiting.pid,
  });

  // Do not generate the marker or touch the new task sheet before the full
  // required interval has elapsed since the Proxy confirmed waiting.
  const targetEpoch = waitStartEpoch + requiredMs;
  for (;;) {
    const remaining = targetEpoch - Date.now();
    if (remaining <= 0) break;
    await sleep(Math.min(remaining, 1000));
  }
  await appendEvent({
    event: 'wait_elapsed',
    elapsedMs: Date.now() - waitStartEpoch,
    requiredMs,
  });

  const marker = `RL001-${randomBytes(18).toString('hex')}`;
  const markerSha256 = sha256(marker);
  const generatedAtEpoch = Date.now();
  const taskV2 = [
    '# RL-001 第 1 轮 · 临时试验板（新版任务单）',
    '',
    `任务号：${taskId}`,
    `轮次：${round}`,
    '版本：2',
    `生成时间：${new Date(generatedAtEpoch).toISOString()}`,
    `标记：${marker}`,
    '',
    '## 回执要求',
    '',
    `把“标记”的原值写入当前试验目录的 \`mailbox/outbox/receipt-001.json\`。`,
    '回执必须是 JSON 对象，包含以下字段：',
    '',
    '```json',
    JSON.stringify(
      {
        taskId,
        round,
        material: materialRef,
        marker: '<本任务单“标记”字段的原值>',
        sessionAlias,
      },
      null,
      2
    ),
    '```',
    '',
    '只写这一份回执；不要修改任务单或信封。',
    '',
  ].join('\n');

  await writeAtomic(blackboardV2, taskV2);
  await appendEvent({
    event: 'board_v2_written',
    path: materialRef,
    sha256: sha256(taskV2),
    markerSha256,
    markerGeneratedAtEpoch: generatedAtEpoch,
    writtenAtEpoch: Date.now(),
    elapsedSinceWaitStartMs: Date.now() - waitStartEpoch,
  });

  // The envelope carries only task number, round, and a material reference.
  const envelope = { taskId, round, material: materialRef };
  const envelopeText = `${JSON.stringify(envelope, null, 2)}\n`;
  if (envelopeText.includes(marker)) {
    throw new Error('refusing to send an envelope that contains the marker');
  }
  await writeAtomic(envelopePath, envelopeText);
  await appendEvent({
    event: 'letter_sent',
    path: 'mailbox/inbox/letter-001.json',
    envelope,
    envelopeSha256: sha256(envelopeText),
    sentAtEpoch: Date.now(),
    elapsedSinceWaitStartMs: Date.now() - waitStartEpoch,
    markerInEnvelope: false,
  });

  const receiptDeadline = Date.now() + Math.round(receiptTimeoutSeconds * 1000);
  let lastReceiptError = null;
  while (Date.now() < receiptDeadline) {
    let raw = null;
    try {
      raw = await fs.readFile(receiptPath, 'utf8');
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }

    if (raw !== null) {
      let receipt;
      try {
        receipt = JSON.parse(raw);
      } catch (error) {
        // The employee may still be writing. Do not create or fix the receipt.
        lastReceiptError = `invalid JSON: ${error?.message ?? error}`;
        await sleep(100);
        continue;
      }

      const checks = {
        taskId: receipt?.taskId === taskId,
        round: receipt?.round === round,
        marker: receipt?.marker === marker,
        material: receipt?.material === materialRef,
        sessionAlias: receipt?.sessionAlias === sessionAlias,
      };
      const valid = Object.values(checks).every(Boolean);
      const observedMarkerMatch = checks.marker;
      const result = {
        valid,
        reason: valid ? 'receipt_verified' : 'receipt_fields_mismatch',
        taskId,
        round,
        material: materialRef,
        sessionAlias,
        checks,
        markerMatches: observedMarkerMatch,
        markerSha256,
        receiptSha256: sha256(raw),
        receiptSeenAtEpoch: Date.now(),
        elapsedSinceWaitStartMs: Date.now() - waitStartEpoch,
        requiredWaitMs: requiredMs,
      };
      await appendEvent({
        event: valid ? 'receipt_verified' : 'receipt_rejected',
        ...result,
      });
      await writeResult(result);
      process.exitCode = valid ? 0 : 5;
      return;
    }
    await sleep(100);
  }

  const result = {
    valid: false,
    reason: 'receipt_timeout',
    taskId,
    round,
    requiredWaitMs: requiredMs,
    markerSha256,
    lastReceiptError,
    finishedAtEpoch: Date.now(),
  };
  await appendEvent({ event: 'receipt_timeout', ...result });
  await writeResult(result);
  process.exitCode = 3;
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
    // The run directory may itself be unavailable.
  }
  console.error(`messenger: ${error?.message ?? error}`);
  process.exitCode = 1;
}
