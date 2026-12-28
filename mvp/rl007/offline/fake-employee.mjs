#!/usr/bin/env node
// Offline simulated employee for RL-007 drills.
//
// This is NOT a DSH employee and must never be used as evidence of a real DSH
// run. It connects to the actual rl003 Proxy through the MCP client, follows
// the protocol, and writes clearly marked offline reports. It never reads
// credentials and never connects to the real trial board by itself; the drill
// driver passes the offline paths.

import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';

function parse(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (!token.startsWith('--')) throw new Error(`unexpected argument: ${token}`);
    const name = token.slice(2);
    const value = argv[i + 1];
    if (value === undefined) throw new Error(`--${name} requires a value`);
    out[name] = value;
    i += 1;
  }
  return out;
}
const args = parse(process.argv.slice(2));
for (const required of [
  'live',
  'board',
  'runtime',
  'recipient',
  'task-id',
  'mode',
  'log',
]) {
  if (!args[required]) throw new Error(`--${required} is required`);
}
if (!['normal', 'missing-receipt', 'wrong-receipt'].includes(args.mode)) {
  throw new Error('--mode must be normal, missing-receipt or wrong-receipt');
}
if (!existsSync(args.log)) mkdirSync(path.dirname(args.log), { recursive: true });
const board = path.resolve(args.board);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const pad = (round) => String(round).padStart(3, '0');
const log = (event) => {
  appendFileSync(
    args.log,
    `${JSON.stringify({
      at: new Date().toISOString(),
      atEpoch: Date.now(),
      pid: process.pid,
      fakeEmployee: true,
      offlineOnly: true,
      ...event,
    })}\n`
  );
};
let receiveAttempts = 0;
let step = 0;
let client = null;
let transport = null;
const received = [];

const sleepMs = Number(args['delay-ms'] ?? 0);
const delayMs = Number.isFinite(sleepMs) && sleepMs > 0 ? sleepMs : 0;
const maxReceiveAttempts = Number(args['max-receive-attempts'] ?? 20);

try {
  transport = new StdioClientTransport({
    command: process.execPath,
    args: [path.resolve(path.dirname(new URL(import.meta.url).pathname), '..', '..', 'rl003', 'proxy.mjs')],
    cwd: board,
    env: {
      ...process.env,
      RELAY_RUN_DIR: board,
      RELAY_RUNTIME_DIR: path.resolve(args.runtime),
      RELAY_INBOX_DIR: path.join(board, 'inbox'),
      RELAY_RECIPIENT: args.recipient,
      RELAY_MAX_WAIT_MS: args['max-wait-ms'] ?? '600000',
      RELAY_MAX_RECEIVE_CALLS: args['max-receive-calls'] ?? '15',
    },
    stderr: 'inherit',
  });
  client = new Client({ name: 'rl007-offline-fake-employee', version: '0.1.0' });
  await client.connect(transport);
  log({ type: 'connected', recipient: args.recipient, mode: args.mode, offlineOnly: true });

  while (receiveAttempts < maxReceiveAttempts) {
    receiveAttempts += 1;
    let result;
    try {
      result = await client.callTool({ name: 'receive', arguments: {} });
    } catch (error) {
      log({
        type: 'receive_error',
        receiveAttempt: receiveAttempts,
        message: String(error?.message ?? error).slice(0, 300),
      });
      await sleep(20);
      continue;
    }
    const errorText =
      result?.isError === true
        ? result?.content?.find((item) => item.type === 'text')?.text ?? 'tool error'
        : null;
    if (errorText) {
      log({
        type: 'receive_error',
        receiveAttempt: receiveAttempts,
        message: String(errorText).slice(0, 300),
      });
      await sleep(20);
      continue;
    }
    const text = result?.content?.find((item) => item.type === 'text')?.text;
    if (typeof text !== 'string') {
      log({ type: 'receive_bad_result', receiveAttempt: receiveAttempts });
      continue;
    }
    const envelope = JSON.parse(text);
    received.push(envelope);
    log({
      type: 'letter_received',
      receiveAttempt: receiveAttempts,
      letterId: envelope.letterId,
      kind: envelope.kind,
      taskId: envelope.taskId,
      round: envelope.round,
      material: envelope.material,
    });
    if (envelope.kind === 'finish') {
      const materialText = readFileSync(path.join(board, envelope.material), 'utf8');
      writeFileSync(
        path.join(board, 'outbox', 'close-ack.json'),
        `${JSON.stringify(
          {
            taskId: envelope.taskId,
            round: envelope.round,
            letterId: envelope.letterId,
            material: envelope.material,
            decision: envelope.decision,
            sessionAlias: args.recipient,
            offlineSimulation: true,
            note: '离线模拟员工的收工确认，不是真实 DSH 员工产出。',
          },
          null,
          2
        )}\n`
      );
      log({
        type: 'finish_followed',
        letterId: envelope.letterId,
        decision: envelope.decision,
        materialBytes: Buffer.byteLength(materialText, 'utf8'),
        closeAck: 'outbox/close-ack.json',
      });
      break;
    }
    if (envelope.kind !== 'work') {
      log({ type: 'unsupported_kind', letterId: envelope.letterId });
      continue;
    }
    if (delayMs > 0) await sleep(delayMs);
    const materialText = readFileSync(path.join(board, envelope.material), 'utf8');
    step += 1;
    const reportPath = `reports/report-${pad(envelope.round)}.md`;
    const report = [
      `# 离线模拟员工报告 · 第 ${envelope.round} 版`,
      '',
      '> 本文件由离线模拟员工生成，只用于验证 Relay 通道和轮次绑定；',
      '> 不是真实 DSH 员工的交付，也不是老墨对工作质量的验收。',
      '',
      `- taskId: ${envelope.taskId}`,
      `- round: ${envelope.round}`,
      `- letterId: ${envelope.letterId}`,
      `- material: ${envelope.material}`,
      `- sessionAlias: ${args.recipient}`,
      '- OFFLINE-SIMULATION: true',
      '',
      '## 收到的材料（模拟员工按信读取）',
      '',
      materialText.trim(),
      '',
      '## 模拟员工的本轮回复',
      '',
      `已按第 ${envelope.round} 轮材料模拟回复；未自行开始下一轮，未自行判断通过。`,
      '',
    ].join('\n');
    writeFileSync(path.join(board, reportPath), report, 'utf8');
    let receiptPath = `outbox/receipt-${pad(envelope.round)}.json`;
    let receiptWritten = null;
    if (args.mode === 'missing-receipt') {
      log({
        type: 'receipt_deliberately_omitted',
        round: envelope.round,
        reportPath,
      });
    } else {
      const receipt =
        args.mode === 'wrong-receipt'
          ? {
              taskId: envelope.taskId,
              round: envelope.round,
              letterId: `${envelope.letterId}-WRONG`,
              material: envelope.material,
              reportPath,
              sessionAlias: args.recipient,
              note: '离线负例：故意写错 letterId 的回执。',
            }
          : {
              taskId: envelope.taskId,
              round: envelope.round,
              letterId: envelope.letterId,
              material: envelope.material,
              reportPath,
              sessionAlias: args.recipient,
              offlineSimulation: true,
            };
      writeFileSync(
        path.join(board, receiptPath),
        `${JSON.stringify(receipt, null, 2)}\n`,
        'utf8'
      );
      receiptWritten = receiptPath;
      log({
        type: 'work_written',
        round: envelope.round,
        letterId: envelope.letterId,
        reportPath,
        receiptPath,
        receiptFault: args.mode === 'wrong-receipt' ? 'wrong letterId' : null,
      });
    }
  }
  log({
    type: 'fake_finished',
    receiveAttempts,
    distinctReceived: received.length,
    kind: 'offline-simulation',
  });
  await client.close();
  process.exitCode = 0;
} catch (error) {
  log({
    type: 'fake_error',
    message: String(error?.message ?? error).slice(0, 500),
    stack: String(error?.stack ?? '').slice(0, 1000),
  });
  process.exitCode = 1;
  try {
    if (client) await client.close();
  } catch {
    // Ignore teardown errors.
  }
}
