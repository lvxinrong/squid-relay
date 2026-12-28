#!/usr/bin/env node
// Offline integration test for RL-003 Experiment A logic with a fake employee.
// It drives the real local Proxy and supervisor script through the local MCP
// Client SDK. It does NOT start DSH/DeepSeek, does NOT read credentials, and
// the fake employee does not know a total number of rounds.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import {
  computeTaskAnswer,
  parseTaskSpec,
} from './relay-core.mjs';
import { snapshotMailbox } from './mailbox-io.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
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

async function waitForFile(filePath, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      await fs.access(filePath);
      return true;
    } catch {
      await sleep(50);
    }
  }
  return false;
}

function envelopeFromToolResult(result) {
  const text = result?.content?.find((item) => item.type === 'text')?.text;
  assert.equal(typeof text, 'string', 'tool result has text content');
  return JSON.parse(text);
}

const args = parseArgs(process.argv.slice(2));
const runDir = path.resolve(
  args['run-dir'] ??
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl003-offline-')))
);
const roundDelays = args['round-delays-seconds'] ?? '1,1,0';
const taskId = 'RL-003-OFFLINE';
const recipient = 'offline-fake-employee';
const dirs = [
  path.join(runDir, 'blackboard'),
  path.join(runDir, 'mailbox', 'inbox'),
  path.join(runDir, 'mailbox', 'outbox'),
  path.join(runDir, 'reports'),
  path.join(runDir, 'runtime'),
];
for (const dir of dirs) await fs.mkdir(dir, { recursive: true, mode: 0o700 });
await fs.writeFile(
  path.join(runDir, 'prompt.txt'),
  'Offline fake employee prompt. It contains no marker and no fixed round count.\n',
  'utf8'
);

let messenger = null;
let client = null;
const cleanup = [];

try {
  messenger = spawn(
    process.execPath,
    [
      path.join(here, 'messenger.mjs'),
      '--run-dir',
      runDir,
      '--task-id',
      taskId,
      '--session-alias',
      recipient,
      '--round-delays-seconds',
      roundDelays,
      '--condition-timeout-seconds',
      '30',
      '--final-ack-timeout-seconds',
      '30',
    ],
    {
      cwd: runDir,
      env: { ...process.env, RELAY_RUN_DIR: runDir },
      stdio: ['ignore', 'ignore', 'pipe'],
    }
  );
  let messengerStderr = '';
  messenger.stderr.on('data', (chunk) => {
    messengerStderr += chunk.toString();
  });
  cleanup.push(async () => {
    if (messenger && messenger.exitCode === null) {
      messenger.kill('SIGTERM');
      await sleep(200);
      if (messenger.exitCode === null) messenger.kill('SIGKILL');
    }
  });
  const messengerClosed = new Promise((resolve) => {
    messenger.once('close', (code, signal) => resolve({ code, signal }));
  });
  assert.equal(
    await waitForFile(
      path.join(runDir, 'runtime', 'messenger-letter1-saved.json'),
      10_000
    ),
    true,
    'letter 1 saved before the fake client connects'
  );

  // Offline robustness fixtures: duplicate letter, wrong-recipient letter.
  const firstLetterRaw = await fs.readFile(
    path.join(runDir, 'mailbox', 'inbox', 'letter-001.json'),
    'utf8'
  );
  await fs.writeFile(
    path.join(runDir, 'mailbox', 'inbox', 'letter-duplicate.json'),
    firstLetterRaw,
    'utf8'
  );
  await fs.writeFile(
    path.join(runDir, 'mailbox', 'inbox', 'letter-wrong-recipient.json'),
    `${JSON.stringify(
      {
        kind: 'work',
        taskId,
        round: 1,
        letterId: `${taskId}-WRONG`,
        material: 'blackboard/task.v1.md',
        recipient: 'someone-else',
      },
      null,
      2
    )}\n`,
    'utf8'
  );

  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [path.join(here, 'proxy.mjs')],
    cwd: runDir,
    env: {
      RELAY_RUN_DIR: runDir,
      RELAY_RECIPIENT: recipient,
      RELAY_MAX_WAIT_MS: '30000',
      RELAY_MAX_RECEIVE_CALLS: '12',
    },
    stderr: 'pipe',
  });
  client = new Client({ name: 'offline-fake-employee', version: '0.1.0' });
  await client.connect(transport);
  cleanup.push(async () => {
    if (client) await client.close().catch(() => {});
  });
  const tools = await client.listTools();
  assert.equal(
    tools.tools.some((tool) => tool.name === 'receive'),
    true
  );

  const received = [];
  let staleInjected = false;
  let previousReportPath = null;
  let previousAnswer = null;
  for (let step = 0; step < 20; step += 1) {
    const callStartedEpoch = Date.now();
    const result = await client.callTool({ name: 'receive', arguments: {} });
    const envelope = envelopeFromToolResult(result);
    const waitedMs = Date.now() - callStartedEpoch;
    received.push({ ...envelope, waitedMs });
    if (envelope.kind === 'finish') {
      const decisionText = await fs.readFile(
        path.join(runDir, envelope.material),
        'utf8'
      );
      assert.equal(decisionText.includes('通过并收工'), true);
      assert.equal(envelope.decision, '通过并收工');
      await fs.writeFile(
        path.join(runDir, 'mailbox', 'outbox', 'close-ack.json'),
        `${JSON.stringify(
          {
            taskId,
            round: envelope.round,
            letterId: envelope.letterId,
            material: envelope.material,
            decision: envelope.decision,
            sessionAlias: recipient,
          },
          null,
          2
        )}\n`,
        'utf8'
      );
      break;
    }
    assert.equal(envelope.kind, 'work');
    const taskText = await fs.readFile(
      path.join(runDir, envelope.material),
      'utf8'
    );
    const marker = taskText.match(/^标记：(.+)$/m)?.[1]?.trim();
    assert.ok(marker);
    const spec = parseTaskSpec(taskText);
    if (envelope.round > 1) {
      assert.equal(spec.previousReport, previousReportPath);
    }
    const answer = computeTaskAnswer(spec, previousAnswer);
    const reportPath = `reports/report-00${envelope.round}.json`;
    const receiptPath = `mailbox/outbox/receipt-00${envelope.round}.json`;
    const report = {
      taskId,
      round: envelope.round,
      letterId: envelope.letterId,
      material: envelope.material,
      materialVersion: envelope.round,
      marker,
      answer,
      basedOnReport: previousReportPath,
    };
    const receipt = {
      taskId,
      round: envelope.round,
      letterId: envelope.letterId,
      material: envelope.material,
      materialVersion: envelope.round,
      marker,
      reportPath,
      answer,
      sessionAlias: recipient,
    };
    await fs.writeFile(
      path.join(runDir, reportPath),
      `${JSON.stringify(report, null, 2)}\n`,
      'utf8'
    );
    await fs.writeFile(
      path.join(runDir, receiptPath),
      `${JSON.stringify(receipt, null, 2)}\n`,
      'utf8'
    );
    previousReportPath = reportPath;
    previousAnswer = answer;
    if (envelope.round === 1 && !staleInjected) {
      staleInjected = true;
      await fs.writeFile(
        path.join(runDir, 'mailbox', 'inbox', 'letter-stale-round1.json'),
        `${JSON.stringify(
          {
            kind: 'work',
            taskId,
            round: 1,
            letterId: `${taskId}-STALE-R1`,
            material: 'blackboard/task.v1.md',
            recipient,
          },
          null,
          2
        )}\n`,
        'utf8'
      );
    }
  }

  const messengerExit = await Promise.race([
    messengerClosed,
    sleep(20_000).then(() => null),
  ]);
  assert.ok(messengerExit, 'messenger exits after finish confirmation');
  assert.equal(messengerExit.code, 0, `messenger stderr: ${messengerStderr}`);
  const messengerResult = JSON.parse(
    await fs.readFile(
      path.join(runDir, 'runtime', 'messenger-result.json'),
      'utf8'
    )
  );
  assert.equal(messengerResult.valid, true);
  assert.equal(messengerResult.reason, 'finished_after_three_work_rounds');
  assert.equal(messengerResult.roundResults.length, 3);
  assert.deepEqual(
    received.map((item) => item.letterId),
    [
      `${taskId}-L001`,
      `${taskId}-L002`,
      `${taskId}-L003`,
      `${taskId}-L004`,
    ]
  );
  const reportFiles = (await fs.readdir(path.join(runDir, 'reports'))).sort();
  const outboxFiles = (
    await fs.readdir(path.join(runDir, 'mailbox', 'outbox'))
  ).sort();
  assert.deepEqual(reportFiles, [
    'report-001.json',
    'report-002.json',
    'report-003.json',
  ]);
  assert.deepEqual(outboxFiles, [
    'close-ack.json',
    'receipt-001.json',
    'receipt-002.json',
    'receipt-003.json',
  ]);
  const proxyState = JSON.parse(
    await fs.readFile(path.join(runDir, 'runtime', 'proxy-state.json'), 'utf8')
  );
  assert.equal(proxyState.finished, true);
  assert.equal(proxyState.receiveCount, 4);
  assert.deepEqual(proxyState.consumedLetterIds, [
    `${taskId}-L001`,
    `${taskId}-L002`,
    `${taskId}-L003`,
    `${taskId}-L004`,
  ]);
  const snapshot = await snapshotMailbox(runDir, recipient);
  assert.deepEqual(
    snapshot.pendingLetters.map((letter) => letter.letterId),
    [`${taskId}-STALE-R1`]
  );
  const markers = [];
  for (const name of reportFiles) {
    const report = JSON.parse(
      await fs.readFile(path.join(runDir, 'reports', name), 'utf8')
    );
    markers.push(report.marker);
  }
  assert.equal(new Set(markers).size, 3);

  await client.close();
  await Promise.all(cleanup);
  console.log(
    JSON.stringify(
      {
        test: 'rl003-offline-fake-employee',
        pass: true,
        realClientStarted: false,
        credentialsRead: false,
        roundDelaysSeconds: roundDelays,
        received: received.map((item) => ({
          letterId: item.letterId,
          kind: item.kind,
          round: item.round,
          waitedMs: item.waitedMs,
        })),
        reportFiles,
        outboxFiles,
        closeAckVerified: true,
        noFourthWorkReport: true,
        proxyState,
        staleLeftoverPending: snapshot.pendingLetters.map((item) => item.letterId),
        wrongRecipientIgnored: true,
        duplicateLetterIgnored: true,
        markerSha256: markers.map(sha256),
        runDir,
      },
      null,
      2
    )
  );
} catch (error) {
  console.error('OFFLINE FAKE EMPLOYEE TEST FAILED');
  console.error(error);
  for (const step of cleanup.reverse()) {
    try {
      await step();
    } catch {}
  }
  process.exitCode = 1;
}
