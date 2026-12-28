#!/usr/bin/env node
// Offline integration test with a fake employee. It uses only local files, the
// local Proxy process, and the local messenger process. It does NOT start a
// DeepSeek/DSH client, does NOT import the trial launcher, and does NOT read
// account credentials. The fake employee is a test double, not a model.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';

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
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl002-offline-')))
);
const minDelaySeconds = Number(args['min-delay-seconds'] ?? 1);
const taskId = 'RL-002-OFFLINE';
const sessionAlias = 'offline-fake-employee';

const dirs = [
  path.join(runDir, 'blackboard'),
  path.join(runDir, 'mailbox', 'inbox'),
  path.join(runDir, 'mailbox', 'outbox'),
  path.join(runDir, 'runtime'),
];
for (const dir of dirs) {
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
}
await fs.writeFile(
  path.join(runDir, 'prompt.txt'),
  'Offline fake employee prompt. It contains no marker.\n',
  'utf8'
);

let messenger = null;
let client = null;
const cleanup = [];
let failure = null;

try {
  messenger = spawn(
    process.execPath,
    [
      path.join(here, 'messenger.mjs'),
      '--run-dir',
      runDir,
      '--task-id',
      taskId,
      '--min-delay-seconds',
      String(minDelaySeconds),
      '--condition-timeout-seconds',
      '20',
      '--receipt-timeout-seconds',
      '20',
      '--session-alias',
      sessionAlias,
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

  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [path.join(here, 'proxy.mjs')],
    cwd: runDir,
    env: {
      RELAY_RUN_DIR: runDir,
      RELAY_MAX_WAIT_MS: '60000',
      RELAY_EXPECTED_LETTERS: '2',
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
    true,
    'receive tool is registered'
  );

  const firstCallStartedEpoch = Date.now();
  const firstResult = await client.callTool({ name: 'receive', arguments: {} });
  const firstCallDurationMs = Date.now() - firstCallStartedEpoch;
  const firstEnvelope = envelopeFromToolResult(firstResult);
  assert.deepEqual(Object.keys(firstEnvelope).sort(), [
    'letterId',
    'material',
    'round',
    'taskId',
  ]);
  assert.equal(firstEnvelope.letterId, `${taskId}-L001`);
  assert.equal(firstEnvelope.round, 1);
  assert.equal(firstEnvelope.material, 'blackboard/task.v1.md');
  assert.equal(firstCallDurationMs < 5000, true, 'pre-saved letter returns immediately');

  const taskV1 = await fs.readFile(
    path.join(runDir, 'blackboard', 'task.v1.md'),
    'utf8'
  );
  const markerA = taskV1.match(/^标记：(.+)$/m)?.[1]?.trim();
  assert.ok(markerA, 'first task sheet has marker A');
  assert.equal(JSON.stringify(firstEnvelope).includes(markerA), false);
  const receipt1 = {
    letterId: firstEnvelope.letterId,
    taskId,
    round: 1,
    material: 'blackboard/task.v1.md',
    materialVersion: 1,
    marker: markerA,
    sessionAlias,
  };
  await fs.writeFile(
    path.join(runDir, 'mailbox', 'outbox', 'receipt-001.json'),
    `${JSON.stringify(receipt1, null, 2)}\n`,
    'utf8'
  );

  const secondCallStartedEpoch = Date.now();
  const secondResult = await client.callTool({
    name: 'receive',
    arguments: {},
  });
  const secondCallDurationMs = Date.now() - secondCallStartedEpoch;
  const secondEnvelope = envelopeFromToolResult(secondResult);
  assert.equal(secondEnvelope.letterId, `${taskId}-L002`);
  assert.equal(secondEnvelope.round, 2);
  assert.equal(secondEnvelope.material, 'blackboard/task.v2.md');
  assert.notEqual(secondEnvelope.letterId, firstEnvelope.letterId);
  assert.equal(secondCallDurationMs >= minDelaySeconds * 1000, true);

  const taskV2 = await fs.readFile(
    path.join(runDir, 'blackboard', 'task.v2.md'),
    'utf8'
  );
  const markerB = taskV2.match(/^标记：(.+)$/m)?.[1]?.trim();
  assert.ok(markerB, 'second task sheet has marker B');
  assert.notEqual(markerA, markerB);
  assert.equal(JSON.stringify(secondEnvelope).includes(markerB), false);
  const receipt2 = {
    letterId: secondEnvelope.letterId,
    taskId,
    round: 2,
    material: 'blackboard/task.v2.md',
    materialVersion: 2,
    marker: markerB,
    sessionAlias,
  };
  await fs.writeFile(
    path.join(runDir, 'mailbox', 'outbox', 'receipt-002.json'),
    `${JSON.stringify(receipt2, null, 2)}\n`,
    'utf8'
  );

  const messengerExit = await Promise.race([
    messengerClosed,
    sleep(20_000).then(() => null),
  ]);
  assert.ok(messengerExit, 'messenger exits after both receipts');
  assert.equal(messengerExit.code, 0, `messenger stderr: ${messengerStderr}`);
  const messengerResult = JSON.parse(
    await fs.readFile(
      path.join(runDir, 'runtime', 'messenger-result.json'),
      'utf8'
    )
  );
  assert.equal(messengerResult.valid, true);
  assert.equal(messengerResult.reason, 'both_receipts_verified');
  const proxyState = JSON.parse(
    await fs.readFile(path.join(runDir, 'runtime', 'proxy-state.json'), 'utf8')
  );
  assert.deepEqual(proxyState.consumedLetterIds, [
    `${taskId}-L001`,
    `${taskId}-L002`,
  ]);

  await client.close();
  await Promise.all(cleanup);
  console.log(
    JSON.stringify(
      {
        test: 'rl002-offline-fake-employee',
        pass: true,
        realClientStarted: false,
        credentialsRead: false,
        minDelaySeconds,
        firstCallDurationMs,
        secondCallDurationMs,
        firstEnvelope,
        secondEnvelope,
        markerASha256: sha256(markerA),
        markerBSha256: sha256(markerB),
        consumedLetterIds: proxyState.consumedLetterIds,
        messengerResult: messengerResult.reason,
        runDir,
      },
      null,
      2
    )
  );
} catch (error) {
  failure = error;
  console.error('OFFLINE FAKE EMPLOYEE TEST FAILED');
  console.error(error);
  for (const step of cleanup.reverse()) {
    try {
      await step();
    } catch {}
  }
  process.exitCode = 1;
}

if (failure) {
  // Cleanup already ran; do not present a passing result.
} else {
  // Keep test output focused; cleanup already closed the client and messenger.
}
