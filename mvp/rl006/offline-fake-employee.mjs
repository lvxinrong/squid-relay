#!/usr/bin/env node
// RL-006 offline workflow integration: prepared temporary pilot, real scripted
// supervisor, one real local Proxy, and a deterministic fake MCP employee.
// No DSH/DeepSeek is started and no credentials are read.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { PILOT_RECIPIENT, PILOT_TASK_ID, LETTER_IDS } from './config.mjs';
import { preparePilot } from './prepare-pilot.mjs';
import { checkDraftCard, checkRevisionCard } from './rules.mjs';
import { readPilotLetters } from './messenger.mjs';
import { draftCard, revisionCard } from './offline-fixtures.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const sha256 = (text) => createHash('sha256').update(text).digest('hex');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const root = path.resolve(
  process.argv[2] ??
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl006-fake-')))
);
const evidenceRoot = path.resolve(process.argv[3] ?? '');
if (!process.argv[3]) {
  console.error('usage: offline-fake-employee.mjs <root> <evidence-root>');
  process.exit(2);
}
await fs.rm(root, { recursive: true, force: true });
const pilot = path.join(root, 'pilot');
const runDir = path.join(root, 'run');
await fs.mkdir(runDir, { recursive: true });
await preparePilot({ pilotDir: pilot, evidenceRoot });

let supervisor = null;
let client = null;
let pass = false;
try {
  supervisor = spawn(
    process.execPath,
    [
      path.join(here, 'trial-supervisor.mjs'),
      '--pilot',
      pilot,
      '--run-dir',
      runDir,
      '--condition-timeout-seconds',
      '45',
      '--board-probe-seconds',
      '0.5',
    ],
    { cwd: pilot, env: { ...process.env }, stdio: ['ignore', 'ignore', 'pipe'] }
  );
  let supervisorStderr = '';
  supervisor.stderr.on('data', (chunk) => {
    supervisorStderr += chunk.toString();
  });
  const supervisorClosed = new Promise((resolve) => {
    supervisor.once('close', (code, signal) => resolve({ code, signal }));
  });
  for (let count = 0; count < 400; count += 1) {
    try {
      await fs.access(path.join(runDir, 'runtime', 'supervisor-ready.json'));
      break;
    } catch {
      await sleep(25);
    }
  }
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [path.join(here, '..', 'rl003', 'proxy.mjs')],
    cwd: pilot,
    env: {
      RELAY_RUN_DIR: pilot,
      RELAY_RUNTIME_DIR: path.join(runDir, 'proxy-runtime'),
      RELAY_INBOX_DIR: path.join(pilot, 'inbox'),
      RELAY_RECIPIENT: PILOT_RECIPIENT,
      RELAY_MAX_WAIT_MS: '30000',
      RELAY_MAX_RECEIVE_CALLS: '8',
    },
    stderr: 'pipe',
  });
  client = new Client({ name: 'rl006-offline-fake', version: '0.1.0' });
  await client.connect(transport);
  const received = [];
  for (let step = 0; step < 6; step += 1) {
    const result = await client.callTool({ name: 'receive', arguments: {} });
    const text = result?.content?.find((item) => item.type === 'text')?.text;
    assert.equal(typeof text, 'string');
    const envelope = JSON.parse(text);
    received.push({
      letterId: envelope.letterId,
      kind: envelope.kind,
      material: envelope.material,
      round: envelope.round,
    });
    if (envelope.kind === 'finish') {
      assert.equal(envelope.decision, '演练通过并收工');
      await fs.writeFile(
        path.join(pilot, 'outbox', 'close-ack.json'),
        `${JSON.stringify(
          {
            taskId: PILOT_TASK_ID,
            round: envelope.round,
            letterId: envelope.letterId,
            material: envelope.material,
            decision: envelope.decision,
            sessionAlias: PILOT_RECIPIENT,
          },
          null,
          2
        )}\n`,
        'utf8'
      );
      break;
    }
    if (envelope.material === 'task.md') {
      await fs.writeFile(path.join(pilot, 'report.md'), draftCard, 'utf8');
      await fs.writeFile(
        path.join(pilot, 'outbox', 'receipt-001.json'),
        `${JSON.stringify(
          {
            taskId: PILOT_TASK_ID,
            round: 1,
            letterId: envelope.letterId,
            material: 'task.md',
            reportPath: 'report.md',
            sessionAlias: PILOT_RECIPIENT,
          },
          null,
          2
        )}\n`,
        'utf8'
      );
    } else if (envelope.material === 'review-v1.md') {
      await fs.writeFile(path.join(pilot, 'report-v2.md'), revisionCard, 'utf8');
      await fs.writeFile(
        path.join(pilot, 'outbox', 'receipt-002.json'),
        `${JSON.stringify(
          {
            taskId: PILOT_TASK_ID,
            round: 2,
            letterId: envelope.letterId,
            material: 'review-v1.md',
            reportPath: 'report-v2.md',
            sessionAlias: PILOT_RECIPIENT,
          },
          null,
          2
        )}\n`,
        'utf8'
      );
    } else {
      throw new Error(`unknown material ${envelope.material}`);
    }
  }
  const supervisorExit = await Promise.race([
    supervisorClosed,
    sleep(15000).then(() => null),
  ]);
  assert.ok(supervisorExit, 'supervisor completed');
  assert.equal(supervisorExit.code, 0, `supervisor stderr: ${supervisorStderr}`);
  const result = JSON.parse(
    await fs.readFile(path.join(runDir, 'runtime', 'supervisor-result.json'), 'utf8')
  );
  assert.equal(result.valid, true);
  assert.equal(result.reason, 'scripted_one_task_one_revision_one_finish_completed');
  assert.equal(result.scripted, true);
  assert.equal(result.realSuperiorAcceptance, false);
  assert.equal(result.checks.boardProbeNoNewWork, true);
  assert.equal(result.boardProbe.waitedMs >= 450, true);
  assert.equal(result.boardProbe.dshToolCallsBefore, 0);
  assert.equal(result.boardProbe.dshToolCallsAfter, 0);
  assert.equal(checkDraftCard(await fs.readFile(path.join(pilot, 'report.md'), 'utf8')).valid, true);
  assert.equal(
    checkRevisionCard(await fs.readFile(path.join(pilot, 'report-v2.md'), 'utf8')).valid,
    true
  );
  const reviewV1 = await fs.readFile(path.join(pilot, 'review-v1.md'), 'utf8');
  const review = await fs.readFile(path.join(pilot, 'review.md'), 'utf8');
  assert.equal(reviewV1.includes('不是老墨/院长的真实验收'), true);
  assert.equal(review.includes('不是老墨/院长的真实验收'), true);
  const letters = await readPilotLetters(pilot);
  assert.equal(letters.letters.length, 3);
  const outbox = (await fs.readdir(path.join(pilot, 'outbox'))).sort();
  assert.deepEqual(outbox, ['close-ack.json', 'receipt-001.json', 'receipt-002.json']);
  assert.deepEqual(
    received.map((item) => item.letterId),
    [LETTER_IDS.initial, LETTER_IDS.revision, LETTER_IDS.finish]
  );
  // Read-only CLI check: file tree must be unchanged by status/letters/show.
  const treeBefore = await hashTree(pilot);
  const status = await runCli(['status', '--pilot', pilot, '--state', path.join(runDir, 'proxy-runtime')]);
  const lettersCli = await runCli([
    'letters',
    '--pilot',
    pilot,
    '--state',
    path.join(runDir, 'proxy-runtime'),
  ]);
  const shown = await runCli(['show', '--pilot', pilot, 'report-v2.md']);
  const evidence = await runCli(['evidence', '--pilot', pilot]);
  const treeAfter = await hashTree(pilot);
  assert.equal(JSON.stringify(treeBefore) === JSON.stringify(treeAfter), true);
  assert.equal(JSON.parse(status).reviews['review.md'].scriptedDisclaimer, true);
  assert.equal(JSON.parse(lettersCli).pendingLetterIds.length, 0);
  assert.equal(shown.includes('## 5. 证据出处'), true);
  assert.equal(JSON.parse(evidence).evidence.length > 5, true);
  pass = true;
  console.log(
    JSON.stringify(
      {
        test: 'rl006-offline-fake-employee',
        pass,
        realDshStarted: false,
        credentialsRead: false,
        taskId: PILOT_TASK_ID,
        root,
        received,
        supervisor: { valid: result.valid, reason: result.reason },
        boardProbe: {
          waitedMs: result.boardProbe.waitedMs,
          dshToolCallsBefore: result.boardProbe.dshToolCallsBefore,
          dshToolCallsAfter: result.boardProbe.dshToolCallsAfter,
          waitingCallUnchanged: result.boardProbe.waitingCallUnchanged,
        },
        reviewsMarkedScripted: true,
        cliReadOnlyStatus: true,
        automaticActions: [],
      },
      null,
      2
    )
  );
} catch (error) {
  console.error('RL-006 OFFLINE FAKE EMPLOYEE TEST FAILED');
  console.error(error);
  process.exitCode = 1;
} finally {
  await client?.close().catch(() => {});
  if (supervisor && supervisor.exitCode === null) {
    supervisor.kill('SIGTERM');
    await sleep(200);
    if (supervisor.exitCode === null) supervisor.kill('SIGKILL');
  }
}
if (!pass) process.exitCode = 1;

async function hashTree(rootDir) {
  const out = {};
  async function walk(dir) {
    const entries = await fs.readdir(dir, { withFileTypes: true });
    for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) await walk(full);
      else out[path.relative(rootDir, full)] = sha256(await fs.readFile(full, 'utf8'));
    }
  }
  await walk(rootDir);
  return out;
}
async function runCli(args) {
  const { execFile } = await import('node:child_process');
  const { promisify } = await import('node:util');
  const { stdout } = await promisify(execFile)(
    process.execPath,
    [path.join(here, 'pilot-cli.mjs'), ...args],
    { timeout: 15000, maxBuffer: 8 * 1024 * 1024 }
  );
  return stdout;
}
