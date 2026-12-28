#!/usr/bin/env node
// RL-005 offline integration: real supervisor and two real local Proxies,
// driven by fake MCP employees. No DSH, no model, no credentials.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { computeTaskAnswer, parseTaskSpec } from '../rl003/relay-core.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const taskId = 'RL-005-OFFLINE';
const root = path.resolve(
  process.argv[2] ??
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl005-fake-')))
);
await fs.rm(root, { recursive: true, force: true });
const employees = [
  { key: 'a', alias: 'employee-rl005-a', dir: path.join(root, 'employees', 'a') },
  { key: 'b', alias: 'employee-rl005-b', dir: path.join(root, 'employees', 'b') },
];
for (const employee of employees) {
  await fs.mkdir(employee.dir, { recursive: true, mode: 0o700 });
  await fs.writeFile(
    path.join(employee.dir, 'prompt.txt'),
    `Offline fake employee ${employee.alias}; one initial prompt only.\n`,
    'utf8'
  );
}

let supervisor = null;
const clients = [];
let pass = false;
try {
  supervisor = spawn(
    process.execPath,
    [
      path.join(here, 'supervisor.mjs'),
      '--root',
      root,
      '--task-id',
      taskId,
      '--condition-timeout-seconds',
      '45',
      '--fault-observation-ms',
      '400',
    ],
    { cwd: root, env: { ...process.env }, stdio: ['ignore', 'ignore', 'pipe'] }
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
      await fs.access(path.join(root, 'runtime', 'supervisor-ready.json'));
      break;
    } catch {
      await sleep(25);
    }
  }
  for (const employee of employees) {
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [path.join(here, '..', 'rl003', 'proxy.mjs')],
      cwd: employee.dir,
      env: {
        RELAY_RUN_DIR: employee.dir,
        RELAY_RECIPIENT: employee.alias,
        RELAY_MAX_WAIT_MS: '30000',
        RELAY_MAX_RECEIVE_CALLS: '8',
      },
      stderr: 'pipe',
    });
    const client = new Client({
      name: `offline-fake-${employee.key}`,
      version: '0.1.0',
    });
    await client.connect(transport);
    clients.push({ employee, client });
  }
  await fs.writeFile(
    path.join(root, 'runtime', 'dsh-ownership.json'),
    `${JSON.stringify(
      {
        generatedAt: new Date().toISOString(),
        generatedAtEpoch: Date.now(),
        launcherPid: process.pid,
        offlineFake: true,
        note:
          'The fake MCP employee process is the parent of each real local Proxy in this offline test',
        employees: employees.map((employee) => ({
          employee: employee.alias,
          employeeKey: employee.key,
          dshPid: process.pid,
          workspace: `employees/${employee.key}`,
        })),
      },
      null,
      2
    )}\n`
  );

  const runFakeEmployee = async ({ employee, client }) => {
    const received = [];
    let transportError = null;
    for (let step = 0; step < 8; step += 1) {
      let result;
      try {
        result = await client.callTool({ name: 'receive', arguments: {} });
      } catch (error) {
        transportError = String(error?.message ?? error).slice(0, 300);
        break;
      }
      const text = result?.content?.find((item) => item.type === 'text')?.text;
      assert.equal(typeof text, 'string');
      const envelope = JSON.parse(text);
      received.push({
        letterId: envelope.letterId,
        taskId: envelope.taskId,
        kind: envelope.kind,
        round: envelope.round,
        material: envelope.material,
      });
      if (envelope.kind === 'finish') break;
      const taskText = await fs.readFile(
        path.join(employee.dir, envelope.material),
        'utf8'
      );
      const marker = taskText.match(/^标记：(.+)$/m)?.[1]?.trim();
      assert.ok(marker);
      const spec = parseTaskSpec(taskText);
      assert.equal(spec.mode, 'concat');
      const answer = computeTaskAnswer(spec);
      const reportPath = taskText.match(/把本轮报告写成 JSON 文件 `([^`]+)`/)?.[1];
      const receiptPath = taskText.match(/把本轮回执写成 JSON 文件 `([^`]+)`/)?.[1];
      assert.ok(reportPath);
      assert.ok(receiptPath);
      await fs.writeFile(
        path.join(employee.dir, reportPath),
        `${JSON.stringify(
          {
            taskId: envelope.taskId,
            round: envelope.round,
            letterId: envelope.letterId,
            material: envelope.material,
            materialVersion: 1,
            marker,
            answer,
            basedOnReport: null,
          },
          null,
          2
        )}\n`,
        'utf8'
      );
      await fs.writeFile(
        path.join(employee.dir, receiptPath),
        `${JSON.stringify(
          {
            taskId: envelope.taskId,
            round: envelope.round,
            letterId: envelope.letterId,
            material: envelope.material,
            materialVersion: 1,
            marker,
            reportPath,
            answer,
            sessionAlias: employee.alias,
          },
          null,
          2
        )}\n`,
        'utf8'
      );
    }
    return { employee: employee.alias, employeeKey: employee.key, received, transportError };
  };
  const fakeRuns = employees.map((employee) => {
    const client = clients.find((item) => item.employee.key === employee.key).client;
    return runFakeEmployee({ employee, client });
  });
  const supervisorExit = await Promise.race([
    supervisorClosed,
    sleep(15000).then(() => null),
  ]);
  assert.ok(supervisorExit, 'supervisor completed');
  assert.equal(supervisorExit.code, 0, `supervisor stderr: ${supervisorStderr}`);
  const supervisorResult = JSON.parse(
    await fs.readFile(path.join(root, 'runtime', 'supervisor-result.json'), 'utf8')
  );
  assert.equal(supervisorResult.valid, true);
  assert.equal(
    supervisorResult.reason,
    'a_proxy_exit_observed_and_b_continued_in_original_session'
  );
  // The result was already captured while the clients were alive. Close the
  // fake clients now (test cleanup, not part of the drill's fault injection).
  for (const { client } of clients) await client.close().catch(() => {});
  const fakeResults = await Promise.allSettled(fakeRuns);
  const fakeA = fakeResults[0].value;
  const fakeB = fakeResults[1].value;
  assert.deepEqual(
    fakeB.received.map((item) => item.letterId),
    ['RL-005-B-L001', 'RL-005-B2-L001']
  );
  assert.deepEqual(
    fakeA.received.map((item) => item.letterId),
    ['RL-005-A-L001']
  );
  assert.equal(fakeA.received.some((item) => item.letterId === 'RL-005-A2-L001'), false);
  assert.match(fakeA.transportError ?? '', /closed|connection|EOF|disconnected|not connected/i);
  const status = JSON.parse(
    await fs.readFile(
      path.join(root, 'runtime', 'status', 'after-b-new-task-1.json'),
      'utf8'
    )
  );
  assert.equal(status.workConnectionSeparated, true);
  assert.equal(status.employees.a.work.counts.reportsOnDisk, 1);
  assert.equal(status.employees.a.work.counts.pendingLetters, 1);
  assert.equal(status.employees.a.work.consistency.acceptedCount, 0);
  assert.equal(status.employees.a.connection.recordedFault.exitObserved, true);
  assert.equal(
    status.employees.a.connection.recordedFault.sessionExitInferredFromProxyExit,
    false
  );
  assert.equal(status.employees.b.work.counts.reportsOnDisk, 2);
  pass = true;
  console.log(
    JSON.stringify(
      {
        test: 'rl005-offline-fake-proxy-fault',
        pass,
        realDshStarted: false,
        credentialsRead: false,
        taskId,
        root,
        fakeA,
        fakeB,
        supervisor: { valid: supervisorResult.valid, reason: supervisorResult.reason },
        checks: {
          aStoppedAfterOneDelivery: true,
          followUpPendingNotConsumed: true,
          bContinuedAfterFault: true,
          workAndConnectionSeparated: true,
        },
        automaticActions: [],
      },
      null,
      2
    )
  );
} catch (error) {
  console.error('RL-005 OFFLINE FAKE FAULT TEST FAILED');
  console.error(error);
  process.exitCode = 1;
} finally {
  for (const { client } of clients) await client.close().catch(() => {});
  if (supervisor && supervisor.exitCode === null) {
    supervisor.kill('SIGTERM');
    await sleep(200);
    if (supervisor.exitCode === null) supervisor.kill('SIGKILL');
  }
}
if (!pass) process.exitCode = 1;
