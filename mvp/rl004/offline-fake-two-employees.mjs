#!/usr/bin/env node
// Offline RL-004 integration with two fake employees. It uses the real local
// supervisor and two real Proxy processes through the MCP Client SDK. It does
// not start DSH/DeepSeek and does not read credentials.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { computeTaskAnswer, parseTaskSpec } from '../rl003/relay-core.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const sha256 = (text) => createHash('sha256').update(text).digest('hex');
const taskId = 'RL-004-OFFLINE';
const root = path.resolve(
  process.argv[2] ??
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl004-offline-')))
);
await fs.rm(root, { recursive: true, force: true });
const employees = [
  { key: 'a', alias: 'employee-rl004-a', dir: path.join(root, 'employees', 'a') },
  { key: 'b', alias: 'employee-rl004-b', dir: path.join(root, 'employees', 'b') },
];
for (const employee of employees) {
  await fs.mkdir(employee.dir, { recursive: true, mode: 0o700 });
  await fs.writeFile(
    path.join(employee.dir, 'prompt.txt'),
    `Offline fake employee ${employee.alias}; no marker, no fixed round count.\n`,
    'utf8'
  );
}

const cleanup = [];
let supervisor = null;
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
      '30',
    ],
    {
      cwd: root,
      env: { ...process.env },
      stdio: ['ignore', 'ignore', 'pipe'],
    }
  );
  let supervisorStderr = '';
  supervisor.stderr.on('data', (chunk) => {
    supervisorStderr += chunk.toString();
  });
  cleanup.push(async () => {
    if (supervisor && supervisor.exitCode === null) {
      supervisor.kill('SIGTERM');
      await sleep(200);
      if (supervisor.exitCode === null) supervisor.kill('SIGKILL');
    }
  });
  const supervisorClosed = new Promise((resolve) => {
    supervisor.once('close', (code, signal) => resolve({ code, signal }));
  });
  let supervisorReady = false;
  for (let count = 0; count < 200; count += 1) {
    try {
      await fs.access(path.join(root, 'runtime', 'supervisor-ready.json'));
      supervisorReady = true;
      break;
    } catch {
      await sleep(25);
    }
  }
  assert.equal(supervisorReady, true, 'supervisor became ready');

  const clients = [];
  const fakeRuns = [];
  for (const employee of employees) {
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [path.join(here, '..', 'rl003', 'proxy.mjs')],
      cwd: employee.dir,
      env: {
        RELAY_RUN_DIR: employee.dir,
        RELAY_RECIPIENT: employee.alias,
        RELAY_MAX_WAIT_MS: '30000',
        RELAY_MAX_RECEIVE_CALLS: '12',
      },
      stderr: 'pipe',
    });
    const client = new Client({
      name: `offline-fake-${employee.key}`,
      version: '0.1.0',
    });
    await client.connect(transport);
    clients.push({ employee, client });
    cleanup.push(async () => {
      await client.close().catch(() => {});
    });
  }

  // A wrong-recipient letter is saved in A's inbox. The actual Proxy A must
  // reject it and keep waiting for A's own letter.
  const wrongLetterPath = path.join(
    employees[0].dir,
    'mailbox',
    'inbox',
    'letter-misaddressed-to-b.json'
  );
  await fs.mkdir(path.dirname(wrongLetterPath), { recursive: true });
  await fs.writeFile(
    wrongLetterPath,
    `${JSON.stringify(
      {
        kind: 'work',
        taskId,
        round: 1,
        letterId: `${taskId}-MISROUTED-B`,
        material: 'blackboard/task.v1.md',
        recipient: employees[1].alias,
      },
      null,
      2
    )}\n`,
    'utf8'
  );

  const runFakeEmployee = async ({ employee, client }) => {
    const received = [];
    let previousReportPath = null;
    let previousAnswer = null;
    for (let step = 0; step < 12; step += 1) {
      const startedAtEpoch = Date.now();
      const result = await client.callTool({ name: 'receive', arguments: {} });
      const text = result?.content?.find((item) => item.type === 'text')?.text;
      assert.equal(typeof text, 'string');
      const envelope = JSON.parse(text);
      received.push({
        ...envelope,
        waitedMs: Date.now() - startedAtEpoch,
      });
      if (envelope.kind === 'finish') {
        const decisionText = await fs.readFile(
          path.join(employee.dir, envelope.material),
          'utf8'
        );
        assert.equal(decisionText.includes('通过并收工'), true);
        assert.equal(envelope.decision, '通过并收工');
        await fs.writeFile(
          path.join(employee.dir, 'mailbox', 'outbox', 'close-ack.json'),
          `${JSON.stringify(
            {
              taskId,
              round: envelope.round,
              letterId: envelope.letterId,
              material: envelope.material,
              decision: envelope.decision,
              sessionAlias: employee.alias,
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
        path.join(employee.dir, envelope.material),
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
      await fs.writeFile(
        path.join(employee.dir, reportPath),
        `${JSON.stringify(
          {
            taskId,
            round: envelope.round,
            letterId: envelope.letterId,
            material: envelope.material,
            materialVersion: envelope.round,
            marker,
            answer,
            basedOnReport: previousReportPath,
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
            taskId,
            round: envelope.round,
            letterId: envelope.letterId,
            material: envelope.material,
            materialVersion: envelope.round,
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
      previousReportPath = reportPath;
      previousAnswer = answer;
    }
    return received;
  };
  for (const { employee, client } of clients) {
    fakeRuns.push(runFakeEmployee({ employee, client }));
  }
  const receivedByEmployee = await Promise.all(fakeRuns);
  const supervisorExit = await Promise.race([
    supervisorClosed,
    sleep(30000).then(() => null),
  ]);
  assert.ok(supervisorExit);
  assert.equal(supervisorExit.code, 0, `supervisor stderr: ${supervisorStderr}`);
  const supervisorResult = JSON.parse(
    await fs.readFile(path.join(root, 'runtime', 'supervisor-result.json'), 'utf8')
  );
  assert.equal(supervisorResult.valid, true);
  assert.equal(supervisorResult.reason, 'two_employees_two_rounds_completed');
  assert.equal(supervisorResult.employees.length, 2);
  assert.deepEqual(
    receivedByEmployee[0].map((item) => item.letterId),
    ['RL-004-A-L001', 'RL-004-A-L002', 'RL-004-A-L003']
  );
  assert.deepEqual(
    receivedByEmployee[1].map((item) => item.letterId),
    ['RL-004-B-L001', 'RL-004-B-L002', 'RL-004-B-L003']
  );
  assert.equal(
    [...receivedByEmployee[0], ...receivedByEmployee[1]].every(
      (item) => item.taskId === taskId
    ),
    true
  );
  for (const item of supervisorResult.employees) {
    assert.equal(item.rounds.length, 2);
    assert.equal(item.finalDeliverables.noThirdWorkReport, true);
    assert.equal(item.finalDeliverables.noExtraWorkReceipt, true);
  }
  const aState = JSON.parse(
    await fs.readFile(
      path.join(employees[0].dir, 'runtime', 'proxy-state.json'),
      'utf8'
    )
  );
  const bState = JSON.parse(
    await fs.readFile(
      path.join(employees[1].dir, 'runtime', 'proxy-state.json'),
      'utf8'
    )
  );
  assert.equal(
    aState.consumedLetterIds.includes(`${taskId}-MISROUTED-B`),
    false
  );
  const aEvents = (await fs.readFile(
    path.join(employees[0].dir, 'runtime', 'proxy-events.jsonl'),
    'utf8'
  ))
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.equal(
    aEvents.some(
      (event) =>
        event.event === 'letter_rejected' &&
        event.reason === 'wrong_recipient' &&
        event.letterId === `${taskId}-MISROUTED-B`
    ),
    true
  );
  for (const { client } of clients) await client.close();
  console.log(
    JSON.stringify(
      {
        test: 'rl004-offline-fake-two-employees',
        pass: true,
        realDshStarted: false,
        credentialsRead: false,
        taskId,
        root,
        employees: employees.map((employee, index) => ({
          employee: employee.alias,
          received: receivedByEmployee[index].map((item) => ({
            letterId: item.letterId,
            kind: item.kind,
            round: item.round,
            waitedMs: item.waitedMs,
          })),
          consumedLetterIds:
            index === 0
              ? aState.consumedLetterIds
              : bState.consumedLetterIds,
        })),
        misaddressedLetterRejectedByActualProxy: true,
        supervisor: supervisorResult.reason,
      },
      null,
      2
    )
  );
} catch (error) {
  console.error('OFFLINE FAKE TWO-EMPLOYEE TEST FAILED');
  console.error(error);
  for (const step of cleanup.reverse()) {
    try {
      await step();
    } catch {}
  }
  process.exitCode = 1;
}
