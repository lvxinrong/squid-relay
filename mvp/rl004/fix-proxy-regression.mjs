#!/usr/bin/env node
// Actual Proxy regression for the RL-003 review issues:
// 1) unrelated/wrong-round/wrong-material/wrong-decision finish letters are
//    rejected before state change and do not block the valid finish;
// 2) after a task finishes, another task can start at round 1;
// 3) a finish can close a task only once.
// It drives the real Proxy over MCP stdio and checks the persisted state file.

import assert from 'node:assert/strict';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { Client } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';

const here = path.dirname(fileURLToPath(import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const recipient = 'employee-fix';
const taskId = 'RL-FIX-R1';
const runDir = path.resolve(
  process.argv[2] ??
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl004-fix-proxy-')))
);
await fs.rm(runDir, { recursive: true, force: true });
await fs.mkdir(path.join(runDir, 'runtime'), { recursive: true, mode: 0o700 });
await fs.mkdir(path.join(runDir, 'mailbox', 'inbox'), {
  recursive: true,
  mode: 0o700,
});

const bindingsPath = path.join(runDir, 'runtime', 'task-bindings.json');
const statePath = path.join(runDir, 'runtime', 'proxy-state.json');
const eventsPath = path.join(runDir, 'runtime', 'proxy-events.jsonl');

function bindingFor(taskIdValue, materials, finishMaterial, decision, recipientValue) {
  return {
    taskId: taskIdValue,
    workRounds: materials.map((material, index) => ({
      round: index + 1,
      material,
    })),
    finish: {
      round: materials.length,
      material: finishMaterial,
      decision,
    },
    recipient: recipientValue,
  };
}
async function writeBindings(tasks) {
  const tmp = `${bindingsPath}.tmp`;
  await fs.writeFile(
    tmp,
    `${JSON.stringify({ version: 1, recipient, tasks }, null, 2)}\n`,
    'utf8'
  );
  await fs.rename(tmp, bindingsPath);
}
async function saveLetter(letter, suffix = letter.letterId) {
  const fileName = `letter-${suffix}.json`;
  await fs.writeFile(
    path.join(runDir, 'mailbox', 'inbox', fileName),
    `${JSON.stringify(letter, null, 2)}\n`,
    'utf8'
  );
  return fileName;
}
function work(round, letterId, material, overrides = {}) {
  return {
    kind: 'work',
    taskId,
    round,
    letterId,
    material,
    recipient,
    ...overrides,
  };
}
function finish(letterId, overrides = {}) {
  return {
    kind: 'finish',
    taskId,
    round: 3,
    letterId,
    material: 'blackboard/decision-finish.md',
    recipient,
    decision: '通过并收工',
    ...overrides,
  };
}
function envelopeFromResult(result) {
  const text = result?.content?.find((item) => item.type === 'text')?.text;
  assert.equal(typeof text, 'string', 'Proxy returned text content');
  return JSON.parse(text);
}
async function readState() {
  return JSON.parse(await fs.readFile(statePath, 'utf8'));
}

const taskT = bindingFor(
  taskId,
  [
    'blackboard/task.v1.md',
    'blackboard/task.v2.md',
    'blackboard/task.v3.md',
  ],
  'blackboard/decision-finish.md',
  '通过并收工',
  recipient
);
await writeBindings([taskT]);

const invalidFinishIds = [
  `${taskId}-FIN-OTHER`,
  `${taskId}-FIN-ROUND`,
  `${taskId}-FIN-MATERIAL`,
  `${taskId}-FIN-DECISION`,
  `${taskId}-FIN-RECIPIENT`,
];

const transport = new StdioClientTransport({
  command: process.execPath,
  args: [path.join(here, '..', 'rl003', 'proxy.mjs')],
  cwd: runDir,
  env: {
    RELAY_RUN_DIR: runDir,
    RELAY_RECIPIENT: recipient,
    RELAY_MAX_WAIT_MS: '2500',
    RELAY_MAX_RECEIVE_CALLS: '20',
  },
  stderr: 'pipe',
});
const client = new Client({ name: 'rl004-fix-proxy-regression', version: '0.1.0' });
await client.connect(transport);

try {
  // Correct round 1.
  await saveLetter(work(1, `${taskId}-L001`, 'blackboard/task.v1.md'));
  const first = envelopeFromResult(
    await client.callTool({ name: 'receive', arguments: {} })
  );
  assert.equal(first.letterId, `${taskId}-L001`);

  // Wrong material version and old round must not be selected; the correct
  // round 2 must still be returned from the same waiting call.
  await saveLetter(
    work(2, `${taskId}-BAD-MATERIAL-R2`, 'blackboard/task.v3.md')
  );
  await saveLetter(
    work(1, `${taskId}-STALE-R1`, 'blackboard/task.v1.md')
  );
  const secondCall = client.callTool({ name: 'receive', arguments: {} });
  const early = await Promise.race([
    secondCall.then(() => true),
    sleep(600).then(() => false),
  ]);
  assert.equal(early, false, 'bad material/old round must not return immediately');
  await saveLetter(work(2, `${taskId}-L002`, 'blackboard/task.v2.md'));
  const second = envelopeFromResult(await secondCall);
  assert.equal(second.letterId, `${taskId}-L002`);

  await saveLetter(work(3, `${taskId}-L003`, 'blackboard/task.v3.md'));
  const third = envelopeFromResult(
    await client.callTool({ name: 'receive', arguments: {} })
  );
  assert.equal(third.letterId, `${taskId}-L003`);

  // Put five different invalid finish letters in the inbox while the Proxy is
  // waiting for a finish decision.
  await saveLetter(finish(`${taskId}-FIN-OTHER`, { taskId: 'OTHER-TASK' }));
  await saveLetter(finish(`${taskId}-FIN-ROUND`, { round: 2 }));
  await saveLetter(
    finish(`${taskId}-FIN-MATERIAL`, {
      material: 'blackboard/other.md',
    })
  );
  await saveLetter(
    finish(`${taskId}-FIN-DECISION`, { decision: '退稿' })
  );
  await saveLetter(
    finish(`${taskId}-FIN-RECIPIENT`, { recipient: 'another-employee' })
  );

  const finishCall = client.callTool({ name: 'receive', arguments: {} });
  await sleep(800);
  const midState = await readState();
  assert.equal(midState.tasks[taskId].finished, false);
  for (const id of invalidFinishIds) {
    assert.equal(
      midState.consumedLetterIds.includes(id),
      false,
      `${id} must not be consumed`
    );
  }
  assert.equal(
    (await fs.readdir(path.join(runDir, 'mailbox', 'inbox'))).length,
    10
  );

  await saveLetter(finish(`${taskId}-L004`));
  const validFinish = envelopeFromResult(await finishCall);
  assert.equal(validFinish.letterId, `${taskId}-L004`);
  assert.equal(validFinish.kind, 'finish');
  const afterFinish = await readState();
  assert.equal(afterFinish.tasks[taskId].finished, true);
  for (const id of invalidFinishIds) {
    assert.equal(afterFinish.consumedLetterIds.includes(id), false);
  }

  // A second finish for the finished task must not close it again or be
  // delivered; a new task starts at round 1 using its own binding.
  const taskB = bindingFor(
    'RL-FIX-R2',
    ['blackboard/task-b.v1.md'],
    'blackboard/decision-finish-b.md',
    '通过并收工',
    recipient
  );
  await writeBindings([taskT, taskB]);
  await saveLetter(
    finish(`${taskId}-L004-DUPLICATE`, { letterId: `${taskId}-L004-DUPLICATE` })
  );
  await saveLetter({
    kind: 'work',
    taskId: 'RL-FIX-R2',
    round: 1,
    letterId: 'RL-FIX-R2-L001',
    material: 'blackboard/task-b.v1.md',
    recipient,
  });
  const newTaskEnvelope = envelopeFromResult(
    await client.callTool({ name: 'receive', arguments: {} })
  );
  assert.equal(newTaskEnvelope.letterId, 'RL-FIX-R2-L001');

  // No further valid letter remains. The duplicate finish for the old task
  // must not be delivered; the receive call must time out instead.
  let unexpected = null;
  try {
    const result = await client.callTool({ name: 'receive', arguments: {} });
    const text = result?.content?.find((item) => item.type === 'text')?.text;
    try {
      unexpected = JSON.parse(text);
    } catch {
      unexpected = null;
    }
  } catch {
    unexpected = null;
  }
  assert.equal(unexpected, null, 'a finished task finish must not be delivered twice');

  const finalState = await readState();
  assert.equal(finalState.tasks[taskId].finished, true);
  assert.equal(finalState.tasks['RL-FIX-R2'].maxDeliveredWorkRound, 1);
  assert.equal(finalState.tasks['RL-FIX-R2'].finished, false);
  assert.deepEqual(finalState.consumedLetterIds, [
    `${taskId}-L001`,
    `${taskId}-L002`,
    `${taskId}-L003`,
    `${taskId}-L004`,
    'RL-FIX-R2-L001',
  ]);
  const events = (await fs.readFile(eventsPath, 'utf8'))
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
  const reasons = new Set(
    events
      .filter((event) => event.event === 'letter_rejected')
      .map((event) => event.reason)
  );
  for (const reason of [
    'finish_task_unknown',
    'finish_round_mismatch',
    'finish_material_mismatch',
    'finish_decision_mismatch',
    'round_not_next',
    'material_version_mismatch',
    'finish_task_finished',
  ]) {
    assert.equal(reasons.has(reason), true, `missing rejection reason ${reason}`);
  }
  const tempFiles = (await fs.readdir(path.join(runDir, 'runtime'))).filter(
    (name) => name.startsWith('mailbox-save-') && name.endsWith('.tmp')
  );
  assert.deepEqual(tempFiles, []);
  console.log(
    JSON.stringify(
      {
        test: 'rl004-fix-proxy-regression',
        pass: true,
        realDshStarted: false,
        credentialsRead: false,
        runDir,
        invalidFinishIds,
        consumedAfterTest: finalState.consumedLetterIds,
        rejectedReasons: [...reasons].sort(),
        duplicateFinishNotDelivered: true,
        newTaskStartedAtRound1AfterPriorFinish: true,
      },
      null,
      2
    )
  );
} finally {
  await client.close().catch(() => {});
}
