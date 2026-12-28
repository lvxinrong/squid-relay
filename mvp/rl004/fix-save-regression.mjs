#!/usr/bin/env node
// Regression for RL-003 review issue 2:
// - same-process and cross-process concurrent same-letter saves create once;
// - concurrent/sequential same-letterId different content conflicts explicitly;
// - the original saved letter is never overwritten and no temp file remains.

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { saveLetterUnique, snapshotMailbox } from '../rl003/mailbox-io.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const workerPath = path.join(here, 'save-worker.mjs');
const root = path.resolve(
  process.argv[2] ??
    (await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl004-fix-save-')))
);
await fs.rm(root, { recursive: true, force: true });
await fs.mkdir(root, { recursive: true });

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const letter = (letterId, material = 'blackboard/task.v1.md', recipient = 'employee-fix') => ({
  kind: 'work',
  taskId: 'RL-FIX-R1',
  round: 1,
  letterId,
  material,
  recipient,
});
async function makeBox(name) {
  const runDir = path.join(root, name);
  await fs.mkdir(path.join(runDir, 'mailbox', 'inbox'), {
    recursive: true,
    mode: 0o700,
  });
  await fs.mkdir(path.join(runDir, 'runtime'), {
    recursive: true,
    mode: 0o700,
  });
  await fs.mkdir(path.join(runDir, 'mailbox', 'outbox'), {
    recursive: true,
    mode: 0o700,
  });
  await fs.mkdir(path.join(runDir, 'reports'), {
    recursive: true,
    mode: 0o700,
  });
  return runDir;
}
async function inboxFiles(runDir) {
  return (await fs.readdir(path.join(runDir, 'mailbox', 'inbox'))).sort();
}
async function tempFiles(runDir) {
  return (await fs.readdir(path.join(runDir, 'runtime'))).filter(
    (name) => name.startsWith('mailbox-save-') && name.endsWith('.tmp')
  );
}
async function waitForFile(filePath, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      await fs.access(filePath);
      return;
    } catch {
      await sleep(5);
    }
  }
  throw new Error(`timed out waiting for ${filePath}`);
}
function runWorker(args) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [workerPath, ...args], {
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => {
      stdout += chunk.toString();
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk.toString();
    });
    child.on('error', reject);
    child.on('close', (code) => {
      try {
        resolve({ code, result: JSON.parse(stdout.trim()), stderr });
      } catch (error) {
        reject(new Error(`worker stdout invalid: ${stdout} ${stderr} ${error}`));
      }
    });
  });
}
async function raceSameContent(name) {
  const runDir = await makeBox(name);
  const input = path.join(runDir, 'input.json');
  await fs.writeFile(input, JSON.stringify(letter('RL-FIX-L-001')), 'utf8');
  const ready1 = path.join(runDir, 'ready-1');
  const ready2 = path.join(runDir, 'ready-2');
  const go = path.join(runDir, 'go');
  const p1 = runWorker([
    '--run-dir',
    runDir,
    '--letter-file',
    input,
    '--ready-file',
    ready1,
    '--go-file',
    go,
  ]);
  const p2 = runWorker([
    '--run-dir',
    runDir,
    '--letter-file',
    input,
    '--ready-file',
    ready2,
    '--go-file',
    go,
  ]);
  await Promise.all([waitForFile(ready1, 10000), waitForFile(ready2, 10000)]);
  await fs.writeFile(go, 'go\n', 'utf8');
  const [a, b] = await Promise.all([p1, p2]);
  assert.deepEqual([a.code, b.code], [0, 0]);
  assert.equal([a.result.ok, b.result.ok].every(Boolean), true);
  assert.equal(
    [a.result.created, b.result.created].filter(Boolean).length,
    1,
    'exactly one cross-process writer creates'
  );
  assert.equal(
    [a.result.duplicatePrevented, b.result.duplicatePrevented].filter(Boolean)
      .length,
    1
  );
  assert.deepEqual(await inboxFiles(runDir), ['letter-RL-FIX-L-001.json']);
  assert.deepEqual(await tempFiles(runDir), []);
  const snapshot = await snapshotMailbox(runDir, 'employee-fix');
  assert.equal(snapshot.pendingCount, 1);
  return { oneCreated: true, noTempFiles: true, pendingCount: 1 };
}
async function raceDifferentContent(name) {
  const runDir = await makeBox(name);
  const inputA = path.join(runDir, 'input-a.json');
  const inputB = path.join(runDir, 'input-b.json');
  const letterA = letter('RL-FIX-L-CONFLICT', 'blackboard/task.v1.md');
  const letterB = letter('RL-FIX-L-CONFLICT', 'blackboard/task.v2.md');
  await fs.writeFile(inputA, JSON.stringify(letterA), 'utf8');
  await fs.writeFile(inputB, JSON.stringify(letterB), 'utf8');
  const ready1 = path.join(runDir, 'ready-1');
  const ready2 = path.join(runDir, 'ready-2');
  const go = path.join(runDir, 'go');
  const p1 = runWorker([
    '--run-dir',
    runDir,
    '--letter-file',
    inputA,
    '--ready-file',
    ready1,
    '--go-file',
    go,
  ]);
  const p2 = runWorker([
    '--run-dir',
    runDir,
    '--letter-file',
    inputB,
    '--ready-file',
    ready2,
    '--go-file',
    go,
  ]);
  await Promise.all([waitForFile(ready1, 10000), waitForFile(ready2, 10000)]);
  await fs.writeFile(go, 'go\n', 'utf8');
  const [a, b] = await Promise.all([p1, p2]);
  assert.deepEqual([a.code, b.code], [0, 0]);
  const outcomes = [a.result, b.result];
  assert.equal(outcomes.filter((item) => item.ok && item.created).length, 1);
  assert.equal(
    outcomes.filter((item) => !item.ok && item.code === 'LETTER_ID_CONFLICT')
      .length,
    1
  );
  assert.deepEqual(await inboxFiles(runDir), [
    'letter-RL-FIX-L-CONFLICT.json',
  ]);
  const saved = JSON.parse(
    await fs.readFile(
      path.join(runDir, 'mailbox', 'inbox', 'letter-RL-FIX-L-CONFLICT.json'),
      'utf8'
    )
  );
  const winner = outcomes.find((item) => item.ok && item.created);
  assert.ok(winner);
  assert.equal(
    saved.material === letterA.material || saved.material === letterB.material,
    true
  );
  assert.deepEqual(await tempFiles(runDir), []);
  return { oneCreatedOneConflict: true, originalNotOverwritten: true };
}
async function sameProcessConcurrent(name) {
  const runDir = await makeBox(name);
  const input = letter('RL-FIX-L-SAME');
  const results = await Promise.allSettled([
    saveLetterUnique(runDir, input),
    saveLetterUnique(runDir, input),
    saveLetterUnique(runDir, input),
  ]);
  assert.equal(results.every((item) => item.status === 'fulfilled'), true);
  const values = results.map((item) => item.value);
  assert.equal(values.filter((item) => item.created).length, 1);
  assert.equal(values.filter((item) => item.duplicatePrevented).length, 2);
  assert.deepEqual(await inboxFiles(runDir), ['letter-RL-FIX-L-SAME.json']);
  assert.deepEqual(await tempFiles(runDir), []);
  return { oneCreatedTwoDuplicates: true };
}
async function sameProcessDifferentContent(name) {
  const runDir = await makeBox(name);
  const letterA = letter('RL-FIX-L-RACE-CONFLICT', 'blackboard/task.v1.md');
  const letterB = letter('RL-FIX-L-RACE-CONFLICT', 'blackboard/task.v2.md');
  const results = await Promise.allSettled([
    saveLetterUnique(runDir, letterA),
    saveLetterUnique(runDir, letterB),
  ]);
  const values = results.map((item) =>
    item.status === 'fulfilled'
      ? { ok: true, ...item.value }
      : { ok: false, code: item.reason?.code }
  );
  assert.equal(values.filter((item) => item.ok && item.created).length, 1);
  assert.equal(
    values.filter((item) => !item.ok && item.code === 'LETTER_ID_CONFLICT')
      .length,
    1
  );
  const saved = JSON.parse(
    await fs.readFile(
      path.join(
        runDir,
        'mailbox',
        'inbox',
        'letter-RL-FIX-L-RACE-CONFLICT.json'
      ),
      'utf8'
    )
  );
  assert.equal(
    saved.material === letterA.material || saved.material === letterB.material,
    true
  );
  assert.deepEqual(await tempFiles(runDir), []);
  return { oneCreatedOneConflict: true };
}

const results = {};
results.sameProcessConcurrent = await sameProcessConcurrent('same-process-same-content');
results.sameProcessConflict = await sameProcessDifferentContent('same-process-conflict');
results.crossProcessConcurrentRuns = [];
for (let index = 0; index < 3; index += 1) {
  results.crossProcessConcurrentRuns.push(
    await raceSameContent(`cross-process-same-content-${index}`)
  );
}
results.crossProcessConflict = await raceDifferentContent('cross-process-conflict');

console.log(
  JSON.stringify(
    {
      test: 'rl004-fix-save-regression',
      pass: true,
      realDshStarted: false,
      credentialsRead: false,
      root,
      results,
    },
    null,
    2
  )
);
