// Offline RL-005 recovery fixtures. These create local JSON files only; they
// never start a DSH session, a Proxy, or read credentials.

import { createHash } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import { diagnosePersistence, inspectPersistence } from './recovery.mjs';

const sha256 = (buffer) => createHash('sha256').update(buffer).digest('hex');
async function listFiles(root) {
  const out = [];
  async function walk(dir) {
    let entries = [];
    try {
      entries = await fs.readdir(dir, { withFileTypes: true });
    } catch (error) {
      if (error?.code === 'ENOENT') return;
      throw error;
    }
    for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) await walk(full);
      else out.push(full);
    }
  }
  await walk(root);
  return out;
}
async function hashFileTree(root) {
  const hashes = {};
  for (const file of await listFiles(root)) {
    hashes[path.relative(root, file)] = sha256(await fs.readFile(file));
  }
  return hashes;
}
async function writeJson(filePath, value) {
  await fs.mkdir(path.dirname(filePath), { recursive: true, mode: 0o700 });
  await fs.writeFile(filePath, `${JSON.stringify(value, null, 2)}\n`, 'utf8');
}

const taskId = 'RL-005-OFFLINE';
const round = 1;
const letterId = 'RL-005-O-L001';
const recipient = 'employee-rl005-offline';
const marker = 'RL005-OFFLINE-MARKER';
const answer = '庭院雨竹影窗棂';
const material = 'blackboard/task.v1.md';
const letter = {
  kind: 'work',
  taskId,
  round,
  letterId,
  material,
  recipient,
};
const report = {
  taskId,
  round,
  letterId,
  material,
  materialVersion: 1,
  marker,
  answer,
  basedOnReport: null,
};
const receipt = {
  taskId,
  round,
  letterId,
  material,
  materialVersion: 1,
  marker,
  reportPath: 'reports/report-001.json',
  answer,
  sessionAlias: recipient,
};

async function baseFiles(dir) {
  await fs.mkdir(path.join(dir, 'mailbox', 'inbox'), {
    recursive: true,
    mode: 0o700,
  });
  await writeJson(path.join(dir, 'mailbox', 'inbox', `letter-${letterId}.json`), letter);
  await writeJson(path.join(dir, 'blackboard', 'task.v1.md'), '# offline fixture\n');
}
async function consumedFiles(dir, { toolReturn }) {
  await writeJson(path.join(dir, 'runtime', 'proxy-state.json'), {
    receiveCount: 1,
    consumedLetterIds: [letterId],
    maxDeliveredWorkRound: 1,
    finished: false,
    tasks: {},
  });
  const events = [
    {
      ts: new Date(0).toISOString(),
      epochMs: 0,
      pid: 999999,
      event: 'receive_call',
      callId: 'offline-receive-1',
      receiveIndex: 1,
    },
    {
      ts: new Date(1).toISOString(),
      epochMs: 1,
      pid: 999999,
      event: 'letter_consumed',
      callId: 'offline-receive-1',
      receiveIndex: 1,
      envelope: letter,
    },
  ];
  if (toolReturn) {
    events.push({
      ts: new Date(2).toISOString(),
      epochMs: 2,
      pid: 999999,
      event: 'tool_return',
      callId: 'offline-receive-1',
      receiveIndex: 1,
      returned: letter,
    });
  }
  await fs.writeFile(
    path.join(dir, 'runtime', 'proxy-events.jsonl'),
    `${events.map((event) => JSON.stringify(event)).join('\n')}\n`,
    'utf8'
  );
}

export async function buildRecoveryFixtures(root) {
  await fs.rm(root, { recursive: true, force: true });
  await fs.mkdir(root, { recursive: true, mode: 0o700 });
  const definitions = [
    {
      key: 'submit_retry',
      label: '提交重试（离线模拟客户端重写同一报告/回执）',
      submissionAttempts: 2,
      build: async (dir) => {
        await baseFiles(dir);
        await consumedFiles(dir, { toolReturn: true });
        // Simulated client retry: the same paths are written twice with the
        // same payload. A real final-file reader must still see one delivery.
        for (const attempt of [1, 2]) {
          await writeJson(path.join(dir, 'reports', 'report-001.json'), report);
          await writeJson(
            path.join(dir, 'mailbox', 'outbox', 'receipt-001.json'),
            receipt
          );
          await writeJson(
            path.join(dir, 'runtime', 'offline-simulated-retry.json'),
            { simulatedWriteAttempt: attempt, sameLetterId: letterId }
          );
        }
      },
    },
    {
      key: 'report_without_receipt',
      label: '交付写入与通知保存之间中断',
      submissionAttempts: null,
      build: async (dir) => {
        await baseFiles(dir);
        await consumedFiles(dir, { toolReturn: true });
        await writeJson(path.join(dir, 'reports', 'report-001.json'), report);
      },
    },
    {
      key: 'consumed_not_confirmed',
      label: '取信后未确认（Proxy 已消费，但未记录 tool_return）',
      submissionAttempts: null,
      build: async (dir) => {
        await baseFiles(dir);
        await consumedFiles(dir, { toolReturn: false });
      },
    },
    {
      key: 'never_waiting',
      label: '员工从未进入等待',
      submissionAttempts: null,
      build: async (dir) => {
        await baseFiles(dir);
      },
    },
  ];
  const cases = [];
  for (const definition of definitions) {
    const dir = path.join(root, 'employees', definition.key);
    await fs.mkdir(dir, { recursive: true, mode: 0o700 });
    await definition.build(dir);
    const before = await hashFileTree(dir);
    const snapshot = await inspectPersistence(dir, recipient);
    const diagnosis = diagnosePersistence(
      snapshot,
      definition.submissionAttempts === null
        ? {}
        : { submissionAttempts: definition.submissionAttempts }
    );
    const after = await hashFileTree(dir);
    const readOnly = JSON.stringify(before) === JSON.stringify(after);
    cases.push({
      key: definition.key,
      label: definition.label,
      directory: `employees/${definition.key}`,
      recipient,
      simulatedSubmissionAttempts: definition.submissionAttempts,
      letterId,
      diagnosis: diagnosis.letters[0],
      allDiagnoses: diagnosis,
      reader: {
        filesBefore: before,
        filesAfter: after,
        filesUnchanged: readOnly,
        writesPerformed: false,
        automaticActions: [],
      },
    });
  }
  return {
    test: 'rl005-offline-recovery-fixtures',
    realDshStarted: false,
    proxyStarted: false,
    credentialsRead: false,
    generatedAt: new Date().toISOString(),
    root,
    cases,
  };
}
