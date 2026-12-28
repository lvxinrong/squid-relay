// RL-006 offline tests: preset card rules, receipt schemas, and messenger
// save/dedupe/conflict. No DSH, no real model, no credentials.

import assert from 'node:assert/strict';
import test from 'node:test';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  REQUIRED_REFS,
  checkDraftCard,
  checkRevisionCard,
  validateCloseAck,
  validateReceipt,
} from './rules.mjs';
import {
  pilotPendingLetters,
  savePilotLetter,
} from './messenger.mjs';
import { draftCard, revisionCard } from './offline-fixtures.mjs';
import { PILOT_RECIPIENT, PILOT_TASK_ID } from './config.mjs';

let root;
let pilot;
let materialPath;
let letter;
test.before(async () => {
  root = await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl006-unit-'));
  pilot = path.join(root, 'pilot');
  materialPath = path.join(pilot, 'material.md');
  await fs.mkdir(pilot, { recursive: true });
  await fs.writeFile(materialPath, '# material\n', 'utf8');
  letter = {
    kind: 'work',
    taskId: PILOT_TASK_ID,
    round: 1,
    letterId: 'RL-006-L001',
    material: 'material.md',
    recipient: PILOT_RECIPIENT,
  };
});
test.after(async () => {
  if (root) await fs.rm(root, { recursive: true, force: true });
});

test('初稿结构规则：四个小节齐全且有内容，缺节或空节不通过', () => {
  assert.equal(checkDraftCard(draftCard).valid, true);
  const missing = draftCard.replace('## 3. 已交付但断线', '## 3. 其他');
  assert.equal(checkDraftCard(missing).valid, false);
  const empty = draftCard.replace(/- [^\n]*\n/g, '');
  assert.equal(checkDraftCard(empty).valid, false);
});

test('修订规则：必须写上证据出处和 B 仍工作的引用', () => {
  assert.equal(checkRevisionCard(revisionCard).valid, true);
  for (const ref of REQUIRED_REFS) {
    assert.equal(revisionCard.includes(ref), true, `fixture has ${ref}`);
  }
  const noB = revisionCard.replace('evidence/refs/RL-005-B2-receipt.json', '');
  const check = checkRevisionCard(noB);
  assert.equal(check.valid, false);
  assert.equal(check.checks.bStillWorkingRefsPresent, false);
  const missingRef = revisionCard.replace('evidence/refs/RL-005-fault-a.json', '');
  assert.equal(checkRevisionCard(missingRef).checks.allRequiredRefsPresent, false);
});

test('回执与收工确认校验：字段或决定不匹配即失败', () => {
  const expectedReceipt = {
    taskId: PILOT_TASK_ID,
    round: 1,
    letterId: 'RL-006-L001',
    material: 'task.md',
    reportPath: 'report.md',
    sessionAlias: PILOT_RECIPIENT,
  };
  assert.equal(
    validateReceipt(
      {
        ...expectedReceipt,
      },
      expectedReceipt
    ).valid,
    true
  );
  assert.equal(
    validateReceipt({ ...expectedReceipt, reportPath: 'report-v2.md' }, expectedReceipt)
      .valid,
    false
  );
  const expectedAck = {
    taskId: PILOT_TASK_ID,
    round: 2,
    letterId: 'RL-006-L003',
    material: 'review.md',
    decision: '演练通过并收工',
    sessionAlias: PILOT_RECIPIENT,
  };
  assert.equal(validateCloseAck({ ...expectedAck }, expectedAck).valid, true);
  assert.equal(
    validateCloseAck({ ...expectedAck, decision: '通过并收工' }, expectedAck).valid,
    false
  );
});

test('信使：相同编号相同内容只创建一次，重复返回 duplicatePrevented', async () => {
  const first = await savePilotLetter({
    pilotDir: pilot,
    letter,
    sender: 'unit-test',
  });
  assert.equal(first.created, true);
  const second = await savePilotLetter({
    pilotDir: pilot,
    letter,
    sender: 'unit-test',
  });
  assert.equal(second.created, false);
  assert.equal(second.duplicatePrevented, true);
  const files = (await fs.readdir(path.join(pilot, 'inbox'))).filter((name) =>
    name.endsWith('.json')
  );
  assert.equal(files.length, 1);
  assert.equal(files.includes('.tmp'), false);
  assert.equal(
    (await fs.readdir(pilot)).some((name) => name.endsWith('.tmp')),
    false
  );
  const log = (await fs.readFile(path.join(pilot, 'messenger-log.jsonl'), 'utf8'))
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line));
  assert.equal(log.length, 2);
  assert.equal(log[0].event, 'letter_saved');
  assert.equal(log[1].event, 'duplicate_prevented');
});

test('信使：相同编号不同内容显式冲突，不覆盖原信，无临时文件残留', async () => {
  const original = await fs.readFile(
    path.join(pilot, 'inbox', 'letter-RL-006-L001.json'),
    'utf8'
  );
  await assert.rejects(
    savePilotLetter({
      pilotDir: pilot,
      letter: { ...letter, round: 2 },
      sender: 'unit-test',
    }),
    (error) => error?.code === 'LETTER_ID_CONFLICT'
  );
  assert.equal(
    await fs.readFile(path.join(pilot, 'inbox', 'letter-RL-006-L001.json'), 'utf8'),
    original
  );
  const leftovers = (await fs.readdir(pilot, { recursive: true }))
    .filter((name) => String(name).includes('pilot-letter-'));
  assert.deepEqual(leftovers, []);
});

test('只读重开：待取信由运行状态与信箱共同决定，读取不写回执', async () => {
  const runtime = path.join(root, 'runtime');
  await fs.mkdir(runtime, { recursive: true });
  await fs.writeFile(
    path.join(runtime, 'proxy-state.json'),
    `${JSON.stringify(
      {
        receiveCount: 0,
        consumedLetterIds: [],
        maxDeliveredWorkRound: 0,
        finished: false,
      },
      null,
      2
    )}\n`
  );
  const before = await fs.readdir(pilot, { recursive: true });
  const pending = await pilotPendingLetters(pilot, runtime, PILOT_RECIPIENT);
  assert.deepEqual(
    pending.map((item) => item.letterId),
    ['RL-006-L001']
  );
  const after = await fs.readdir(pilot, { recursive: true });
  assert.deepEqual(after.sort(), before.sort());
});
