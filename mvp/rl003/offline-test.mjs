// RL-003 offline unit tests. Pure logic plus local temporary files only.
// No DSH, no real model client, no credential store reads.

import assert from 'node:assert/strict';
import test from 'node:test';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {
  applyDelivery,
  computeTaskAnswer,
  envelopeHasOnlyAllowedFields,
  normalizeEnvelope,
  pendingLetters,
  selectNextDeliverable,
  validateCloseAck,
  validateFinishLetter,
  validateWorkReceipt,
  validateWorkReport,
} from './relay-core.mjs';
import { saveLetterUnique, snapshotMailbox } from './mailbox-io.mjs';

const recipient = 'employee-rl003';
const taskId = 'RL-003-R1';
const work1 = {
  kind: 'work',
  taskId,
  round: 1,
  letterId: 'RL-003-R1-L001',
  material: 'blackboard/task.v1.md',
  recipient,
};
const work2 = {
  ...work1,
  round: 2,
  letterId: 'RL-003-R1-L002',
  material: 'blackboard/task.v2.md',
};
const work3 = {
  ...work1,
  round: 3,
  letterId: 'RL-003-R1-L003',
  material: 'blackboard/task.v3.md',
};
const finish = {
  kind: 'finish',
  taskId,
  round: 3,
  letterId: 'RL-003-R1-L004',
  material: 'blackboard/decision-finish.md',
  recipient,
  decision: '通过并收工',
};
const initial = {
  receiveCount: 0,
  consumedLetterIds: [],
  maxDeliveredWorkRound: 0,
  finished: false,
};

test('未读信先到：已保存的第一封 work 信可立即取出', () => {
  assert.deepEqual(selectNextDeliverable([work1], initial, recipient), work1);
});

test('旧信不重复消费：消费后同编号不再返回，下一轮才可取', () => {
  const after1 = applyDelivery(initial, work1);
  assert.equal(selectNextDeliverable([work1], after1, recipient), null);
  assert.deepEqual(
    selectNextDeliverable([work1, work2], after1, recipient),
    work2
  );
});

test('重复信：相同 letterId 的多份信只选一次，且每轮必须前进', () => {
  const duplicate = { ...work1 };
  const selected = selectNextDeliverable([work1, duplicate, work2], initial, recipient);
  assert.equal(selected.letterId, work1.letterId);
  const after1 = applyDelivery(initial, work1);
  assert.equal(
    selectNextDeliverable([work1, duplicate, work2], after1, recipient).letterId,
    work2.letterId
  );
});

test('过期轮次：旧轮次的新信件不触发额外工作', () => {
  const after2 = applyDelivery(applyDelivery(initial, work1), work2);
  const stale = { ...work1, letterId: 'RL-003-R1-STALE-R1' };
  assert.equal(selectNextDeliverable([stale], after2, recipient), null);
  assert.equal(
    selectNextDeliverable([stale, work3], after2, recipient).letterId,
    work3.letterId
  );
});

test('错收件人：其他员工/别名的信不被本通道选中', () => {
  const wrong = { ...work1, recipient: 'someone-else' };
  assert.equal(selectNextDeliverable([wrong], initial, recipient), null);
  assert.equal(
    selectNextDeliverable([wrong, work1], initial, recipient).letterId,
    work1.letterId
  );
});

test('收工后残留信：收工后不再有可投信件，但未决信仍能列出', () => {
  let state = applyDelivery(applyDelivery(applyDelivery(initial, work1), work2), work3);
  const finishCheck = validateFinishLetter(finish, {
    kind: 'finish',
    taskId,
    round: 3,
    letterId: finish.letterId,
    material: finish.material,
    recipient,
    decision: '通过并收工',
  });
  assert.equal(finishCheck.valid, true);
  state = applyDelivery(state, finish);
  const leftover = {
    ...work1,
    round: 4,
    letterId: 'RL-003-R1-L005',
    material: 'blackboard/task.v4.md',
  };
  assert.equal(selectNextDeliverable([leftover], state, recipient), null);
  assert.deepEqual(
    pendingLetters([leftover], state, recipient).map((letter) => letter.letterId),
    ['RL-003-R1-L005']
  );
});

test('旧回执冒充新交付：第一轮回执不能通过第二轮校验', () => {
  const expected1 = {
    taskId,
    round: 1,
    letterId: work1.letterId,
    material: work1.material,
    materialVersion: 1,
    marker: 'marker-1',
    reportPath: 'reports/report-001.json',
    answer: 'answer-1',
    sessionAlias: recipient,
  };
  const receipt1 = {
    taskId,
    round: 1,
    letterId: work1.letterId,
    material: work1.material,
    materialVersion: 1,
    marker: 'marker-1',
    reportPath: 'reports/report-001.json',
    answer: 'answer-1',
    sessionAlias: recipient,
  };
  const expected2 = {
    ...expected1,
    round: 2,
    letterId: work2.letterId,
    material: work2.material,
    materialVersion: 2,
    marker: 'marker-2',
    reportPath: 'reports/report-002.json',
    answer: 'answer-2',
  };
  assert.equal(validateWorkReceipt(receipt1, expected1).valid, true);
  const impostor = validateWorkReceipt(receipt1, expected2);
  assert.equal(impostor.valid, false);
  assert.equal(impostor.checks.round, false);
  assert.equal(impostor.checks.letterId, false);
  assert.equal(impostor.checks.marker, false);
});

test('修订验算：必须引用上一轮报告且照抄上一轮答案会失败', () => {
  const answer1 = computeTaskAnswer({
    mode: 'concat',
    segments: ['听雨轩', '石板路', '檐角灯'],
  });
  assert.equal(answer1, '听雨轩石板路檐角灯');
  const answer2 = computeTaskAnswer(
    { mode: 'wrap_previous', prefix: '〔', suffix: '〕' },
    answer1
  );
  assert.notEqual(answer2, answer1);
  const correctReport = {
    taskId,
    round: 2,
    letterId: work2.letterId,
    material: work2.material,
    materialVersion: 2,
    marker: 'marker-2',
    answer: answer2,
    basedOnReport: 'reports/report-001.json',
  };
  const expected2 = {
    taskId,
    round: 2,
    letterId: work2.letterId,
    material: work2.material,
    materialVersion: 2,
    marker: 'marker-2',
    answer: answer2,
    basedOnReport: 'reports/report-001.json',
    previousAnswer: answer1,
  };
  assert.equal(validateWorkReport(correctReport, expected2).valid, true);
  const copied = { ...correctReport, answer: answer1 };
  const copiedCheck = validateWorkReport(copied, expected2);
  assert.equal(copiedCheck.valid, false);
  assert.equal(copiedCheck.checks.answer, false);
  assert.equal(copiedCheck.checks.answerDiffersFromPrevious, false);
  const wrongBase = { ...correctReport, basedOnReport: null };
  assert.equal(validateWorkReport(wrongBase, expected2).checks.basedOnReport, false);
});

test('收工确认与收工决定匹配', () => {
  const expectedFinish = {
    taskId,
    round: 3,
    letterId: finish.letterId,
    material: finish.material,
    decision: '通过并收工',
    sessionAlias: recipient,
  };
  assert.equal(
    validateCloseAck(
      {
        taskId,
        round: 3,
        letterId: finish.letterId,
        material: finish.material,
        decision: '通过并收工',
        sessionAlias: recipient,
      },
      expectedFinish
    ).valid,
    true
  );
  assert.equal(
    validateCloseAck(
      {
        taskId,
        round: 3,
        letterId: finish.letterId,
        material: finish.material,
        decision: '退稿',
        sessionAlias: recipient,
      },
      expectedFinish
    ).valid,
    false
  );
});

test('等待返回字段最小化：额外标记和其他字段不会透传', () => {
  const polluted = { ...work1, marker: 'must-not-cross', extra: true };
  assert.deepEqual(normalizeEnvelope(polluted), work1);
  assert.equal(envelopeHasOnlyAllowedFields(polluted), false);
  assert.equal(envelopeHasOnlyAllowedFields(work1), true);
  assert.equal(envelopeHasOnlyAllowedFields(finish), true);
});

test('重新读盘：两次打开信箱得到相同未决信，且读取端不写回执', async () => {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl003-reader-'));
  try {
    await fs.mkdir(path.join(dir, 'mailbox', 'inbox'), { recursive: true });
    await fs.mkdir(path.join(dir, 'mailbox', 'outbox'), { recursive: true });
    await fs.mkdir(path.join(dir, 'reports'), { recursive: true });
    await fs.mkdir(path.join(dir, 'runtime'), { recursive: true });
    await fs.writeFile(
      path.join(dir, 'runtime', 'proxy-state.json'),
      JSON.stringify(initial),
      'utf8'
    );
    await saveLetterUnique(dir, work1);
    const before = await fs.readdir(path.join(dir, 'mailbox', 'outbox'));
    const first = await snapshotMailbox(dir, recipient);
    const second = await snapshotMailbox(dir, recipient);
    assert.deepEqual(first, second);
    assert.deepEqual(
      first.pendingLetters.map((letter) => letter.letterId),
      [work1.letterId]
    );
    assert.deepEqual(
      await fs.readdir(path.join(dir, 'mailbox', 'outbox')),
      before
    );
  } finally {
    await fs.rm(dir, { recursive: true, force: true });
  }
});
