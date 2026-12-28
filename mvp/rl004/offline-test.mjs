// RL-004 offline deterministic tests: two employees with the same task number
// and round, plus routing/material/receipt negatives. No DSH, no model, no
// credentials.

import assert from 'node:assert/strict';
import test from 'node:test';
import {
  applyDelivery,
  registerTaskBindings,
  selectNextDeliverable,
  validateCandidate,
  validateWorkReceipt,
  validateWorkReport,
} from '../rl003/relay-core.mjs';

const recipientA = 'employee-rl004-a';
const recipientB = 'employee-rl004-b';
const taskId = 'RL-004-R1';
const material1 = 'blackboard/task.v1.md';
const material2 = 'blackboard/task.v2.md';
const finishMaterial = 'blackboard/decision-finish.md';

function binding(recipient, tasks) {
  return { version: 1, recipient, tasks };
}
function taskBinding(taskIdValue, materials, finishRound = materials.length) {
  return {
    taskId: taskIdValue,
    workRounds: materials.map((material, index) => ({
      round: index + 1,
      material,
    })),
    finish: {
      round: finishRound,
      material: finishMaterial,
      decision: '通过并收工',
    },
  };
}
function work(recipient, round, letterId, material, taskIdValue = taskId) {
  return {
    kind: 'work',
    taskId: taskIdValue,
    round,
    letterId,
    material,
    recipient,
  };
}
function finish(recipient, letterId, overrides = {}) {
  return {
    kind: 'finish',
    taskId,
    round: 2,
    letterId,
    material: finishMaterial,
    recipient,
    decision: '通过并收工',
    ...overrides,
  };
}

const tasksA = [taskBinding(taskId, [material1, material2])];
const tasksB = [taskBinding(taskId, [material1, material2])];
const stateA0 = registerTaskBindings(
  { consumedLetterIds: [], tasks: {} },
  binding(recipientA, tasksA),
  recipientA
);
const stateB0 = registerTaskBindings(
  { consumedLetterIds: [], tasks: {} },
  binding(recipientB, tasksB),
  recipientB
);
const letterA1 = work(recipientA, 1, 'RL-004-A-L001', material1);
const letterB1 = work(recipientB, 1, 'RL-004-B-L001', material1);

test('错收件人：相同任务号和轮次、不同信件编号的信只被指定员工选中', () => {
  const fromA = selectNextDeliverable([letterB1], stateA0, recipientA);
  assert.equal(fromA, null);
  const fromB = selectNextDeliverable([letterB1], stateB0, recipientB);
  assert.equal(fromB.letterId, letterB1.letterId);
  assert.equal(
    validateCandidate(letterB1, stateA0, recipientA).reason,
    'wrong_recipient'
  );
  assert.equal(
    selectNextDeliverable([letterB1, letterA1], stateA0, recipientA).letterId,
    letterA1.letterId
  );
});

test('重复编号与旧轮次：同编号不重复返回，旧轮次新信件不触发工作', () => {
  const after1 = applyDelivery(stateA0, letterA1);
  const duplicate = { ...letterA1 };
  const stale = work(recipientA, 1, 'RL-004-A-OLD-R1', material1);
  const round2 = work(recipientA, 2, 'RL-004-A-L002', material2);
  assert.equal(selectNextDeliverable([duplicate], after1, recipientA), null);
  assert.equal(
    selectNextDeliverable([stale], after1, recipientA),
    null
  );
  assert.equal(
    selectNextDeliverable([duplicate, stale, round2], after1, recipientA)
      .letterId,
    round2.letterId
  );
  assert.equal(
    validateCandidate(stale, after1, recipientA).reason,
    'round_not_next'
  );
});

test('错误材料版本：轮次正确但材料引用不是绑定版本时不投递', () => {
  const wrongMaterial = work(
    recipientA,
    1,
    'RL-004-A-BAD-MATERIAL',
    material2
  );
  assert.equal(
    selectNextDeliverable([wrongMaterial], stateA0, recipientA),
    null
  );
  assert.equal(
    validateCandidate(wrongMaterial, stateA0, recipientA).reason,
    'material_version_mismatch'
  );
  assert.equal(
    selectNextDeliverable([wrongMaterial, letterA1], stateA0, recipientA)
      .letterId,
    letterA1.letterId
  );
});

test('串用另一员工回执：任务号与轮次相同也不能通过本人校验', () => {
  const expectedA = {
    taskId,
    round: 1,
    letterId: letterA1.letterId,
    material: material1,
    materialVersion: 1,
    marker: 'marker-A1',
    reportPath: 'reports/report-001.json',
    answer: 'answer-A1',
    basedOnReport: null,
    previousAnswer: null,
  };
  const reportB = {
    taskId,
    round: 1,
    letterId: letterB1.letterId,
    material: material1,
    materialVersion: 1,
    marker: 'marker-B1',
    answer: 'answer-B1',
    basedOnReport: null,
  };
  const receiptB = {
    taskId,
    round: 1,
    letterId: letterB1.letterId,
    material: material1,
    materialVersion: 1,
    marker: 'marker-B1',
    reportPath: 'reports/report-001.json',
    answer: 'answer-B1',
    sessionAlias: recipientB,
  };
  const receiptCheck = validateWorkReceipt(receiptB, expectedA);
  assert.equal(receiptCheck.valid, false);
  assert.equal(receiptCheck.checks.taskId, true);
  assert.equal(receiptCheck.checks.round, true);
  assert.equal(receiptCheck.checks.letterId, false);
  assert.equal(receiptCheck.checks.marker, false);
  assert.equal(receiptCheck.checks.answer, false);
  assert.equal(receiptCheck.checks.sessionAlias, false);
  const reportCheck = validateWorkReport(reportB, expectedA);
  assert.equal(reportCheck.valid, false);
  assert.equal(reportCheck.checks.marker, false);
  assert.equal(reportCheck.checks.answer, false);
});

test('收工绑定：错任务/错轮次/错材料/错决定均拒绝，合法收工只接受一次', () => {
  let state = applyDelivery(
    applyDelivery(stateA0, letterA1),
    work(recipientA, 2, 'RL-004-A-L002', material2)
  );
  const invalid = [
    finish(recipientA, 'RL-004-A-FIN-OTHER', { taskId: 'OTHER' }),
    finish(recipientA, 'RL-004-A-FIN-ROUND', { round: 1 }),
    finish(recipientA, 'RL-004-A-FIN-MATERIAL', {
      material: 'blackboard/other.md',
    }),
    finish(recipientA, 'RL-004-A-FIN-DECISION', { decision: '退稿' }),
  ];
  for (const letter of invalid) {
    assert.equal(validateCandidate(letter, state, recipientA).deliverable, false);
    assert.equal(selectNextDeliverable([letter], state, recipientA), null);
  }
  const valid = finish(recipientA, 'RL-004-A-FIN-VALID');
  assert.equal(validateCandidate(valid, state, recipientA).deliverable, true);
  assert.equal(
    selectNextDeliverable([valid], state, recipientA).letterId,
    valid.letterId
  );
  state = applyDelivery(state, valid);
  assert.equal(state.tasks[taskId].finished, true);
  const duplicate = finish(recipientA, 'RL-004-A-FIN-DUP');
  assert.equal(selectNextDeliverable([duplicate], state, recipientA), null);
  assert.equal(
    validateCandidate(duplicate, state, recipientA).reason,
    'finish_task_finished'
  );
});

test('已有任务收工后，新任务按任务区分轮次并从第 1 轮开始', () => {
  let state = applyDelivery(stateA0, letterA1);
  state = applyDelivery(state, work(recipientA, 2, 'RL-004-A-L002', material2));
  state = applyDelivery(state, finish(recipientA, 'RL-004-A-FIN-VALID'));
  const newTaskId = 'RL-004-A2';
  const newMaterial = 'blackboard/task-a2.v1.md';
  const withNewBinding = registerTaskBindings(
    state,
    binding(recipientA, [
      taskBinding(taskId, [material1, material2]),
      taskBinding(newTaskId, [newMaterial]),
    ]),
    recipientA
  );
  const newLetter = work(
    recipientA,
    1,
    'RL-004-A2-L001',
    newMaterial,
    newTaskId
  );
  assert.equal(
    selectNextDeliverable([newLetter], withNewBinding, recipientA).letterId,
    newLetter.letterId
  );
  const oldTaskNewRound = work(
    recipientA,
    3,
    'RL-004-A-OLD-TASK-R3',
    material2
  );
  assert.equal(
    selectNextDeliverable([oldTaskNewRound], withNewBinding, recipientA),
    null
  );
});
