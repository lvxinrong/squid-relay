// Offline-only tests. This file never starts DSH, never imports the trial
// launcher, never reads a credential store, and never spawns a client.

import assert from 'node:assert/strict';
import test from 'node:test';
import {
  computeSecondLetterReleaseEpoch,
  consumeLetter,
  envelopeHasOnlyAllowedFields,
  normalizeEnvelope,
  selectNextLetter,
  validateReceipt,
} from './relay-core.mjs';

const letter1 = {
  taskId: 'RL-002-R1',
  round: 1,
  letterId: 'RL-002-R1-L001',
  material: 'blackboard/task.v1.md',
};
const letter2 = {
  taskId: 'RL-002-R1',
  round: 2,
  letterId: 'RL-002-R1-L002',
  material: 'blackboard/task.v2.md',
};
const sessionAlias = 'employee-rl001';
const expected1 = {
  ...letter1,
  materialVersion: 1,
  marker: 'RL002-A-offline-marker-A',
  sessionAlias,
};
const expected2 = {
  ...letter2,
  materialVersion: 2,
  marker: 'RL002-B-offline-marker-B',
  sessionAlias,
};
const receipt1 = {
  letterId: expected1.letterId,
  taskId: expected1.taskId,
  round: expected1.round,
  material: expected1.material,
  materialVersion: expected1.materialVersion,
  marker: expected1.marker,
  sessionAlias,
};
const receipt2 = {
  letterId: expected2.letterId,
  taskId: expected2.taskId,
  round: expected2.round,
  material: expected2.material,
  materialVersion: expected2.materialVersion,
  marker: expected2.marker,
  sessionAlias,
};

test('信先到：已保存的未读第一封信在首次 receive 立即可取', () => {
  assert.deepEqual(selectNextLetter([letter1], []), letter1);
});

test('旧信不重复消费：第一封已消费后只选第二封，两封都消费后为空', () => {
  const afterFirst = consumeLetter({ consumedLetterIds: [] }, letter1);
  assert.deepEqual(afterFirst.consumedLetterIds, [letter1.letterId]);
  assert.equal(selectNextLetter([letter1], afterFirst.consumedLetterIds), null);
  assert.deepEqual(
    selectNextLetter([letter1, letter2], afterFirst.consumedLetterIds),
    letter2
  );
  const afterSecond = consumeLetter(afterFirst, letter2);
  assert.deepEqual(afterSecond.consumedLetterIds, [
    letter1.letterId,
    letter2.letterId,
  ]);
  assert.equal(
    selectNextLetter([letter1, letter2], afterSecond.consumedLetterIds),
    null
  );
});

test('用第一轮回执冒充第二轮回执时核验必然失败', () => {
  assert.equal(validateReceipt(receipt1, expected1).valid, true);
  const impostor = validateReceipt(receipt1, expected2);
  assert.equal(impostor.valid, false);
  assert.equal(impostor.checks.letterId, false);
  assert.equal(impostor.checks.round, false);
  assert.equal(impostor.checks.material, false);
  assert.equal(impostor.checks.materialVersion, false);
  assert.equal(impostor.checks.marker, false);
  assert.equal(impostor.checks.taskId, true);
  assert.equal(impostor.checks.sessionAlias, true);
  assert.equal(validateReceipt(receipt2, expected2).valid, true);
  assert.equal(validateReceipt(receipt2, expected1).valid, false);
});

test('第二封信计时起点取第一份回执核验与第二次等待两个条件中较晚者', () => {
  assert.equal(
    computeSecondLetterReleaseEpoch({
      receipt1VerifiedEpoch: 1_000,
      secondWaitStartEpoch: 2_000,
      minDelayMs: 30_000,
    }),
    32_000
  );
  assert.equal(
    computeSecondLetterReleaseEpoch({
      receipt1VerifiedEpoch: 3_000,
      secondWaitStartEpoch: 1_000,
      minDelayMs: 30_000,
    }),
    33_000
  );
});

test('等待返回值只保留四个信封字段，不透传额外字段（含误放的标记）', () => {
  const polluted = {
    ...letter1,
    marker: 'must-not-cross-the-mcp-boundary',
    extra: true,
  };
  assert.deepEqual(normalizeEnvelope(polluted), letter1);
  assert.equal(envelopeHasOnlyAllowedFields(polluted), false);
  assert.equal(envelopeHasOnlyAllowedFields(letter1), true);
});
