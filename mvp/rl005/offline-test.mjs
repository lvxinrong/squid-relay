// RL-005 offline recovery tests. No DSH, no Proxy process, no credentials.
import assert from 'node:assert/strict';
import test from 'node:test';
import { promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { buildRecoveryFixtures } from './fixtures.mjs';

const root = await fs.mkdtemp(path.join(os.tmpdir(), 'squid-relay-rl005-unit-'));
await fs.rm(root, { recursive: true, force: true });
const result = await buildRecoveryFixtures(root);
const byKey = Object.fromEntries(result.cases.map((item) => [item.key, item]));
test.after(async () => {
  await fs.rm(root, { recursive: true, force: true });
});

test('四种恢复场景都只列出已知记录、未知事实与人工决定', () => {
  assert.deepEqual(
    result.cases.map((item) => item.key),
    [
      'submit_retry',
      'report_without_receipt',
      'consumed_not_confirmed',
      'never_waiting',
    ]
  );
  for (const item of result.cases) {
    assert.ok(item.diagnosis.known.length > 0, `${item.key}: known`);
    assert.ok(item.diagnosis.unknown.length > 0, `${item.key}: unknown`);
    assert.ok(
      item.diagnosis.needsHumanDecision.length > 0,
      `${item.key}: needsHumanDecision`
    );
    assert.deepEqual(item.diagnosis.automaticActions, []);
    assert.equal(item.diagnosis.sessionRecovery, 'unknown');
    assert.notEqual(item.diagnosis.workState, 'delivered_accepted');
  }
});

test('提交重试：同一 letterId 的两次模拟写入仍只有一份报告和一份回执', () => {
  const item = byKey.submit_retry;
  assert.equal(item.simulatedSubmissionAttempts, 2);
  assert.equal(item.diagnosis.caseId, 'delivered_once');
  assert.deepEqual(item.diagnosis.reportFiles, ['report-001.json']);
  assert.deepEqual(item.diagnosis.receiptFiles, ['receipt-001.json']);
  assert.equal(item.diagnosis.workState, 'delivered_pending_acceptance');
  assert.ok(item.diagnosis.known.some((line) => line.includes('2 次')));
  assert.equal(item.diagnosis.automaticActions.length, 0);
});

test('交付写入与通知保存之间中断：报告可查、回执缺失，不自动补回执或验收', () => {
  const item = byKey.report_without_receipt;
  assert.equal(item.diagnosis.caseId, 'report_saved_no_notification');
  assert.deepEqual(item.diagnosis.reportFiles, ['report-001.json']);
  assert.deepEqual(item.diagnosis.receiptFiles, []);
  assert.equal(item.diagnosis.closeAckPresent, false);
  assert.equal(item.diagnosis.workState, 'report_saved_no_receipt');
  assert.ok(
    item.diagnosis.needsHumanDecision.some((line) => line.includes('不得自动补写'))
  );
});

test('取信后未确认：只记录 Proxy 状态与未记录 tool_return，不伪造接单', () => {
  const item = byKey.consumed_not_confirmed;
  assert.equal(item.diagnosis.caseId, 'consumed_not_confirmed');
  assert.equal(item.diagnosis.proxy.consumed, true);
  assert.equal(item.diagnosis.proxy.toolReturnRecorded, false);
  assert.deepEqual(item.diagnosis.reportFiles, []);
  assert.deepEqual(item.diagnosis.receiptFiles, []);
  assert.equal(item.diagnosis.closeAckPresent, false);
  assert.ok(
    item.diagnosis.needsHumanDecision.some((line) => line.includes('不得自动重投'))
  );
});

test('员工从未进入等待：信件仍待取，未发现等待记录，不自动重投或伪造接单', () => {
  const item = byKey.never_waiting;
  assert.equal(item.diagnosis.caseId, 'pending_never_accepted');
  assert.equal(item.diagnosis.proxy.pending, true);
  assert.equal(item.diagnosis.proxy.consumed, false);
  assert.equal(item.diagnosis.proxy.waitingFileObserved, false);
  assert.equal(item.diagnosis.workState, 'pending_not_accepted');
  assert.ok(
    item.diagnosis.needsHumanDecision.some((line) => line.includes('不得自动重投'))
  );
});

test('重新打开记录不写入：每个场景的全部文件前后摘要一致', () => {
  assert.equal(result.cases.every((item) => item.reader.filesUnchanged), true);
  assert.equal(result.cases.every((item) => item.reader.writesPerformed === false), true);
  assert.equal(
    result.cases.every((item) => item.diagnosis.automaticActions.length === 0),
    true
  );
});
