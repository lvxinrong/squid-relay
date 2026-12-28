// RL-007 offline unit checks. No DSH, no model, no credentials, no network.

import assert from 'node:assert/strict';
import test from 'node:test';
import {
  applyDelivery,
  normalizeTaskBindings,
  selectNextDeliverable,
  validateCandidate,
} from '../../rl003/relay-core.mjs';
import { initialPrompt, initialPromptMeta } from '../protocol.mjs';
import { PROMPT_VERSION } from '../config.mjs';

const RECIPIENT = 'employee-rl007';
const TASK = 'RL-007-OFFLINE-UNIT';

function binding(workRounds, finish = undefined) {
  const task = { taskId: TASK, workRounds };
  if (finish !== undefined) task.finish = finish;
  return { version: 2, recipient: RECIPIENT, tasks: [task] };
}
function withBinding(state, raw) {
  return {
    ...state,
    bindings: normalizeTaskBindings(raw, RECIPIENT),
    requireBindings: true,
  };
}
function work(round, material, letterId = `W-${round}`) {
  return {
    kind: 'work',
    taskId: TASK,
    round,
    letterId,
    material,
    recipient: RECIPIENT,
  };
}
function finish(round, material, decision, letterId = `F-${round}`) {
  return {
    kind: 'finish',
    taskId: TASK,
    round,
    letterId,
    material,
    recipient: RECIPIENT,
    decision,
  };
}

test('v2 允许初始空轮次且没有收工绑定；v1 旧约束不变', () => {
  const empty = binding([]);
  const tasks = normalizeTaskBindings(empty, RECIPIENT);
  assert.deepEqual(tasks[TASK].workRounds, {});
  assert.equal(tasks[TASK].finish, null);
  assert.throws(
    () =>
      normalizeTaskBindings(
        { version: 1, recipient: RECIPIENT, tasks: [{ taskId: TASK, workRounds: [] }] },
        RECIPIENT
      ),
    /no workRounds/
  );
  assert.throws(
    () =>
      normalizeTaskBindings(
        {
          version: 1,
          recipient: RECIPIENT,
          tasks: [{ taskId: TASK, workRounds: [{ round: 1, material: 'm1.md' }] }],
        },
        RECIPIENT
      ),
    /invalid finish binding/
  );
  // v2 仍然连续、仍然检查收工轮次与轮次数一致。
  assert.throws(
    () =>
      normalizeTaskBindings(
        binding([
          { round: 1, material: 'm1.md' },
          { round: 3, material: 'm3.md' },
        ]),
        RECIPIENT
      ),
    /contiguous/
  );
  assert.throws(
    () =>
      normalizeTaskBindings(
        binding([{ round: 1, material: 'm1.md' }], {
          round: 2,
          material: 'finish.md',
          decision: '收工',
        }),
        RECIPIENT
      ),
    /invalid finish binding/
  );
});

test('收件人、任务、轮次、材料、决定与收工绑定都不能靠放宽绑定绕过', () => {
  let state = {
    consumedLetterIds: [],
    tasks: {},
    bindings: normalizeTaskBindings(binding([]), RECIPIENT),
    requireBindings: true,
  };
  const first = work(1, 'm1.md', 'W-1');
  assert.equal(validateCandidate(first, state, RECIPIENT).reason, 'binding_round_missing');
  assert.equal(validateCandidate({ ...first, recipient: 'other' }, state, RECIPIENT).reason, 'wrong_recipient');
  assert.equal(
    selectNextDeliverable([first], state, RECIPIENT),
    null
  );
  state = withBinding(state, binding([{ round: 1, material: 'm1.md' }]));
  assert.equal(
    validateCandidate({ ...work(2, 'm1.md', 'W-OTHER'), taskId: 'OTHER' }, state, RECIPIENT).reason,
    'task_unknown'
  );
  // No delivery exists yet, so a letter that does not start at round 1 is an
  // unknown task; round_not_next is asserted below after round 1 is delivered.
  assert.equal(validateCandidate(work(2, 'm1.md', 'W-2'), state, RECIPIENT).reason, 'task_unknown');
  assert.equal(
    validateCandidate(work(1, 'm2.md', 'W-1-WRONG-MATERIAL'), state, RECIPIENT).reason,
    'material_version_mismatch'
  );
  assert.equal(selectNextDeliverable([first], state, RECIPIENT).letterId, 'W-1');
  state = applyDelivery(state, first);
  assert.equal(validateCandidate(work(1, 'm1.md', 'W-1-DUP'), state, RECIPIENT).reason, 'round_not_next');
  assert.equal(
    validateCandidate(finish(1, 'final.md', '收工'), state, RECIPIENT).reason,
    'finish_binding_missing'
  );
  state = withBinding(
    state,
    binding([{ round: 1, material: 'm1.md' }], {
      round: 1,
      material: 'final.md',
      decision: '收工',
    })
  );
  assert.equal(
    validateCandidate(finish(1, 'final.md', '别的决定', 'F-1-WRONG-DECISION'), state, RECIPIENT).reason,
    'finish_decision_mismatch'
  );
  assert.equal(
    validateCandidate(finish(1, 'other.md', '收工', 'F-1-WRONG-MATERIAL'), state, RECIPIENT).reason,
    'finish_material_mismatch'
  );
  const delivered = selectNextDeliverable(
    [finish(1, 'final.md', '收工', 'F-1')],
    state,
    RECIPIENT
  );
  assert.equal(delivered.letterId, 'F-1');
  state = applyDelivery(state, delivered);
  assert.equal(state.finished, true);
  assert.equal(validateCandidate(work(2, 'm2.md', 'W-2'), state, RECIPIENT).reason, 'task_finished');
  assert.equal(
    validateCandidate(finish(1, 'final.md', '收工', 'F-1-OLD'), state, RECIPIENT).reason,
    'finish_task_finished'
  );
  assert.equal(selectNextDeliverable([finish(1, 'final.md', '收工', 'F-1-OLD')], state, RECIPIENT), null);
});

test('修订只在显式追加下一轮后生效；旧收工不能作为当前轮验收', () => {
  let state = {
    consumedLetterIds: [],
    tasks: {},
    bindings: normalizeTaskBindings(binding([]), RECIPIENT),
    requireBindings: true,
  };
  state = withBinding(
    state,
    binding([{ round: 1, material: 'm1.md' }])
  );
  state = applyDelivery(state, work(1, 'm1.md', 'W-1'));
  // 模拟上级明确发修订：追加第 2 轮工作，不绑定旧轮收工。
  state = withBinding(
    state,
    binding([
      { round: 1, material: 'm1.md' },
      { round: 2, material: 'review-1.md' },
    ])
  );
  const staleFinish = finish(1, 'final-r1.md', '初稿收工', 'F-1');
  assert.equal(validateCandidate(staleFinish, state, RECIPIENT).reason, 'finish_binding_missing');
  assert.equal(validateCandidate(work(2, 'review-1.md', 'W-2'), state, RECIPIENT).deliverable, true);
  state = applyDelivery(state, work(2, 'review-1.md', 'W-2'));
  assert.equal(validateCandidate(staleFinish, state, RECIPIENT).reason, 'finish_round_mismatch');
  state = withBinding(
    state,
    binding(
      [
        { round: 1, material: 'm1.md' },
        { round: 2, material: 'review-1.md' },
      ],
      { round: 2, material: 'final-r2.md', decision: '修订后收工' }
    )
  );
  const currentFinish = finish(2, 'final-r2.md', '修订后收工', 'F-2');
  assert.equal(validateCandidate(currentFinish, state, RECIPIENT).deliverable, true);
  state = applyDelivery(state, currentFinish);
  assert.equal(state.finished, true);
  // 同一收工信重复编号、旧轮收工都不能再投递。
  assert.equal(validateCandidate(currentFinish, state, RECIPIENT).reason, 'already_consumed');
  assert.equal(validateCandidate(staleFinish, state, RECIPIENT).reason, 'finish_task_finished');
});

test('初始提示只含协议，不含具体题目、材料、固定轮数或决定内容', () => {
  const prompt = initialPrompt({ recipient: RECIPIENT });
  const meta = initialPromptMeta();
  assert.equal(meta.version, PROMPT_VERSION);
  assert.equal(meta.protocolOnly, true);
  assert.equal(meta.taskIncluded, false);
  assert.equal(meta.fixedRoundCountIncluded, false);
  assert.match(prompt, /mcp__relay__receive/);
  assert.match(prompt, /reports\/report-/);
  assert.match(prompt, /outbox\/close-ack\.json/);
  for (const forbidden of [
    'RL-007-TRIAL',
    'RL-007 · 老墨亲自带班',
    '研究院脱敏证据',
    '本张工程任务单',
    '三轮',
    '三次',
    '最多三轮',
    '决定通过',
    '直接通过',
  ]) {
    assert.equal(prompt.includes(forbidden), false, `prompt must not contain: ${forbidden}`);
  }
});
