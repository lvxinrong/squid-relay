import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { FrameDecoder, FrameError, encodeFrame } from '../lib/framing.js';
import { StateStore } from '../lib/state-store.js';
import {
  MODE_DISPATCH,
  MODE_RESUME,
  buildModelMessage,
  buildSignalMessage,
  parseSignal,
  validateAcceptance,
} from '../lib/signal.js';
import { analyzeDelivery, findTraceFromEvents } from '../lib/evidence.js';
import { tempDir, canonicalProject } from './helpers.mjs';

const SESSION = {
  terminal_type: 'dsh',
  host_id: 'H1',
  project: '/fixture/worker',
  session_id: 'A',
};

function signalEvent(seq, message) {
  return {
    type: 'agent/inbox/spliced',
    seq,
    time: 1,
    data: { target: 'next-turn', start: 0, inserted: [message] },
  };
}

function claimEvent(seq) {
  return {
    type: 'agent/inbox/spliced',
    seq,
    time: 1,
    data: { target: 'next-turn', start: 0, removedCount: 1, inserted: [] },
  };
}

function assistantMessage(seq, text, extra = {}) {
  return {
    type: 'assistant/message',
    seq,
    time: 1,
    data: {
      turn: 1,
      step: 1,
      message: {
        id: 'm' + seq,
        role: 'assistant',
        content: [{ type: 'text', text }],
        source: { kind: 'model', provider: 'fake', model: 'fake' },
      },
      stream: [],
      ...extra,
    },
  };
}

function completedTurn({ answer = '  original\n', extraEvents = [], reason = { kind: 'completed' } } = {}) {
  const signal = buildSignalMessage(MODE_DISPATCH, 'D1', 'P1');
  const material = buildModelMessage(signal, MODE_DISPATCH, 'D1', 'task body');
  const events = [
    { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
    signalEvent(1, signal),
    claimEvent(2),
    { type: 'user/message', seq: 3, time: 1, data: material },
    { type: 'step/start', seq: 4, time: 1, data: { turn: 1, step: 1 } },
    assistantMessage(5, answer),
    { type: 'step/end', seq: 6, time: 1, data: { turn: 1, step: 1 } },
    ...extraEvents,
    { type: 'turn/end', seq: 7 + extraEvents.length, time: 1, data: { turn: 1, reason } },
  ];
  return { events, signal, material };
}

const RECORD = {
  binding_id: 'B1',
  dispatch_id: 'D1',
  session_id: 'A',
  mode: MODE_DISPATCH,
  prompt_id: 'P1',
  status: 'injected',
};

test('framing rejects zero, oversized, truncated, and non-object frames', () => {
  const encoded = encodeFrame({ a: 1 }, 1024);
  const decoder = new FrameDecoder(1024);
  assert.deepEqual(decoder.push(encoded.subarray(0, 2)), []);
  assert.deepEqual(decoder.push(encoded.subarray(2, 5)), []);
  assert.deepEqual(decoder.push(encoded.subarray(5)), [{ a: 1 }]);
  assert.equal(decoder.remaining(), 0);
  assert.throws(() => new FrameDecoder(1024).push(Buffer.from([0, 0, 0, 0])), FrameError);
  const tooLarge = Buffer.alloc(4);
  tooLarge.writeUInt32BE(2048, 0);
  assert.throws(() => new FrameDecoder(1024).push(tooLarge), FrameError);
  assert.throws(() => new FrameDecoder(1024).push(Buffer.from([0, 0, 0, 5, 123, 125, 0, 0, 0])), FrameError);
  assert.throws(() => encodeFrame({ text: 'x'.repeat(2000) }, 1024), FrameError);
  const two = Buffer.concat([encodeFrame({ a: 1 }, 1024), encodeFrame({ b: 2 }, 1024)]);
  assert.deepEqual(new FrameDecoder(1024).push(two), [{ a: 1 }, { b: 2 }]);
});

test('signal validation requires canonical mode+dispatch_id-only source and content', () => {
  const message = buildSignalMessage(MODE_DISPATCH, 'D1', 'P1');
  assert.deepEqual(parseSignal(message), { id: 'P1', mode: 'dispatch', dispatchId: 'D1' });
  assert.equal(parseSignal({ ...message, content: [{ type: 'text', text: 'anything' }] }), undefined);
  assert.equal(parseSignal({ ...message, source: { ...message.source, binding_id: 'B1' } }), undefined);
  assert.equal(parseSignal({ ...message, source: { kind: 'squid-relay', mode: 'dispatch' } }), undefined);
  assert.equal(parseSignal({ ...message, role: 'assistant' }), undefined);
  const resume = buildSignalMessage(MODE_RESUME, 'D2', 'P2');
  assert.equal(parseSignal(resume).mode, 'resume');
  assert.throws(() => buildModelMessage(message, MODE_DISPATCH, 'D1', ''), Error);
});

test('acceptance validates mode, delivery, revision, body, and attachments', () => {
  const delivery = { binding_id: 'B1', dispatch_id: 'D1' };
  const material = {
    task_id: 'T1', round_id: 'R1', version: 'V1', body: '  body\n',
  };
  assert.equal(validateAcceptance(MODE_DISPATCH, delivery, {
    binding_id: 'B1', dispatch_id: 'D1', resume: false, material,
  }).ok, true);
  for (const bad of [
    { binding_id: 'B1', dispatch_id: 'D1', resume: false },
    { binding_id: 'B1', dispatch_id: 'D1', resume: false, material: { ...material, body: '' } },
    { binding_id: 'B1', dispatch_id: 'D1', resume: false, material: { ...material, body: '   \n' } },
    { binding_id: 'B1', dispatch_id: 'D1', resume: false, material: { ...material, attachment_refs: ['r1'] } },
    { binding_id: 'B1', dispatch_id: 'D1', resume: false, material: { ...material, task_id: '' } },
    { binding_id: 'B2', dispatch_id: 'D1', resume: false, material },
    { binding_id: 'B1', dispatch_id: 'D1', resume: true, material },
    { binding_id: 'B1', dispatch_id: 'D1', resume: false, material, extra: 1 },
  ]) {
    assert.equal(validateAcceptance(MODE_DISPATCH, delivery, bad).ok, false);
  }
  assert.equal(validateAcceptance(MODE_RESUME, delivery, {
    binding_id: 'B1', dispatch_id: 'D1', resume: true,
  }).ok, true);
  assert.equal(validateAcceptance(MODE_RESUME, delivery, {
    binding_id: 'B1', dispatch_id: 'D1', resume: true, material,
  }).ok, false);
  assert.equal(validateAcceptance(MODE_RESUME, delivery, {
    binding_id: 'B1', dispatch_id: 'D1', resume: false, material,
  }).ok, false);
});

test('state store is durable, fail-closed, and persists occupancy + reports', () => {
  const dir = tempDir();
  const stateDir = path.join(dir, 'state');
  const stateFile = path.join(stateDir, 'state.json');
  try {
    const store = new StateStore(stateDir, stateFile);
    const hostId = store.hostId();
    assert.match(hostId, /^dsh-[0-9a-f]{32}$/);
    assert.equal(fs.statSync(stateFile).mode & 0o777, 0o600);
    const binding = store.putBinding(SESSION, 'B1', 100);
    assert.equal(binding.created, true);
    assert.throws(() => store.putBinding(SESSION, 'B2'), /different binding/);
    assert.equal(store.putBinding(SESSION, 'B1').created, false);
    const record = {
      binding_id: 'B1', dispatch_id: 'D1', session_id: 'A', mode: MODE_DISPATCH,
      prompt_id: 'P1', status: 'offered', created_at: 100, updated_at: 100,
    };
    store.createDispatch(record);
    assert.throws(() => store.createDispatch(record), /already recorded/);
    const claimed = store.claimDispatch('B1', 'D1', 'QACC', 101);
    assert.equal(claimed.status, 'claimed');
    assert.throws(() => store.claimDispatch('B1', 'D1', 'QACC2'), /already claimed/);
    store.addReport('B1', 'D1', 'accept_blocked', 'R1', 102);
    store.addReport('B1', 'D1', 'accept_blocked', 'R1', 103);
    assert.throws(() => store.addReport('B1', 'D1', 'accept_blocked', 'R2'), /conflict/);
    assert.equal(store.pendingReports().length, 1);
    store.markReport('B1', 'D1', 'accept_blocked', 'sent');
    assert.equal(store.pendingReports().length, 0);
    const reloaded = new StateStore(stateDir, stateFile);
    assert.equal(reloaded.hostId(), hostId);
    assert.equal(reloaded.getDispatch('B1', 'D1').status, 'claimed');
    fs.writeFileSync(stateFile, '{broken');
    assert.throws(() => new StateStore(stateDir, stateFile), /refusing to reset/);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('evidence extracts only the matched native turn final answer verbatim', () => {
  const { events } = completedTurn();
  const analysis = analyzeDelivery({
    record: RECORD,
    events,
    live: true,
    inheritedEventCount: 0,
  });
  assert.equal(analysis.observation, 'completed');
  assert.equal(analysis.mode, 'dispatch');
  assert.deepEqual(analysis.terminal, {
    turn_id: '1',
    prompt_id: 'P1',
    mode: 'dispatch',
    outcome: 'REPLIED',
    answer: '  original\n',
  });
});

test('evidence ignores streaming, unrelated turns, and tool-loop intermediate text', () => {
  const signal = buildSignalMessage(MODE_DISPATCH, 'D1', 'P1');
  const material = buildModelMessage(signal, MODE_DISPATCH, 'D1', 'task body');
  const events = [
    { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
    signalEvent(1, signal),
    claimEvent(2),
    { type: 'user/message', seq: 3, time: 1, data: material },
    { type: 'step/start', seq: 4, time: 1, data: { turn: 1, step: 1 } },
    assistantMessage(5, 'intermediate tool text'),
    { type: 'tool/call', seq: 6, time: 1, data: { turn: 1, step: 1, callId: 'c1', name: 'fake', arguments: '{}' } },
    { type: 'tool/result', seq: 7, time: 1, data: { turn: 1, step: 1, message: { id: 't1', role: 'tool', content: [], source: { kind: 'tool', callId: 'c1' }, toolCallId: 'c1' } } },
    { type: 'step/end', seq: 8, time: 1, data: { turn: 1, step: 1 } },
    { type: 'step/start', seq: 9, time: 1, data: { turn: 1, step: 2 } },
    assistantMessage(10, ' final\nanswer '),
    { type: 'step/end', seq: 11, time: 1, data: { turn: 1, step: 2 } },
    { type: 'turn/end', seq: 12, time: 1, data: { turn: 1, reason: { kind: 'completed' } } },
    { type: 'turn/start', seq: 13, time: 1, data: { turn: 2 } },
    { type: 'user/message', seq: 14, time: 1, data: { id: 'u2', role: 'user', content: [{ type: 'text', text: 'later' }], source: { kind: 'user' } } },
    { type: 'step/start', seq: 15, time: 1, data: { turn: 2, step: 1 } },
    assistantMessage(16, ' final\nanswer '),
    { type: 'step/end', seq: 17, time: 1, data: { turn: 2, step: 1 } },
    { type: 'turn/end', seq: 18, time: 1, data: { turn: 2, reason: { kind: 'completed' } } },
  ];
  const analysis = analyzeDelivery({ record: RECORD, events, live: true });
  assert.equal(analysis.terminal.turn_id, '1');
  assert.equal(analysis.terminal.answer, ' final\nanswer ');
});

test('evidence refuses mixed human input and missing final answer', () => {
  const signal = buildSignalMessage(MODE_DISPATCH, 'D1', 'P1');
  const material = buildModelMessage(signal, MODE_DISPATCH, 'D1', 'task body');
  const mixed = [
    { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
    signalEvent(1, signal),
    claimEvent(2),
    { type: 'user/message', seq: 3, time: 1, data: material },
    { type: 'user/message', seq: 4, time: 1, data: { id: 'h1', role: 'user', content: [{ type: 'text', text: 'chat' }], source: { kind: 'user' } } },
    assistantMessage(5, 'answer'),
    { type: 'turn/end', seq: 6, time: 1, data: { turn: 1, reason: { kind: 'completed' } } },
  ];
  const mixedResult = analyzeDelivery({ record: RECORD, events: mixed, live: true });
  assert.equal(mixedResult.terminal, undefined);
  assert.equal(mixedResult.collection_blocked, true);
  assert.equal(mixedResult.reason, 'mixed_input');
  const { events } = completedTurn({ answer: '' });
  const missing = analyzeDelivery({ record: RECORD, events, live: true });
  assert.equal(missing.terminal, undefined);
  assert.equal(missing.reason, 'missing_answer');
});

test('evidence maps explicit error, interrupted, blocked, pending, canceled, and history loss', () => {
  const errorEvents = completedTurn({
    reason: { kind: 'error', error: { code: 'RATE_LIMIT', message: 'SENSITIVE_PROVIDER_MESSAGE' } },
  }).events;
  const errorResult = analyzeDelivery({ record: RECORD, events: errorEvents, live: true });
  assert.equal(errorResult.terminal.outcome, 'ERROR');
  assert.equal(errorResult.terminal.evidence, 'turn_end:error:RATE_LIMIT');
  assert.equal(JSON.stringify(errorResult).includes('SENSITIVE_PROVIDER_MESSAGE'), false);
  assert.equal(JSON.stringify(errorResult).includes('original'), false);

  const abortedEvents = completedTurn({
    reason: { kind: 'aborted', reason: { kind: 'hook', reason: 'SENSITIVE_HOOK_REASON' } },
  }).events;
  const aborted = analyzeDelivery({ record: RECORD, events: abortedEvents, live: true });
  assert.equal(aborted.observation, 'stopped');
  assert.equal(aborted.terminal.outcome, 'INTERRUPTED');
  assert.equal(aborted.terminal.evidence, 'turn_end:aborted:hook');
  assert.equal(JSON.stringify(aborted).includes('SENSITIVE_HOOK_REASON'), false);

  const interruptedEvents = completedTurn({ reason: { kind: 'interrupted' } }).events;
  const interrupted = analyzeDelivery({ record: RECORD, events: interruptedEvents, live: true });
  assert.equal(interrupted.terminal.outcome, 'INTERRUPTED');
  assert.equal(interrupted.terminal.evidence, 'turn_end:interrupted');

  const signal = buildSignalMessage(MODE_DISPATCH, 'D1', 'P1');
  const blockedEvents = [
    { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
    signalEvent(1, signal),
    claimEvent(2),
    { type: 'turn/end', seq: 3, time: 1, data: { turn: 1, reason: { kind: 'blocked' } } },
  ];
  const blocked = analyzeDelivery({
    record: { ...RECORD, status: 'blocked' }, events: blockedEvents, live: true,
  });
  assert.equal(blocked.observation, 'stopped');
  assert.equal(blocked.terminal, undefined);
  assert.equal(blocked.collection_blocked, false);

  const pending = analyzeDelivery({
    record: RECORD,
    events: [
      { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
      signalEvent(1, signal),
      claimEvent(2),
    ],
    inbox: { nextTurn: [], nextStep: [] },
    live: true,
  });
  assert.equal(pending.observation, 'running');

  const received = analyzeDelivery({
    record: RECORD,
    events: [signalEvent(0, signal)],
    inbox: { nextTurn: [signal], nextStep: [] },
    live: true,
  });
  assert.equal(received.observation, 'received');

  const canceledEvents = [
    { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
    signalEvent(1, signal),
    { type: 'agent/inbox/spliced', seq: 2, time: 1, data: { target: 'next-turn', start: 0, removedCount: 1, inserted: [], outcome: 'canceled' } },
    { type: 'turn/end', seq: 3, time: 1, data: { turn: 1, reason: { kind: 'completed' } } },
  ];
  const canceled = analyzeDelivery({ record: RECORD, events: canceledEvents, live: true });
  assert.equal(canceled.observation, 'stopped');

  const notSent = analyzeDelivery({ record: { ...RECORD, status: 'not_sent' }, events: [], live: true });
  assert.equal(notSent.observation, 'not_sent');
  const historyMissing = analyzeDelivery({ record: RECORD, events: [], live: true });
  assert.equal(historyMissing.observation, 'unknown');
  assert.equal(historyMissing.collection_blocked, true);
  assert.equal(findTraceFromEvents(eventsOfSignal(), { dispatch_id: 'D1' }).promptId, 'P1');
});

function eventsOfSignal() {
  return [signalEvent(1, buildSignalMessage(MODE_DISPATCH, 'D1', 'P1'))];
}
