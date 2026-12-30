import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import * as plugin from '../index.js';
import {
  bindSession,
  harness,
  hostDispatch,
  hostRpc,
  HostRpcError,
  identityFor,
  readState,
} from './helpers.mjs';
import { deferred, waitFor } from './fake-host.mjs';
import { RESUME_CONTINUATION_TEXT } from '../lib/signal.js';

function material(version, body) {
  return { task_id: 'T1', round_id: 'R1', version, body };
}

async function bindA(h, code = 'CODE-A') {
  h.host.createSession({ id: 'A', cwd: h.project });
  const bind = await bindSession(h, h.relay, 'A', code);
  assert.equal(bind.result.kind, 'success', bind.result.text);
  return readState(h).bindings.A.binding_id;
}

test('W05: only A target turn final answer is collected; streaming, B, and unrelated turns do not leak', async (t) => {
  const h = await harness(plugin);
  t.after(() => h.cleanup());
  const bindingId = await bindA(h);
  h.host.createSession({ id: 'B', cwd: h.project });
  const a = h.host.agents.get('A');
  const b = h.host.agents.get('B');

  let targetAnswer = '  原答\n第二行\n';
  const gate = deferred();
  let inTarget = false;
  let streamText = '';
  const seenByA = [];
  h.host.model = async ({ agent, messages, turn, step, host }) => {
    if (agent.id === 'B') {
      return { answer: 'same text from B' };
    }
    if (agent.id === 'A' && inTarget) {
      seenByA.push({ turn, step, messages: structuredClone(messages) });
      streamText = 'STREAM_INTERMEDIATE_SENTINEL';
      host.emit('agent/assistant-stream', {
        agent,
        frame: { type: 'chunk', attemptId: 'att', revision: 1, index: 0, time: 1, chunk: { type: 'text-delta', index: 0, text: streamText } },
      });
      await gate.promise;
      return { answer: targetAnswer };
    }
    return { answer: 'unrelated turn answer' };
  };

  // An earlier A turn with the same text must not be chosen.
  targetAnswer = 'same text from B';
  a.followup({ id: 'u0', role: 'user', content: [{ type: 'text', text: 'earlier' }], source: { kind: 'user' } });
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);

  targetAnswer = '  原答\n第二行\n';
  h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'task V1') });
  inTarget = true;
  const offered = await hostDispatch(h, bindingId, 'A', 'D1');
  await waitFor(() => seenByA.length === 1);

  // Unrelated turn in B with the same final text while A is still running.
  targetAnswer = 'same text from B';
  b.followup({ id: 'ub', role: 'user', content: [{ type: 'text', text: 'B question' }], source: { kind: 'user' } });
  await b.whenIdle();
  assert.equal(h.host.metrics.modelStarts, 3);

  targetAnswer = '  原答\n第二行\n';
  gate.resolve();
  await h.host.waitIdle();
  const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
    binding_id: bindingId,
    session: identityFor(h, 'A'),
    dispatch_id: 'D1',
  });
  assert.equal(evidence.observation, 'completed');
  assert.equal(evidence.terminal.answer, '  原答\n第二行\n');
  assert.equal(evidence.terminal.prompt_id, offered.prompt_id);
  assert.equal(evidence.terminal.turn_id, '2');
  assert.equal(JSON.stringify(evidence).includes(streamText), false);
  assert.equal(JSON.stringify(evidence).includes('B'), false);

  // A later unrelated A turn with the same text still does not replace the target evidence.
  targetAnswer = '  原答\n第二行\n';
  a.followup({ id: 'u2', role: 'user', content: [{ type: 'text', text: 'later' }], source: { kind: 'user' } });
  await h.host.waitIdle();
  const again = await hostRpc(h.config.hostSocket, 'evidence', {
    binding_id: bindingId,
    session: identityFor(h, 'A'),
    dispatch_id: 'D1',
  });
  assert.deepEqual(again.terminal, evidence.terminal);
});

test('W05: tool-loop intermediate text is ignored; mixed human steering blocks collection', async (t) => {
  await t.test('final assistant message after tool step', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'tool task') });
      h.host.model = ({ step }) => {
        if (step === 1) return { answer: 'INTERMEDIATE_TOOL_TEXT', toolCall: { id: 'c1', name: 'fake', arguments: '{}' } };
        return { answer: '  FINAL_AFTER_TOOL\n' };
      };
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
        binding_id: bindingId,
        session: identityFor(h, 'A'),
        dispatch_id: 'D1',
      });
      assert.equal(evidence.terminal.outcome, 'REPLIED');
      assert.equal(evidence.terminal.answer, '  FINAL_AFTER_TOOL\n');
      assert.equal(JSON.stringify(evidence).includes('INTERMEDIATE_TOOL_TEXT'), false);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('human steering in the same turn is mixed input', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'mixed task') });
      h.host.model = ({ step, agent }) => {
        if (step === 1) {
          agent.steer({
            id: 'human-steer',
            role: 'user',
            content: [{ type: 'text', text: 'human interruption' }],
            source: { kind: 'user' },
          });
          return { answer: 'step one answer' };
        }
        return { answer: 'step two answer' };
      };
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      assert.equal(h.host.metrics.modelStarts, 2);
      const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
        binding_id: bindingId,
        session: identityFor(h, 'A'),
        dispatch_id: 'D1',
      });
      assert.equal(evidence.observation, 'completed');
      assert.equal(evidence.terminal, undefined);
      assert.equal(evidence.collection_blocked, true);
      assert.equal(evidence.reason, 'mixed_input');
    } finally {
      await h.cleanup();
    }
  });
});

test('W06: busy, pending inbox, maintenance, and unloaded sessions reject without queueing or late send', async (t) => {
  await t.test('initial busy turn rejects inspect=busy and dispatch=WORKER_BUSY without late send', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      const gate = deferred();
      h.host.model = async ({ messages }) => {
        const text = messages[0]?.content?.[0]?.text;
        if (text === 'long running') await gate.promise;
        return { answer: 'busy done' };
      };
      const agent = h.host.agents.get('A');
      agent.followup({ id: 'busy', role: 'user', content: [{ type: 'text', text: 'long running' }], source: { kind: 'user' } });
      await waitFor(() => h.host.metrics.modelStarts === 1);
      const inspected = await hostRpc(h.config.hostSocket, 'inspect', {
        binding_id: bindingId, session: identityFor(h, 'A'),
      });
      assert.equal(inspected.state, 'busy');
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'must not queue') });
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D1'),
        error => error instanceof HostRpcError && error.code === 'WORKER_BUSY',
      );
      assert.equal(h.relay.counters.accept, 0);
      const gateRelease = gate;
      gateRelease.resolve();
      await h.host.waitIdle();
      assert.equal(h.host.metrics.modelStarts, 1);
      assert.equal(h.relay.counters.accept, 0);
      assert.equal(agent.inbox.nextTurn.length, 0);
      assert.equal(agent.inbox.nextStep.length, 0);
      const events = h.host.loadSessionRecord('A').events;
      assert.equal(events.some(e => e.type === 'agent/inbox/spliced' && (e.data.inserted ?? []).some(m => m.source?.kind === 'squid-relay')), false);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('pending inbox context or maintenance rejects WORKER_BUSY with no late execution', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      const agent = h.host.agents.get('A');
      agent.inject({
        id: 'ctx-pending',
        role: 'user',
        content: [{ type: 'text', text: 'pending context' }],
        source: { kind: 'runtime-context' },
      });
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'pending') });
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D1'),
        error => error instanceof HostRpcError && error.code === 'WORKER_BUSY',
      );
      assert.equal(h.host.metrics.modelStarts, 0);
      assert.equal(h.relay.counters.accept, 0);

      agent.inbox.clear();
      const maintGate = deferred();
      const maintenance = agent.runMaintenance(async () => { await maintGate.promise; });
      assert.equal(agent.status, 'idle');
      h.relay.addDispatch(bindingId, 'D2', { material: material('V1', 'maintenance') });
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D2'),
        error => error instanceof HostRpcError && error.code === 'WORKER_BUSY',
      );
      maintGate.resolve();
      await maintenance;
      await h.host.waitIdle();
      assert.equal(h.host.metrics.modelStarts, 0);
      assert.equal(h.relay.counters.accept, 0);
      assert.equal(agent.inbox.nextTurn.length, 0);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('loaded busy race right as dispatch arrives rejects and never executes later', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      const agent = h.host.agents.get('A');
      const gate = deferred();
      h.host.model = async ({ messages }) => {
        const text = messages[0]?.content?.[0]?.text;
        if (text === 'racing turn') await gate.promise;
        return { answer: 'race done' };
      };
      // Start an unrelated turn synchronously, then immediately attempt dispatch.
      agent.followup({ id: 'race', role: 'user', content: [{ type: 'text', text: 'racing turn' }], source: { kind: 'user' } });
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'racing dispatch') });
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D1'),
        error => error instanceof HostRpcError && error.code === 'WORKER_BUSY',
      );
      gate.resolve();
      await h.host.waitIdle();
      assert.equal(h.host.metrics.modelStarts, 1);
      assert.equal(h.relay.counters.accept, 0);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('unloaded session is missing, not idle; dispatch rejects without resuming a hidden agent', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'unloaded') });
      h.host.closeSession('A');
      const inspected = await hostRpc(h.config.hostSocket, 'inspect', {
        binding_id: bindingId, session: identityFor(h, 'A'),
      });
      assert.equal(inspected.state, 'missing');
      const verified = await hostRpc(h.config.hostSocket, 'verify', {
        binding_id: bindingId, session: identityFor(h, 'A'),
      });
      assert.deepEqual(verified, {});
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D1'),
        error => error instanceof HostRpcError && error.code === 'WORKER_BUSY',
      );
      assert.equal(h.host.agents.get('A'), undefined);
      assert.equal(h.host.metrics.modelStarts, 0);
      assert.equal(h.relay.counters.accept, 0);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('approval pending inspects as approval and releases back to idle', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      const agent = h.host.agents.get('A');
      h.host.model = async ({ host }) => {
        await host.approvalGate(agent);
        return { answer: 'approved' };
      };
      agent.followup({ id: 'u', role: 'user', content: [{ type: 'text', text: 'needs approval' }], source: { kind: 'user' } });
      await waitFor(() => agent.pendingInputs.has('approval'));
      const inspected = await hostRpc(h.config.hostSocket, 'inspect', {
        binding_id: bindingId, session: identityFor(h, 'A'),
      });
      assert.equal(inspected.state, 'approval');
      h.host.releaseApproval(agent);
      await h.host.waitIdle();
      const after = await hostRpc(h.config.hostSocket, 'inspect', {
        binding_id: bindingId, session: identityFor(h, 'A'),
      });
      assert.equal(after.state, 'idle');
    } finally {
      await h.cleanup();
    }
  });
});

test('W07: host restart recovers pending signal once; retries keep original number; history loss stays unresolved', async (t) => {
  await t.test('accepted signal persisted across host restart, duplicate dispatch does not re-enqueue', async () => {
    const h = await harness(plugin);
    t.after(() => h.cleanup());
    const bindingId = await bindA(h);
    h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'restart material') });
    h.host.holdDrivers = true;
    h.host.model = () => ({ answer: 'after restart' });
    const offered = await hostDispatch(h, bindingId, 'A', 'D1');
    assert.equal(offered.disposition, 'received');
    assert.equal(h.host.metrics.modelStarts, 0);
    assert.equal(h.relay.counters.accept, 0);
    const pendingQueues = h.host.agents.get('A').queues;
    assert.equal(pendingQueues['next-turn'].length, 1);
    // Crash before the driver runs; log retains the durable inbox insertion.
    await h.reloadHost();
    assert.equal(h.host.agents.size, 0);
    h.host.model = () => ({ answer: 'after restart' });
    const agent = h.host.openSession('A', { wake: true });
    await h.host.waitIdle();
    assert.equal(h.host.metrics.modelStarts, 1);
    assert.equal(h.relay.counters.acceptCommits, 1);
    const replay = await hostDispatch(h, bindingId, 'A', 'D1');
    assert.equal(replay.prompt_id, offered.prompt_id);
    await h.host.waitIdle();
    assert.equal(h.host.metrics.modelStarts, 1);
    assert.equal(h.relay.counters.acceptCommits, 1);
    assert.equal(agent.inbox.nextTurn.length, 0);
    const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
      binding_id: bindingId, session: identityFor(h, 'A'), dispatch_id: 'D1',
    });
    assert.equal(evidence.observation, 'completed');
    assert.equal(evidence.terminal.answer, 'after restart');
  });

  await t.test('history shorter than the unique prompt record stays unknown with no receipt', async () => {
    const h = await harness(plugin);
    t.after(() => h.cleanup());
    const bindingId = await bindA(h);
    h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'history task') });
    h.host.model = () => ({ answer: 'history answer' });
    await hostDispatch(h, bindingId, 'A', 'D1');
    await h.host.waitIdle();
    h.host.closeSession('A');
    const file = h.host.sessionPath('A');
    const record = JSON.parse(fs.readFileSync(file, 'utf8'));
    record.events = [];
    fs.writeFileSync(file, JSON.stringify(record, null, 2));
    const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
      binding_id: bindingId, session: identityFor(h, 'A'), dispatch_id: 'D1',
    });
    assert.equal(evidence.observation, 'unknown');
    assert.equal(evidence.terminal, undefined);
    assert.equal(evidence.collection_blocked, true);
    assert.equal(evidence.reason, 'history_missing');
    // Repeated checks remain stable and do not reopen or execute the session.
    const again = await hostRpc(h.config.hostSocket, 'evidence', {
      binding_id: bindingId, session: identityFor(h, 'A'), dispatch_id: 'D1',
    });
    assert.deepEqual(again, evidence);
    assert.equal(h.host.agents.get('A'), undefined);
    assert.equal(h.host.metrics.modelStarts, 1);
  });
});

test('W08: explicit resume creates a new delivery in the same binding/turn context without re-injecting material', async (t) => {
  await t.test('valid resume injects only continuation and preserves D1 evidence', async () => {
    const h = await harness(plugin);
    t.after(() => h.cleanup());
    const bindingId = await bindA(h);
    const modelInputs = [];
    let answer = 'D1 answer';
    h.host.model = ({ messages }) => {
      modelInputs.push(structuredClone(messages));
      return { answer };
    };
    h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'ORIGINAL_MATERIAL_SENTINEL') });
    const d1 = await hostDispatch(h, bindingId, 'A', 'D1');
    await h.host.waitIdle();
    assert.equal(h.host.metrics.modelStarts, 1);
    assert.equal(modelInputs[0][0].content[0].text, 'ORIGINAL_MATERIAL_SENTINEL');

    h.relay.addDispatch(bindingId, 'D2', { mode: 'resume', previous_dispatch_id: 'D1' });
    answer = 'D2 continued answer';
    const d2 = await hostDispatch(h, bindingId, 'A', 'D2', 'resume', 'D1');
    assert.equal(d2.disposition, 'received');
    assert.notEqual(d2.prompt_id, d1.prompt_id);
    await h.host.waitIdle();
    assert.equal(h.host.metrics.modelStarts, 2);
    assert.equal(h.relay.counters.acceptCommits, 2);
    assert.equal(modelInputs[1][0].content[0].text, RESUME_CONTINUATION_TEXT);
    assert.equal(JSON.stringify(modelInputs[1]).includes('ORIGINAL_MATERIAL_SENTINEL'), false);
    const events = h.host.loadSessionRecord('A').events;
    const materialCommits = events.filter(e => e.type === 'user/message' && e.data.source?.kind === 'squid-relay'
      && e.data.source.dispatch_id === 'D1');
    assert.equal(materialCommits.length, 1);
    const resumeCommit = events.find(e => e.type === 'user/message' && e.data.id === d2.prompt_id);
    assert.equal(resumeCommit.data.source.mode, 'resume');
    assert.equal(resumeCommit.data.content[0].text, RESUME_CONTINUATION_TEXT);
    const state = readState(h);
    assert.notEqual(
      state.dispatches[bindingId].D1.accept_request_id,
      state.dispatches[bindingId].D2.accept_request_id,
    );
    const e1 = await hostRpc(h.config.hostSocket, 'evidence', {
      binding_id: bindingId, session: identityFor(h, 'A'), dispatch_id: 'D1',
    });
    const e2 = await hostRpc(h.config.hostSocket, 'evidence', {
      binding_id: bindingId, session: identityFor(h, 'A'), dispatch_id: 'D2',
    });
    assert.equal(e1.terminal.answer, 'D1 answer');
    assert.equal(e1.terminal.mode, 'dispatch');
    assert.equal(e2.terminal.answer, 'D2 continued answer');
    assert.equal(e2.terminal.mode, 'resume');

    const replay = await hostDispatch(h, bindingId, 'A', 'D2', 'resume', 'D1');
    assert.equal(replay.prompt_id, d2.prompt_id);
    await h.host.waitIdle();
    assert.equal(h.host.metrics.modelStarts, 2);
    assert.equal(h.relay.counters.acceptCommits, 2);
  });

  await t.test('resume conflicts, busy, and response mismatch are rejected safely', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'first') });
      h.host.model = () => ({ answer: 'ok' });
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      h.relay.addDispatch(bindingId, 'D2', { mode: 'resume', previous_dispatch_id: 'D1' });
      await hostDispatch(h, bindingId, 'A', 'D2', 'resume', 'D1');
      await h.host.waitIdle();
      assert.equal(h.relay.counters.acceptCommits, 2);
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D2', 'resume', 'D1-OTHER'),
        error => error instanceof HostRpcError && error.code === 'CONFLICT',
      );
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D2', 'dispatch'),
        error => error instanceof HostRpcError && error.code === 'CONFLICT',
      );
      // Busy session refuses resume, no accept/model.
      const gate = deferred();
      h.host.model = async () => { await gate.promise; return { answer: 'busy' }; };
      const agent = h.host.agents.get('A');
      h.relay.addDispatch(bindingId, 'D3', { mode: 'resume', previous_dispatch_id: 'D2' });
      agent.followup({ id: 'u', role: 'user', content: [{ type: 'text', text: 'busy' }], source: { kind: 'user' } });
      await waitFor(() => agent.status === 'running');
      await assert.rejects(
        hostDispatch(h, bindingId, 'A', 'D3', 'resume', 'D2'),
        error => error instanceof HostRpcError && error.code === 'WORKER_BUSY',
      );
      gate.resolve();
      await h.host.waitIdle();
      assert.equal(h.relay.getDispatch(bindingId, 'D3').state, 'pending');
      assert.equal(h.relay.counters.acceptCommits, 2);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('resume accept response with material is blocked as injection_blocked', async () => {
    const h = await harness(plugin);
    try {
      const bindingId = await bindA(h);
      h.relay.addDispatch(bindingId, 'D2', {
        mode: 'dispatch',
        material: material('V1', 'wrong material for resume'),
      });
      // Relay dispatch record says dispatch, but host resume signal expects resume=true and no material.
      await hostDispatch(h, bindingId, 'A', 'D2', 'resume', 'D0');
      await h.host.waitIdle();
      await waitFor(() => h.relay.reports.some(r => r.dispatch_id === 'D2' && r.kind === 'injection_blocked'));
      assert.equal(h.host.metrics.modelStarts, 0);
      assert.equal(h.relay.counters.acceptCommits, 1);
      assert.equal(h.relay.getDispatch(bindingId, 'D2').state, 'accepted');
    } finally {
      await h.cleanup();
    }
  });
});
