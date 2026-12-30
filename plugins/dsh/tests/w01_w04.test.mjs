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
import { buildSignalMessage, MODE_DISPATCH } from '../lib/signal.js';
import { GatewayClient, GatewayFault } from '../lib/gateway-client.js';
import { waitFor as wait } from './fake-host.mjs';

function material(version = 'V1', body = '  task body V1\nsecond line  ') {
  return { task_id: 'T1', round_id: 'R1', version, body };
}

async function setupBound(options = {}) {
  const h = await harness(plugin, options);
  const a = h.host.createSession({ id: 'A', cwd: h.project });
  const b = h.host.createSession({ id: 'B', cwd: h.project });
  h.host.focusedSessionId = 'B';
  const bind = await bindSession(h, h.relay, 'A', options.code ?? 'CODE-A');
  assert.equal(bind.result.kind, 'success', bind.result.text);
  const bindingId = readState(h).bindings.A.binding_id;
  return { h, a, b, bindingId };
}

test('W01: same-project A/B, explicit bind, only A receives fixed material and answers', async (t) => {
  const h = await harness(plugin, {
    model: async ({ messages }) => {
      const text = messages.map(m => m.content.map(c => c.text ?? '').join('')).join('');
      return { answer: '  原答\n第二行  ' };
    },
  });
  t.after(() => h.cleanup());
  const a = h.host.createSession({ id: 'A', cwd: h.project });
  const b = h.host.createSession({ id: 'B', cwd: h.project });
  h.host.focusedSessionId = 'B';
  const modelInputs = [];
  h.host.model = ({ agent, messages }) => {
    modelInputs.push({ agentId: agent.id, messages: structuredClone(messages) });
    return { answer: '  原答\n第二行  ' };
  };
  const bind = await bindSession(h, h.relay, 'A', 'ONCE-CODE-SENTINEL-A');
  assert.equal(bind.result.kind, 'success');
  assert.equal(bind.result.text.includes('ONCE-CODE-SENTINEL-A'), false);
  const state = readState(h);
  const bindingId = state.bindings.A.binding_id;
  assert.equal(h.relay.getBindingForSession('A').role, 'worker');
  assert.equal(h.relay.getBindingForSession('B'), undefined);
  assert.equal(b.agent.session.events.some(event => JSON.stringify(event).includes('ONCE-CODE-SENTINEL-A')), false);
  const runEvent = a.session.events.find(event => event.type === 'command/run');
  assert.ok(runEvent !== undefined);
  assert.equal(runEvent.data.args, undefined);
  assert.equal(a.session.events.some(event => event.type === 'command/done' && event.data.text.includes('ONCE-CODE-SENTINEL-A')), false);

  h.relay.addDispatch(bindingId, 'D1', { material: material('V1', '  固定材料 V1\n第二行  ') });
  const bDelivery = identityFor(h, 'B');
  await assert.rejects(
    hostRpc(h.config.hostSocket, 'dispatch', {
      binding_id: bindingId,
      session: bDelivery,
      dispatch_id: 'D1',
      mode: MODE_DISPATCH,
    }),
    error => error instanceof HostRpcError && error.code === 'FORBIDDEN',
  );
  assert.equal(h.relay.counters.acceptCommits, 0);
  assert.equal(h.host.metrics.modelStarts, 0);

  const offered = await hostDispatch(h, bindingId, 'A', 'D1');
  assert.equal(offered.disposition, 'received');
  assert.equal(offered.dispatch_id, 'D1');
  assert.match(offered.prompt_id, /^[0-9a-f-]{36}$/);
  await h.host.waitIdle();
  assert.equal(h.relay.counters.acceptCommits, 1);
  assert.equal(h.relay.counters.accept, 1);
  assert.equal(h.host.metrics.modelStarts, 1);
  assert.equal(modelInputs.length, 1);
  assert.equal(modelInputs[0].agentId, 'A');
  assert.equal(modelInputs[0].messages.length, 1);
  assert.equal(modelInputs[0].messages[0].content[0].text, '  固定材料 V1\n第二行  ');
  assert.equal(JSON.stringify(modelInputs).includes('[squid-relay]'), false);
  assert.equal(JSON.stringify(modelInputs).includes('ONCE-CODE-SENTINEL-A'), false);
  assert.equal(JSON.stringify(b.session.events).includes('固定材料'), false);
  assert.equal(JSON.stringify(a.session.events).includes('ONCE-CODE-SENTINEL-A'), false);

  const replay = await hostDispatch(h, bindingId, 'A', 'D1');
  assert.equal(replay.prompt_id, offered.prompt_id);
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);
  assert.equal(h.relay.counters.acceptCommits, 1);
  const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
    binding_id: bindingId,
    session: identityFor(h, 'A'),
    dispatch_id: 'D1',
  });
  assert.equal(evidence.observation, 'completed');
  assert.equal(evidence.terminal.answer, '  原答\n第二行  ');
  assert.equal(evidence.terminal.prompt_id, offered.prompt_id);
  assert.equal(evidence.terminal.mode, 'dispatch');
});

test('W02: unauthorized, expired, wrong host/project, revoked, duplicate, and ordinary chat', async (t) => {
  const h = await harness(plugin, { model: () => ({ answer: 'ordinary answer' }) });
  t.after(() => h.cleanup());
  const a = h.host.createSession({ id: 'A', cwd: h.project });
  const b = h.host.createSession({ id: 'B', cwd: h.project });
  const identityA = identityFor(h, 'A');

  const expired = await bindSession(h, h.relay, 'A', 'EXPIRED', { codeOptions: { expiresAt: Date.now() - 10 } });
  assert.equal(expired.result.kind, 'error');
  assert.equal(readState(h).bindings.A, undefined);

  const otherHost = { ...identityA, host_id: 'OTHER-HOST' };
  h.relay.registerWorker(otherHost, 'WRONG-HOST');
  const wrongHost = await h.host.executeCommand('/relay bind WRONG-HOST', a.agent);
  assert.equal(wrongHost.result.kind, 'error');
  assert.equal(wrongHost.result.text.includes('WRONG-HOST'), false);

  h.relay.registerWorker(identityFor(h, 'B'), 'FOR-B');
  const wrongSession = await h.host.executeCommand('/relay bind FOR-B', a.agent);
  assert.equal(wrongSession.result.kind, 'error');
  assert.equal(readState(h).bindings.A, undefined);
  assert.equal(h.relay.counters.bindCommits, 0);

  const badFormat = await h.host.executeCommand('/relay bind', a.agent);
  assert.equal(badFormat.result.kind, 'error');
  const unknownCommand = await h.host.executeCommand('/relay unknown ARG', a.agent);
  assert.equal(unknownCommand.result.kind, 'error');

  const bound = await bindSession(h, h.relay, 'A', 'GOOD-CODE');
  assert.equal(bound.result.kind, 'success');
  const bindingId = readState(h).bindings.A.binding_id;
  const bindCalls = h.relay.counters.bind;
  h.relay.registerWorker(identityA, 'SECOND-CODE');
  const duplicate = await h.host.executeCommand('/relay bind SECOND-CODE', a.agent);
  assert.equal(duplicate.result.kind, 'error');
  assert.equal(h.relay.counters.bind, bindCalls);
  assert.equal(readState(h).bindings.A.binding_id, bindingId);

  // Re-registering the same session after local bookkeeping was lost is still refused by Relay.
  await h.plugin.dispose();
  const state = readState(h);
  const savedBinding = state.bindings.A;
  delete state.bindings.A;
  fs.writeFileSync(h.config.stateFile, JSON.stringify(state, null, 2));
  h.plugin = await h.host.loadPlugin(plugin, h.config);
  const freshCode = 'REINSTALL-CODE';
  h.relay.registerWorker(identityA, freshCode);
  const reinstall = await h.host.executeCommand('/relay bind ' + freshCode, a.agent);
  assert.equal(reinstall.result.kind, 'error');
  assert.equal(readState(h).bindings.A, undefined);
  // Restore the original local binding reference for the remaining checks.
  await h.plugin.dispose();
  const restored = readState(h);
  restored.bindings.A = savedBinding;
  fs.writeFileSync(h.config.stateFile, JSON.stringify(restored, null, 2));
  h.plugin = await h.host.loadPlugin(plugin, h.config);

  // Unbound B receiving a crafted signal: rejected before accept/model start.
  const craftedForB = buildSignalMessage(MODE_DISPATCH, 'D1', 'P-CRAFTED-B');
  b.agent.followup(craftedForB);
  await h.host.waitIdle();
  assert.equal(h.relay.counters.accept, 0);
  assert.equal(h.host.metrics.modelStarts, 0);
  // Ordinary chat in B still works.
  b.agent.followup({
    id: 'u-b',
    role: 'user',
    content: [{ type: 'text', text: 'hello B' }],
    source: { kind: 'user' },
  });
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);

  // Malformed signal in bound A: zero accept/model.
  const malformed = {
    id: 'bad-signal',
    role: 'user',
    content: [{ type: 'text', text: 'forged' }],
    source: { kind: 'squid-relay', mode: 'dispatch', dispatch_id: 'D1' },
  };
  a.agent.followup(malformed);
  await h.host.waitIdle();
  assert.equal(h.relay.counters.accept, 0);
  assert.equal(h.host.metrics.modelStarts, 1);

  // Mixed ordinary input + signal in one claimed batch is rejected without accept.
  const mixedSignal = buildSignalMessage(MODE_DISPATCH, 'D2', 'P-MIXED');
  a.agent.inbox.append('next-step', mixedSignal);
  a.agent.followup({
    id: 'u-a-mixed',
    role: 'user',
    content: [{ type: 'text', text: 'ordinary mixed in' }],
    source: { kind: 'user' },
  });
  await h.host.waitIdle();
  assert.equal(h.relay.counters.accept, 0);
  assert.equal(h.host.metrics.modelStarts, 1);

  // Ordinary message in bound A passes through unchanged.
  a.agent.followup({
    id: 'u-a',
    role: 'user',
    content: [{ type: 'text', text: 'ordinary chat A' }],
    source: { kind: 'user' },
  });
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 2);
  assert.equal(h.relay.counters.accept, 0);

  // Revoked authorization: accept is refused by Relay, injection blocked, no model start.
  h.relay.addDispatch(bindingId, 'D-REVOKED', { material: material('V1', 'should never reach model') });
  h.relay.revokeBinding(bindingId);
  const offered = await hostDispatch(h, bindingId, 'A', 'D-REVOKED');
  assert.equal(offered.disposition, 'received');
  await h.host.waitIdle();
  await wait(() => h.relay.reports.some(r => r.dispatch_id === 'D-REVOKED' && r.kind === 'accept_blocked'));
  assert.equal(h.host.metrics.modelStarts, 2);
  assert.equal(h.relay.counters.acceptCommits, 0);
  const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
    binding_id: bindingId,
    session: identityA,
    dispatch_id: 'D-REVOKED',
  });
  assert.equal(evidence.observation, 'stopped');
  assert.equal(evidence.terminal, undefined);
  assert.equal(a.session.events.some(e => e.type === 'user/message' && JSON.stringify(e).includes('should never reach model')), false);
});

test('W03: material failures, lost accept responses before/after commit, and pending report retry', async (t) => {
  await t.test('missing body, attachments, revision, wrong mode are blocked after accept', async () => {
    for (const [name, spec] of [
      ['empty-body', { material: { ...material(), body: '' } }],
      ['whitespace-body', { material: { ...material(), body: '  \n\t' } }],
      ['attachments', { material: { ...material(), attachment_refs: ['ref-1'] } }],
      ['revision', { material: { ...material(), task_id: '' } }],
    ]) {
      const { h, bindingId } = await setupBound();
      try {
        h.host.model = () => ({ answer: 'should not run' });
        h.relay.addDispatch(bindingId, 'D1', spec);
        const offered = await hostDispatch(h, bindingId, 'A', 'D1');
        assert.equal(offered.disposition, 'received', name);
        await h.host.waitIdle();
        await wait(() => h.relay.reports.some(r => r.dispatch_id === 'D1' && r.kind === 'injection_blocked'));
        assert.equal(h.host.metrics.modelStarts, 0, name);
        assert.equal(h.relay.counters.acceptCommits, 1, name);
        assert.equal(h.relay.getDispatch(bindingId, 'D1').state, 'accepted', name);
        const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
          binding_id: bindingId,
          session: identityFor(h, 'A'),
          dispatch_id: 'D1',
        });
        assert.equal(evidence.observation, 'stopped', name);
        assert.equal(evidence.terminal, undefined, name);
        const replay = await hostDispatch(h, bindingId, 'A', 'D1');
        assert.equal(replay.prompt_id, offered.prompt_id, name);
        await h.host.waitIdle();
        assert.equal(h.relay.counters.acceptCommits, 1, name);
        assert.equal(h.host.metrics.modelStarts, 0, name);
      } finally {
        await h.cleanup();
      }
    }
  });

  await t.test('mode mismatch between signal and accept response is blocked after accept', async () => {
    const { h, bindingId } = await setupBound();
    try {
      // Relay thinks this dispatch is a resume and omits material, while the host signal was dispatch.
      h.relay.addDispatch(bindingId, 'D1', {
        mode: 'resume',
        previous_dispatch_id: 'D0',
      });
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      await wait(() => h.relay.reports.some(r => r.dispatch_id === 'D1' && r.kind === 'injection_blocked'));
      assert.equal(h.host.metrics.modelStarts, 0);
      assert.equal(h.relay.counters.acceptCommits, 1);
      assert.equal(h.relay.getDispatch(bindingId, 'D1').state, 'accepted');
    } finally {
      await h.cleanup();
    }
  });

  await t.test('accept failure before commit reports accept_blocked and retries same request id', async () => {
    const { h, bindingId } = await setupBound();
    try {
      h.relay.addDispatch(bindingId, 'D1', { material: material() });
      h.relay.forceError('accept', 'UNAVAILABLE', 3);
      h.relay.forceError('report', 'UNAVAILABLE', 2);
      const offered = await hostDispatch(h, bindingId, 'A', 'D1');
      assert.equal(offered.disposition, 'received');
      await h.host.waitIdle();
      await wait(() => h.relay.reports.some(r => r.dispatch_id === 'D1' && r.kind === 'accept_blocked'));
      assert.equal(h.host.metrics.modelStarts, 0);
      assert.equal(h.relay.counters.acceptCommits, 0);
      assert.equal(h.relay.reports.filter(r => r.dispatch_id === 'D1' && r.kind === 'accept_blocked').length, 1);
      // The report used one stable request id across transient retries.
      const reportRequests = h.relay.rawRequests.filter(r => r.method === 'report' && r.payload.dispatch_id === 'D1');
      assert.ok(reportRequests.length >= 2);
      assert.equal(new Set(reportRequests.map(r => r.requestId)).size, 1);
      const acceptRequests = h.relay.rawRequests.filter(r => r.method === 'accept' && r.payload.dispatch_id === 'D1');
      assert.equal(acceptRequests.length, 3);
      assert.equal(new Set(acceptRequests.map(r => r.requestId)).size, 1);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('drop accept response after commit: retry replays one commit, one execution', async () => {
    const { h, bindingId } = await setupBound();
    try {
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'retry succeeds') });
      h.relay.dropNextResponse('accept', 'after', 1);
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      assert.equal(h.relay.counters.acceptCommits, 1);
      assert.equal(h.relay.counters.replays, 1);
      assert.equal(h.relay.counters.droppedAfter, 1);
      assert.equal(h.host.metrics.modelStarts, 1);
      assert.equal(h.relay.reports.length, 0);
      const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
        binding_id: bindingId,
        session: identityFor(h, 'A'),
        dispatch_id: 'D1',
      });
      assert.equal(evidence.observation, 'completed');
    } finally {
      await h.cleanup();
    }
  });

  await t.test('persistent drop after commit blocks with zero model start and no rollback', async () => {
    const { h, bindingId } = await setupBound();
    try {
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'must stay blocked') });
      h.relay.dropNextResponse('accept', 'after', 3);
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      await wait(() => h.relay.reports.some(r => r.dispatch_id === 'D1' && r.kind === 'accept_blocked'));
      assert.equal(h.relay.counters.acceptCommits, 1);
      assert.equal(h.relay.getDispatch(bindingId, 'D1').state, 'accepted');
      assert.equal(h.host.metrics.modelStarts, 0);
      assert.equal(h.relay.counters.accept, 3);
      assert.equal(new Set(h.relay.rawRequests.filter(r => r.method === 'accept').map(r => r.requestId)).size, 1);
      const before = h.relay.counters.accept;
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      assert.equal(h.relay.counters.accept, before);
      assert.equal(h.host.metrics.modelStarts, 0);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('drop accept request before commit retries once and succeeds', async () => {
    const { h, bindingId } = await setupBound();
    try {
      h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'before commit retry') });
      h.relay.dropNextResponse('accept', 'before', 1);
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      assert.equal(h.relay.counters.droppedBefore, 1);
      assert.equal(h.relay.counters.acceptCommits, 1);
      assert.equal(h.host.metrics.modelStarts, 1);
      assert.equal(new Set(h.relay.rawRequests.filter(r => r.method === 'accept').map(r => r.requestId)).size, 1);
    } finally {
      await h.cleanup();
    }
  });

  await t.test('report response loss retries with same id and records one report', async () => {
    const { h, bindingId } = await setupBound();
    try {
      h.relay.addDispatch(bindingId, 'D1', { material: { ...material(), body: '' } });
      h.relay.dropNextResponse('report', 'after', 1);
      await hostDispatch(h, bindingId, 'A', 'D1');
      await h.host.waitIdle();
      await wait(() => h.relay.reports.some(r => r.dispatch_id === 'D1' && r.kind === 'injection_blocked'));
      await wait(() => h.relay.counters.replays === 1);
      assert.equal(h.relay.reports.filter(r => r.dispatch_id === 'D1').length, 1);
      assert.equal(h.relay.counters.replays, 1);
      assert.equal(h.host.metrics.modelStarts, 0);
    } finally {
      await h.cleanup();
    }
  });
});

test('W04: concurrent/duplicate/replayed dispatch and request-id conflict never execute twice', async (t) => {
  const { h, bindingId } = await setupBound();
  t.after(() => h.cleanup());
  h.relay.addDispatch(bindingId, 'D1', { material: material('V1', 'once only') });
  const [first, second] = await Promise.allSettled([
    hostDispatch(h, bindingId, 'A', 'D1'),
    hostDispatch(h, bindingId, 'A', 'D1'),
  ]);
  const fulfilled = [first, second].filter(r => r.status === 'fulfilled');
  assert.ok(fulfilled.length >= 1);
  const offered = fulfilled[0].value;
  assert.equal(offered.disposition, 'received');
  if (fulfilled.length === 2) assert.equal(fulfilled[0].value.prompt_id, fulfilled[1].value.prompt_id);
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);
  assert.equal(h.relay.counters.acceptCommits, 1);
  const duplicate = await hostDispatch(h, bindingId, 'A', 'D1');
  assert.equal(duplicate.prompt_id, offered.prompt_id);
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);
  const signalCount = () => {
    const events = h.host.loadSessionRecord('A').events;
    let count = 0;
    for (const event of events) {
      if (event.type !== 'agent/inbox/spliced') continue;
      for (const message of event.data.inserted ?? []) {
        if (message.id === offered.prompt_id) count++;
      }
    }
    return count;
  };
  assert.equal(signalCount(), 1);

  // Same dispatch id with different mode is a conflict and does not enqueue.
  const sessionA = identityFor(h, 'A');
  await assert.rejects(
    hostRpc(h.config.hostSocket, 'resume', {
      binding_id: bindingId,
      session: sessionA,
      dispatch_id: 'D1',
      previous_dispatch_id: 'D0',
    }),
    error => error instanceof HostRpcError && error.code === 'CONFLICT',
  );
  // Same request id with different content conflicts at Relay and preserves first accepted result.
  const state = readState(h);
  const acceptRequestId = state.dispatches[bindingId].D1.accept_request_id;
  const client = new GatewayClient({
    socketPath: h.config.pluginSocket,
    maxFrameBytes: 1024 * 1024,
    timeoutMs: 1000,
    retries: 0,
    retryDelayMs: 0,
  });
  await assert.rejects(
    client.call('accept', sessionA, { binding_id: bindingId, dispatch_id: 'D1-OTHER' }, acceptRequestId),
    error => error instanceof GatewayFault && error.code === 'CONFLICT',
  );
  const replay = await client.call('accept', sessionA, { binding_id: bindingId, dispatch_id: 'D1' }, acceptRequestId);
  assert.equal(replay.material.body, 'once only');
  assert.equal(h.relay.counters.acceptCommits, 1);

  // A forged re-delivery of the same dispatch signal after completion is rejected without accept/restart.
  const forged = buildSignalMessage(MODE_DISPATCH, 'D1', offered.prompt_id);
  h.host.agents.get('A').followup(forged);
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);
  assert.equal(h.relay.counters.acceptCommits, 1);

  // Restart: local binding/dispatch lock persists, re-delivery/replay is refused.
  await h.reloadHost();
  const reloadedState = readState(h);
  assert.equal(reloadedState.bindings.A.binding_id, bindingId);
  assert.equal(reloadedState.dispatches[bindingId].D1.accept_request_id, acceptRequestId);
  h.host.openSession('A');
  const replayAfterRestart = await hostDispatch(h, bindingId, 'A', 'D1');
  assert.equal(replayAfterRestart.prompt_id, offered.prompt_id);
  h.host.agents.get('A').followup(buildSignalMessage(MODE_DISPATCH, 'D1', offered.prompt_id));
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 0);
  assert.equal(h.relay.counters.acceptCommits, 1);
  h.host.closeSession('A');
  const coldEvidence = await hostRpc(h.config.hostSocket, 'evidence', {
    binding_id: bindingId,
    session: sessionA,
    dispatch_id: 'D1',
  });
  assert.equal(coldEvidence.observation, 'completed');
  assert.equal(coldEvidence.terminal.answer, 'ok');
  assert.equal(h.host.metrics.modelStarts, 0);
});
