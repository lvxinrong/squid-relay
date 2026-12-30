import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import * as plugin from '../index.js';
import {
  bindSession,
  harness,
  hostDispatch,
  hostRpc,
  identityFor,
  readState,
} from './helpers.mjs';
import { waitFor } from './fake-host.mjs';

function material(version, body) {
  return { task_id: 'T1', round_id: 'R1', version, body };
}

test('W09: pending plugin report survives restart with stable request id and no duplicate report', async (t) => {
  const h = await harness(plugin);
  t.after(() => h.cleanup());
  h.host.createSession({ id: 'A', cwd: h.project });
  const bind = await bindSession(h, h.relay, 'A', 'CODE-W09');
  assert.equal(bind.result.kind, 'success');
  const bindingId = readState(h).bindings.A.binding_id;
  h.relay.addDispatch(bindingId, 'D1', { material: { ...material('V1', 'x'), body: '' } });
  h.relay.forceError('report', 'UNAVAILABLE', 50);
  await hostDispatch(h, bindingId, 'A', 'D1');
  await h.host.waitIdle();
  await waitFor(() => h.relay.rawRequests.some(r => r.method === 'report' && r.payload.dispatch_id === 'D1'));
  // Verification can happen while the report is still pending (order swapped).
  const evidence = await hostRpc(h.config.hostSocket, 'evidence', {
    binding_id: bindingId, session: identityFor(h, 'A'), dispatch_id: 'D1',
  });
  assert.equal(evidence.observation, 'stopped');
  assert.equal(evidence.terminal, undefined);
  const pendingBefore = readState(h).dispatches[bindingId].D1.reports.injection_blocked;
  assert.equal(pendingBefore.state, 'pending');
  const firstRequestId = pendingBefore.request_id;
  assert.equal(h.relay.reports.length, 0);

  h.relay.faults.error.delete('report');
  await h.reloadHost();
  await waitFor(() => h.relay.reports.filter(r => r.dispatch_id === 'D1' && r.kind === 'injection_blocked').length === 1);
  assert.equal(readState(h).dispatches[bindingId].D1.reports.injection_blocked.state, 'sent');
  const reportRequests = h.relay.rawRequests.filter(r => r.method === 'report' && r.payload.dispatch_id === 'D1');
  assert.ok(reportRequests.length >= 2);
  assert.equal(new Set(reportRequests.map(r => r.requestId)).size, 1);
  assert.equal(reportRequests[0].requestId, firstRequestId);
  assert.equal(h.relay.reports.length, 1);
  // A duplicate re-delivery of the same blocked dispatch never adds another report.
  const replay = await hostDispatch(h, bindingId, 'A', 'D1');
  assert.equal(replay.disposition, 'received');
  await new Promise(resolve => setTimeout(resolve, 50));
  assert.equal(h.relay.reports.length, 1);
  assert.equal(h.host.metrics.modelStarts, 0);
});

test('W09: two independent blocked deliveries produce one report each', async (t) => {
  const h = await harness(plugin);
  t.after(() => h.cleanup());
  h.host.createSession({ id: 'A', cwd: h.project });
  await bindSession(h, h.relay, 'A', 'CODE-W09-2');
  const bindingId = readState(h).bindings.A.binding_id;
  h.relay.addDispatch(bindingId, 'D1', { material: { ...material('V1', 'x'), attachment_refs: ['a'] } });
  h.relay.addDispatch(bindingId, 'D2', { material: { ...material('V1', 'x'), body: '' } });
  await hostDispatch(h, bindingId, 'A', 'D1');
  await h.host.waitIdle();
  await hostDispatch(h, bindingId, 'A', 'D2');
  await h.host.waitIdle();
  await waitFor(() => h.relay.reports.length === 2);
  assert.deepEqual(
    h.relay.reports.map(r => r.dispatch_id + ':' + r.kind).sort(),
    ['D1:injection_blocked', 'D2:injection_blocked'],
  );
  assert.equal(h.host.metrics.modelStarts, 0);
  assert.equal(h.relay.counters.acceptCommits, 2);
});

test('W10: lifecycle unload/reload has one entry, preserves binding, and leaks no sentinel', async (t) => {
  const h = await harness(plugin);
  t.after(() => h.cleanup());
  const codeSentinel = 'BIND_CODE_SENTINEL_W10';
  const bodySentinel = 'BODY_SENTINEL_W10';
  const answerSentinel = 'ANSWER_SENTINEL_W10';
  h.host.createSession({ id: 'A', cwd: h.project });
  h.host.model = () => ({ answer: answerSentinel });
  const bind = await bindSession(h, h.relay, 'A', codeSentinel);
  assert.equal(bind.result.kind, 'success');
  const bindingId = readState(h).bindings.A.binding_id;
  const hostId = readState(h).host_id;
  h.relay.addDispatch(bindingId, 'D1', { material: material('V1', bodySentinel) });
  const offered = await hostDispatch(h, bindingId, 'A', 'D1');
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);
  const stateText = fs.readFileSync(h.config.stateFile, 'utf8');
  const logsText = h.host.logs.join('\n');
  for (const sentinel of [codeSentinel, bodySentinel, answerSentinel]) {
    assert.equal(stateText.includes(sentinel), false);
    assert.equal(logsText.includes(sentinel), false);
  }
  assert.equal(fs.statSync(h.config.stateFile).mode & 0o777, 0o600);
  assert.equal(fs.statSync(path.dirname(h.config.stateFile)).mode & 0o777, 0o700);
  assert.equal(h.host.listeners.get('agent/pre-step')?.length, 1);
  assert.equal(h.host.commands.size, 1);

  // A second entry for the same host socket is refused in-process.
  await assert.rejects(h.host.loadPlugin(plugin, h.config), /already active/);
  assert.equal(h.host.listeners.get('agent/pre-step')?.length, 1);
  assert.equal(h.host.commands.size, 1);

  await h.plugin.dispose();
  const lease = JSON.parse(fs.readFileSync(h.config.hostSocket + '.lease.json', 'utf8'));
  assert.equal(lease.status, 'stopped');
  assert.equal(fs.existsSync(h.config.hostSocket), false);
  assert.equal(h.host.commands.size, 0);
  assert.equal(h.host.listeners.get('agent/pre-step')?.length ?? 0, 0);
  await assert.rejects(hostRpc(h.config.hostSocket, 'hello', {}));

  // Ordinary chat still works with the plugin unloaded.
  const agent = h.host.agents.get('A');
  const before = h.host.metrics.modelStarts;
  agent.followup({ id: 'plain', role: 'user', content: [{ type: 'text', text: 'plain chat' }], source: { kind: 'user' } });
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, before + 1);

  // Reload: binding and occupancy persist, only one listener/command exists.
  h.plugin = await h.host.loadPlugin(plugin, h.config);
  assert.equal(h.host.listeners.get('agent/pre-step')?.length, 1);
  assert.equal(h.host.commands.size, 1);
  assert.equal(readState(h).bindings.A.binding_id, bindingId);
  assert.equal(readState(h).host_id, hostId);
  const hello = await hostRpc(h.config.hostSocket, 'hello', {});
  assert.equal(hello.host_id, hostId);
  const replay = await hostDispatch(h, bindingId, 'A', 'D1');
  assert.equal(replay.prompt_id, offered.prompt_id);
  h.relay.addDispatch(bindingId, 'D2', { material: material('V1', 'after reload') });
  const next = await hostDispatch(h, bindingId, 'A', 'D2');
  assert.equal(next.disposition, 'received');
  await h.host.waitIdle();
  assert.equal(h.relay.counters.acceptCommits, 2);
  assert.equal(h.relay.counters.accept, 2);
  for (const sentinel of [codeSentinel, bodySentinel, answerSentinel]) {
    assert.equal(fs.readFileSync(h.config.stateFile, 'utf8').includes(sentinel), false);
    assert.equal(h.host.logs.join('\n').includes(sentinel), false);
  }
});

test('W10: corrupt state fails closed without reset and leaves ordinary sessions working', async (t) => {
  const h = await harness(plugin);
  t.after(() => h.cleanup());
  h.host.createSession({ id: 'A', cwd: h.project });
  await bindSession(h, h.relay, 'A', 'CODE-CORRUPT');
  await h.plugin.dispose();
  fs.writeFileSync(h.config.stateFile, '{broken');
  await assert.rejects(h.host.loadPlugin(plugin, h.config), /refusing to reset/);
  assert.equal(fs.readFileSync(h.config.stateFile, 'utf8'), '{broken');
  assert.equal(h.host.listeners.get('agent/pre-step')?.length ?? 0, 0);
  assert.equal(h.host.commands.size, 0);
  assert.equal(fs.existsSync(h.config.hostSocket), false);
  const agent = h.host.agents.get('A');
  const before = h.host.metrics.modelStarts;
  agent.followup({ id: 'plain', role: 'user', content: [{ type: 'text', text: 'still works' }], source: { kind: 'user' } });
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, before + 1);
});

test('W10: uninstall/reinstall keeps deterministic host_id and never auto-registers', async (t) => {
  const h = await harness(plugin);
  t.after(() => h.cleanup());
  h.host.createSession({ id: 'A', cwd: h.project });
  await bindSession(h, h.relay, 'A', 'CODE-UNINSTALL');
  const hostId = readState(h).host_id;
  const bindingId = readState(h).bindings.A.binding_id;
  await h.plugin.dispose();
  // Uninstall removes only owned state and lease; native session history stays.
  fs.rmSync(h.config.stateDir, { recursive: true, force: true });
  fs.rmSync(h.config.hostSocket + '.lease.json', { force: true });
  fs.rmSync(h.config.hostSocket, { force: true });
  h.plugin = await h.host.loadPlugin(plugin, h.config);
  const state = readState(h);
  assert.equal(state.host_id, hostId);
  assert.deepEqual(state.bindings, {});
  assert.equal(Object.keys(state.dispatches).length, 0);
  assert.equal(h.host.loadSessionRecord('A') !== undefined, true);
  const status = await h.host.executeCommand('/relay status', h.host.agents.get('A'));
  assert.equal(status.result.kind, 'success');
  assert.match(status.result.text, /尚未绑定/);
  // No model/Relay action occurred merely from install/startup/state creation.
  assert.equal(h.host.metrics.modelStarts, 0);
  assert.equal(h.relay.counters.bind, 1);
  assert.ok(h.relay.getBindingForSession('A').binding_id === bindingId);
});
