import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import * as plugin from '../index.js';
import {
  bindSession,
  harness,
  hostRpc,
  HostRpcError,
  identityFor,
  readState,
} from './helpers.mjs';

async function setupTwo() {
  const h = await harness(plugin, { config: { gatewayRetries: 2 } });
  const a = h.host.createSession({ id: 'A', cwd: h.project });
  h.host.createSession({ id: 'B', cwd: h.project });
  h.host.focusedSessionId = 'B';
  return { h, a };
}

test('first bind invokes candidate Verify before commit; only A binds, strangers fail', async (t) => {
  const { h, a } = await setupTwo();
  t.after(() => h.cleanup());
  const identityA = identityFor(h, 'A');
  h.relay.registerWorker(identityA, 'FIRST-CODE');
  const bound = await h.host.executeCommand('/relay bind FIRST-CODE', a.agent);
  assert.equal(bound.result.kind, 'success', bound.result.text);
  assert.equal(h.host.metrics.modelStarts, 0);
  const state = readState(h);
  assert.equal(h.relay.bindings.size, 1);
  const remote = h.relay.getBindingForSession('A');
  assert.ok(remote !== undefined);
  assert.equal(state.bindings.A.binding_id, remote.binding_id);
  assert.equal(state.bindings.B, undefined);
  assert.equal(state.pending_binds.A, undefined);
  assert.equal(fs.readFileSync(h.config.stateFile, 'utf8').includes('FIRST-CODE'), false);
  assert.equal(h.host.logs.join('\n').includes('FIRST-CODE'), false);
  assert.equal(h.relay.rawRequests.filter(r => r.method === 'bind').length, 1);

  // Verify with the real bound reference still succeeds.
  assert.deepEqual(await hostRpc(h.config.hostSocket, 'verify', {
    binding_id: remote.binding_id,
    session: identityA,
  }), {});
  // A random candidate binding ID is not accepted outside an active bind action.
  await assert.rejects(hostRpc(h.config.hostSocket, 'verify', {
    binding_id: 'B-STRANGER',
    session: identityA,
  }), error => error instanceof HostRpcError && error.code === 'FORBIDDEN');
  // Wrong project, host, and session are rejected even with the bound reference.
  for (const bad of [
    { ...identityA, project: identityA.project + '-other' },
    { ...identityA, host_id: 'OTHER-HOST' },
    { ...identityA, session_id: 'B' },
  ]) {
    await assert.rejects(hostRpc(h.config.hostSocket, 'verify', {
      binding_id: remote.binding_id,
      session: bad,
    }), error => error instanceof HostRpcError && error.code === 'FORBIDDEN');
  }
  // B remains an ordinary unbound session and can chat.
  const b = h.host.agents.get('B');
  b.followup({ id: 'u-b', role: 'user', content: [{ type: 'text', text: 'ordinary' }], source: { kind: 'user' } });
  await h.host.waitIdle();
  assert.equal(h.host.metrics.modelStarts, 1);

  // Successful bind keeps rejecting duplicate registration locally.
  const before = h.relay.rawRequests.filter(r => r.method === 'bind').length;
  const duplicate = await h.host.executeCommand('/relay bind FIRST-CODE', a.agent);
  assert.equal(duplicate.result.kind, 'error');
  assert.equal(h.relay.rawRequests.filter(r => r.method === 'bind').length, before);
  assert.equal(readState(h).bindings.A.binding_id, remote.binding_id);
});

test('bind response loss 0/1/3 reuses one request id and recovers the same binding', async (t) => {
  for (const loss of [0, 1, 3]) {
    await t.test('loss=' + loss, async () => {
      const { h, a } = await setupTwo();
      try {
        const identityA = identityFor(h, 'A');
        h.relay.registerWorker(identityA, 'LOSS-CODE');
        if (loss > 0) h.relay.dropNextResponse('bind', 'after', loss);
        const first = await h.host.executeCommand('/relay bind LOSS-CODE', a.agent);
        let second = undefined;
        if (first.result.kind !== 'success') {
          second = await h.host.executeCommand('/relay bind LOSS-CODE', a.agent);
        }
        assert.equal(first.result.kind, loss <= 1 ? 'success' : 'error', JSON.stringify({ loss, first }));
        if (loss <= 1) {
          assert.equal(second, undefined);
        } else {
          assert.equal(second.result.kind, 'success', second.result.text);
        }
        const requests = h.relay.rawRequests.filter(r => r.method === 'bind');
        const ids = new Set(requests.map(r => r.requestId));
        assert.equal(ids.size, 1, 'same logical bind must reuse request_id');
        assert.equal(requests.length, loss === 0 ? 1 : (loss === 1 ? 2 : 4));
        assert.equal(h.relay.bindings.size, 1);
        assert.equal(h.relay.counters.bindCommits, 1);
        assert.equal(h.host.metrics.modelStarts, 0);
        const state = readState(h);
        const remote = h.relay.getBindingForSession('A');
        assert.equal(state.bindings.A.binding_id, remote.binding_id);
        assert.equal(state.bindings.B, undefined);
        assert.equal(state.pending_binds.A, undefined);
        const stateText = fs.readFileSync(h.config.stateFile, 'utf8');
        assert.equal(stateText.includes('LOSS-CODE'), false);
        assert.equal(h.host.logs.join('\n').includes('LOSS-CODE'), false);
        assert.deepEqual(await hostRpc(h.config.hostSocket, 'verify', {
          binding_id: remote.binding_id,
          session: identityA,
        }), {});
      } finally {
        await h.cleanup();
      }
    });
  }
});

test('pending bind survives plugin reload, keeps request id, and never persists plaintext code', async (t) => {
  const { h, a } = await setupTwo();
  t.after(() => h.cleanup());
  const identityA = identityFor(h, 'A');
  h.relay.registerWorker(identityA, 'RELOAD-CODE');
  h.relay.dropNextResponse('bind', 'after', 3);
  const first = await h.host.executeCommand('/relay bind RELOAD-CODE', a.agent);
  assert.equal(first.result.kind, 'error');
  assert.equal(h.host.metrics.modelStarts, 0);
  const pending = readState(h).pending_binds.A;
  assert.ok(pending !== undefined);
  assert.match(pending.request_id, /^dsh-bind-/);
  assert.match(pending.code_hash, /^[0-9a-f]{64}$/);
  assert.equal(fs.readFileSync(h.config.stateFile, 'utf8').includes('RELOAD-CODE'), false);
  const stateText = fs.readFileSync(h.config.stateFile, 'utf8');
  assert.equal(stateText.includes('code_hash') && stateText.includes('"code"'), false);
  const pendingRequestId = pending.request_id;
  assert.equal(h.relay.bindings.size, 1);
  assert.equal(h.relay.counters.bindCommits, 1);
  // Persisted pending state alone never authorizes a stranger candidate Verify.
  await assert.rejects(hostRpc(h.config.hostSocket, 'verify', {
    binding_id: 'B-CANDIDATE',
    session: identityA,
  }), error => error instanceof HostRpcError && error.code === 'FORBIDDEN');

  await h.reloadHost();
  const reopened = h.host.openSession('A');
  assert.equal(h.host.metrics.modelStarts, 0);
  const second = await h.host.executeCommand('/relay bind RELOAD-CODE', reopened);
  assert.equal(second.result.kind, 'success', second.result.text);
  const requests = h.relay.rawRequests.filter(r => r.method === 'bind');
  assert.equal(new Set(requests.map(r => r.requestId)).size, 1);
  assert.equal(requests[0].requestId, pendingRequestId);
  const state = readState(h);
  const remote = h.relay.getBindingForSession('A');
  assert.equal(state.bindings.A.binding_id, remote.binding_id);
  assert.equal(state.pending_binds.A, undefined);
  assert.equal(h.host.metrics.modelStarts, 0);
  assert.deepEqual(await hostRpc(h.config.hostSocket, 'verify', {
    binding_id: remote.binding_id,
    session: identityA,
  }), {});
});

test('failed bind leaves no active Verify authorization; wrong code cannot reuse or replace pending request', async (t) => {
  const { h, a } = await setupTwo();
  t.after(() => h.cleanup());
  const identityA = identityFor(h, 'A');
  h.relay.registerWorker(identityA, 'ORIGINAL-CODE');
  h.relay.dropNextResponse('bind', 'before', 3);
  const failed = await h.host.executeCommand('/relay bind ORIGINAL-CODE', a.agent);
  assert.equal(failed.result.kind, 'error');
  assert.equal(h.host.metrics.modelStarts, 0);
  assert.equal(h.relay.counters.bindCommits, 0);
  const pendingBefore = readState(h).pending_binds.A;
  assert.ok(pendingBefore !== undefined);
  await assert.rejects(hostRpc(h.config.hostSocket, 'verify', {
    binding_id: 'B-CANDIDATE',
    session: identityA,
  }), error => error instanceof HostRpcError && error.code === 'FORBIDDEN');
  const gateCalls = h.relay.rawRequests.filter(r => r.method === 'bind').length;
  // A different code must not reuse the pending request id or silently start a new one.
  h.relay.registerWorker(identityA, 'OTHER-CODE');
  const wrongCode = await h.host.executeCommand('/relay bind OTHER-CODE', a.agent);
  assert.equal(wrongCode.result.kind, 'error');
  assert.equal(h.relay.rawRequests.filter(r => r.method === 'bind').length, gateCalls);
  assert.deepEqual(readState(h).pending_binds.A, pendingBefore);
  assert.equal(readState(h).bindings.A, undefined);
  // Retrying the original code uses the original request id and succeeds.
  const retried = await h.host.executeCommand('/relay bind ORIGINAL-CODE', a.agent);
  assert.equal(retried.result.kind, 'success', retried.result.text);
  const ids = new Set(h.relay.rawRequests.filter(r => r.method === 'bind').map(r => r.requestId));
  assert.equal(ids.size, 1);
  assert.equal([...ids][0], pendingBefore.request_id);
  assert.equal(readState(h).bindings.A.binding_id, h.relay.getBindingForSession('A').binding_id);
  assert.equal(readState(h).pending_binds.A, undefined);
  assert.equal(h.host.metrics.modelStarts, 0);
});

test('pending bind is never reused across session identity or another session', async (t) => {
  const { h, a } = await setupTwo();
  t.after(() => h.cleanup());
  const identityA = identityFor(h, 'A');
  h.relay.registerWorker(identityA, 'IDENTITY-CODE');
  h.relay.dropNextResponse('bind', 'after', 3);
  const first = await h.host.executeCommand('/relay bind IDENTITY-CODE', a.agent);
  assert.equal(first.result.kind, 'error');
  const pending = readState(h).pending_binds.A;
  assert.ok(pending !== undefined);
  const bindCount = h.relay.rawRequests.filter(r => r.method === 'bind').length;
  // B has no pending bind; same code targets A, so B gets a new request id and is refused.
  const b = h.host.agents.get('B');
  const wrongSession = await h.host.executeCommand('/relay bind IDENTITY-CODE', b);
  assert.equal(wrongSession.result.kind, 'error');
  const afterB = h.relay.rawRequests.filter(r => r.method === 'bind');
  assert.equal(afterB.length, bindCount + 1);
  assert.notEqual(afterB[afterB.length - 1].requestId, pending.request_id);
  assert.deepEqual(readState(h).pending_binds.A, pending);
  assert.equal(readState(h).pending_binds.B, undefined);
  assert.equal(readState(h).bindings.A, undefined);

  // Tampered pending identity is refused without reusing the request id.
  await h.plugin.dispose();
  const tampered = readState(h);
  tampered.pending_binds.A.session.host_id = 'OTHER-HOST';
  fs.writeFileSync(h.config.stateFile, JSON.stringify(tampered, null, 2));
  h.plugin = await h.host.loadPlugin(plugin, h.config);
  const requestsBefore = h.relay.rawRequests.filter(r => r.method === 'bind').length;
  const reopened = h.host.openSession('A');
  const identityMismatch = await h.host.executeCommand('/relay bind IDENTITY-CODE', reopened);
  assert.equal(identityMismatch.result.kind, 'error');
  assert.equal(h.relay.rawRequests.filter(r => r.method === 'bind').length, requestsBefore);
  assert.equal(h.relay.counters.bindCommits, 1);
  assert.equal(h.host.metrics.modelStarts, 0);
});
