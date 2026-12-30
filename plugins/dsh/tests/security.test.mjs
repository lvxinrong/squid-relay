import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import * as plugin from '../index.js';
import {
  bindSession,
  harness,
  hostRpc,
  HostRpcError,
  identityFor,
  readState,
  tempDir,
} from './helpers.mjs';
import { GatewayClient, GatewayTransportError } from '../lib/gateway-client.js';
import { encodeFrame } from '../lib/framing.js';

function rawFrame(parts) {
  const body = Buffer.concat(parts);
  const frame = Buffer.alloc(4 + body.length);
  frame.writeUInt32BE(body.length, 0);
  body.copy(frame, 4);
  return frame;
}

function sendRaw(socketPath, payload, options = {}) {
  return new Promise((resolve) => {
    const socket = net.createConnection({ path: socketPath });
    const chunks = [];
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resolve(Buffer.concat(chunks));
    };
    socket.on('connect', () => {
      socket.write(payload);
      if (options.end) socket.end();
    });
    socket.on('data', (chunk) => {
      chunks.push(chunk);
      const all = Buffer.concat(chunks);
      if (all.length >= 4) {
        const length = all.readUInt32BE(0);
        if (all.length >= 4 + length) done();
      }
    });
    socket.on('error', done);
    socket.on('close', done);
    setTimeout(() => { socket.destroy(); done(); }, options.timeoutMs ?? 300);
  });
}

test('host socket enforces permissions, strict frames, methods, and binding identity', async (t) => {
  const h = await harness(plugin);
  t.after(() => h.cleanup());
  h.host.createSession({ id: 'A', cwd: h.project });
  const bind = await bindSession(h, h.relay, 'A', 'CODE-SECURITY');
  assert.equal(bind.result.kind, 'success');
  const bindingId = readState(h).bindings.A.binding_id;
  assert.equal(fs.statSync(h.config.hostSocket).mode & 0o777, 0o600);
  assert.equal(fs.statSync(h.config.hostSocket + '.lease.json').mode & 0o777, 0o600);
  const lease = JSON.parse(fs.readFileSync(h.config.hostSocket + '.lease.json', 'utf8'));
  assert.equal(lease.status, 'running');
  assert.equal(lease.protocol, 1);
  const hello = await hostRpc(h.config.hostSocket, 'hello', {});
  assert.equal(hello.protocol, 1);
  assert.equal(hello.host_id, readState(h).host_id);

  // Malformed raw frames close the connection with no business action.
  for (const payload of [
    Buffer.from([0, 0, 0, 0]),
    Buffer.from([0x7f, 0xff, 0xff, 0xff]),
    Buffer.from([0, 0, 0, 100, 123, 34]),
    rawFrame([Buffer.from('{bad}')]),
  ]) {
    const reply = await sendRaw(h.config.hostSocket, payload, { end: true });
    assert.equal(reply.length, 0);
  }

  const request = (frame) => {
    const body = Buffer.from(JSON.stringify(frame));
    const frameBytes = Buffer.alloc(4 + body.length);
    frameBytes.writeUInt32BE(body.length, 0);
    body.copy(frameBytes, 4);
    return sendRaw(h.config.hostSocket, frameBytes);
  };
  const parseReply = (buffer) => {
    assert.ok(buffer.length >= 4);
    const length = buffer.readUInt32BE(0);
    assert.equal(buffer.length, 4 + length);
    return JSON.parse(buffer.subarray(4).toString('utf8'));
  };
  for (const frame of [
    { id: 'x1', method: 'hello', params: {}, extra: true },
    { id: 'x2', method: 'hello', params: { unexpected: 1 } },
    { id: 'x3', method: 'host.unknown', params: {} },
    { id: 'x4', method: 'dispatch', params: {}, extra: 1 },
  ]) {
    const reply = parseReply(await request(frame));
    assert.equal(reply.error.code, 'INVALID_REQUEST');
  }
  const wrongIdentity = identityFor(h, 'A');
  wrongIdentity.session_id = 'B';
  const forbidden = parseReply(await request({
    id: 'x5',
    method: 'verify',
    params: { binding_id: bindingId, session: wrongIdentity },
  }));
  assert.equal(forbidden.error.code, 'FORBIDDEN');
  await assert.rejects(
    hostRpc(h.config.hostSocket, 'inspect', { binding_id: bindingId, session: identityFor(h, 'A'), extra: 1 }),
    error => error instanceof HostRpcError && error.code === 'INVALID_REQUEST',
  );
  assert.equal(h.relay.counters.accept, 0);
});

test('gateway client rejects malformed Relay responses and never logs payloads', async (t) => {
  const dir = tempDir();
  const socketPath = path.join(dir, 'raw-gateway.sock');
  const responses = [
    Buffer.from([0, 0, 0, 0]),
    Buffer.alloc(4),
    Buffer.from('{"request_id":"Q","result":{},"extra":1}'),
    Buffer.from('{"request_id":"other","result":{}}'),
    Buffer.from('{"request_id":"Q","error":{"code":"NOPE","message":"x"}}'),
    Buffer.from('{"request_id":"Q","result":{},"error":{"code":"FORBIDDEN","message":"x"}}'),
    Buffer.from('{"request_id":"Q","result":{}}'),
  ];
  responses[1].writeUInt32BE(4 * 1024 * 1024, 0);
  let index = 0;
  const server = net.createServer((socket) => {
    socket.once('data', () => {
      const response = responses[Math.min(index++, responses.length - 1)];
      if (response.length >= 4 && response.readUInt32BE(0) === 4 * 1024 * 1024) {
        socket.write(response);
        socket.end();
        return;
      }
      const raw = response.toString('utf8');
      const body = Buffer.from(raw);
      const frame = Buffer.alloc(4 + body.length);
      frame.writeUInt32BE(body.length, 0);
      body.copy(frame, 4);
      socket.write(frame);
      socket.end();
    });
  });
  await new Promise((resolve) => server.listen(socketPath, resolve));
  t.after(() => new Promise(resolve => server.close(resolve)));
  const logs = [];
  const client = new GatewayClient({
    socketPath,
    maxFrameBytes: 1024 * 1024,
    timeoutMs: 500,
    retries: 0,
    retryDelayMs: 0,
    log: (fields) => logs.push(fields),
  });
  const identity = {
    terminal_type: 'dsh',
    host_id: 'H',
    project: '/tmp/project',
    session_id: 'A',
  };
  for (let i = 0; i < 6; i++) {
    await assert.rejects(client.call('accept', identity, {
      binding_id: 'B1',
      dispatch_id: 'D1',
    }, 'Q'), (error) => error instanceof GatewayTransportError);
  }
  const ok = await client.call('accept', identity, { binding_id: 'B1', dispatch_id: 'D1' }, 'Q');
  assert.deepEqual(ok, {});
  await assert.rejects(client.call('submit', identity, {}, 'Q'), /not allowed/);
  await assert.rejects(client.call('bind', identity, { session: identity }, 'Q'), /invalid bind payload/);
  assert.equal(JSON.stringify(logs).includes('CODE-SECRET'), false);
});
