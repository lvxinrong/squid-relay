import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { FrameDecoder, encodeFrame } from '../lib/framing.js';
import { FakeHost } from './fake-host.mjs';
import { FakeRelay } from './fake-relay.mjs';

export const DSH_TERMINAL = 'dsh';

export class HostRpcError extends Error {
  constructor(code) {
    super(code);
    this.name = 'HostRpcError';
    this.code = code;
  }
}

export function tempDir(prefix = 'squid-relay-dsh-') {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

export function canonicalProject(dir) {
  return fs.realpathSync.native(dir);
}

export async function hostRpc(socketPath, method, params, options = {}) {
  const timeoutMs = options.timeoutMs ?? 3000;
  return new Promise((resolve, reject) => {
    const id = 'rpc-' + Math.random().toString(36).slice(2);
    const socket = net.createConnection({ path: socketPath });
    const decoder = new FrameDecoder(options.maxFrameBytes ?? 1024 * 1024);
    let settled = false;
    let timer;
    const finish = (error, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      if (error) reject(error);
      else resolve(value);
    };
    timer = setTimeout(() => finish(new Error('host rpc timeout')), timeoutMs);
    socket.once('connect', () => {
      socket.write(encodeFrame({ id, method, params }, options.maxFrameBytes ?? 1024 * 1024));
    });
    socket.on('data', (chunk) => {
      let frames;
      try { frames = decoder.push(chunk); } catch (error) { finish(error); return; }
      if (frames.length === 0) return;
      const frame = frames[0];
      if (frame.id !== id) { finish(new Error('host rpc id mismatch')); return; }
      if (frame.error !== undefined) { finish(new HostRpcError(frame.error.code)); return; }
      finish(undefined, frame.result);
    });
    socket.once('error', (error) => finish(error));
    socket.once('close', () => finish(new Error('host rpc closed')));
  });
}

export function readState(harness) {
  return JSON.parse(fs.readFileSync(harness.config.stateFile, 'utf8'));
}

export function identityFor(harness, sessionId) {
  const state = readState(harness);
  const record = harness.host.loadSessionRecord(sessionId);
  return {
    terminal_type: DSH_TERMINAL,
    host_id: state.host_id,
    project: canonicalProject(record.header.cwd),
    session_id: sessionId,
  };
}

export async function bindSession(harness, relay, sessionId, code, options = {}) {
  const identity = identityFor(harness, sessionId);
  relay.registerWorker(identity, code, options.codeOptions);
  const agent = harness.host.agents.get(sessionId);
  return harness.host.executeCommand('/relay bind ' + code, agent);
}

export async function hostDispatch(harness, bindingId, sessionId, dispatchId, mode = 'dispatch', previous) {
  const session = identityFor(harness, sessionId);
  if (mode === 'resume') {
    return hostRpc(harness.config.hostSocket, 'resume', {
      binding_id: bindingId,
      session,
      dispatch_id: dispatchId,
      previous_dispatch_id: previous,
    });
  }
  return hostRpc(harness.config.hostSocket, 'dispatch', {
    binding_id: bindingId,
    session,
    dispatch_id: dispatchId,
    mode: 'dispatch',
  });
}

export async function harness(pluginModule, options = {}) {
  const dir = tempDir();
  const project = path.join(dir, 'project');
  fs.mkdirSync(project, { recursive: true });
  const hostDir = path.join(dir, 'host');
  const relaySocket = path.join(dir, 'plugin.sock');
  const hostSocket = path.join(dir, 'host.sock');
  const stateDir = path.join(dir, 'state');
  let host = new FakeHost({ dir: hostDir, model: options.model });
  const relay = new FakeRelay({ socketPath: relaySocket, hostSocket });
  await relay.start();
  const config = {
    pluginSocket: relaySocket,
    hostSocket,
    stateDir,
    stateFile: path.join(stateDir, 'state.json'),
    maxFrameBytes: 1024 * 1024,
    gatewayTimeoutMs: 2000,
    gatewayRetries: 2,
    retryDelayMs: 10,
    pollIntervalMs: 30,
    ...options.config,
  };
  let plugin = await host.loadPlugin(pluginModule, config);
  const result = {
    dir,
    project,
    hostDir,
    host,
    relay,
    config,
    get plugin() { return plugin; },
    set plugin(value) { plugin = value; },
    async reloadHost({ holdDrivers = false, model } = {}) {
      await result.plugin.dispose();
      result.host.crashed = true;
      await result.host.close();
      if (model !== undefined) options.model = model;
      const nextHost = new FakeHost({ dir: hostDir, model: options.model });
      nextHost.holdDrivers = holdDrivers;
      const nextPlugin = await nextHost.loadPlugin(pluginModule, config);
      host = nextHost;
      result.host = nextHost;
      result.plugin = nextPlugin;
      return nextHost;
    },
    async cleanup() {
      try { await result.plugin.dispose(); } catch { /* ignore */ }
      try { await result.host.close(); } catch { /* ignore */ }
      try { await relay.close(); } catch { /* ignore */ }
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
  return result;
}
