import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { FrameDecoder, FrameError, encodeFrame, exactKeys, nonEmptyString } from '../lib/framing.js';

const SESSION_KEYS = ['terminal_type', 'host_id', 'project', 'session_id'];
const FAULT_TEXT = {
  INVALID_REQUEST: 'invalid request',
  FORBIDDEN: 'forbidden',
  CONFLICT: 'conflict',
  WORKER_BUSY: 'worker busy',
  UNAVAILABLE: 'unavailable',
  OUTCOME_UNKNOWN: 'outcome unknown',
  INTERNAL: 'internal error',
};
const PLUGIN_METHODS = new Set(['bind', 'accept', 'read', 'report']);

function validSession(session) {
  return exactKeys(session, SESSION_KEYS) && SESSION_KEYS.every(key => nonEmptyString(session[key]));
}

function sameSession(a, b) {
  return validSession(a) && validSession(b) && SESSION_KEYS.every(key => a[key] === b[key]);
}

function fingerprint(method, session, payload) {
  return JSON.stringify({ method, session, payload });
}

function clone(value) {
  return value === undefined ? undefined : structuredClone(value);
}

export class FakeRelay {
  constructor({ socketPath, hostSocket }) {
    this.socketPath = socketPath;
    this.hostSocket = hostSocket;
    this.hostCallCounter = 0;
    this.server = undefined;
    this.sockets = new Set();
    this.codes = new Map();
    this.bindings = new Map();
    this.sessionBindings = new Map();
    this.everRegistered = new Set();
    this.dispatches = new Map();
    this.requests = new Map();
    this.reports = [];
    this.rawRequests = [];
    this.counters = {
      bind: 0, accept: 0, read: 0, report: 0,
      bindCommits: 0, acceptCommits: 0,
      replays: 0, conflicts: 0,
      droppedBefore: 0, droppedAfter: 0,
    };
    this.faults = {
      drop: new Map(),
      error: new Map(),
    };
    this.bindingCounter = 0;
  }

  async start() {
    fs.mkdirSync(path.dirname(this.socketPath), { recursive: true, mode: 0o700 });
    try {
      const stat = fs.lstatSync(this.socketPath);
      if (stat.isSocket()) fs.unlinkSync(this.socketPath);
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
    const server = net.createServer((socket) => this.handleConnection(socket));
    this.server = server;
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(this.socketPath, () => {
        server.removeListener('error', reject);
        resolve();
      });
    });
    try { fs.chmodSync(this.socketPath, 0o600); } catch { /* best effort */ }
  }

  async close() {
    for (const socket of this.sockets) socket.destroy();
    this.sockets.clear();
    if (this.server !== undefined) {
      const server = this.server;
      this.server = undefined;
      await new Promise(resolve => server.close(() => resolve()));
    }
    try {
      const stat = fs.lstatSync(this.socketPath);
      if (stat.isSocket()) fs.unlinkSync(this.socketPath);
    } catch { /* ignore */ }
  }

  registerWorker(session, code, options = {}) {
    if (!validSession(session) || !nonEmptyString(code)) throw new Error('invalid worker registration');
    this.codes.set(code, {
      session: clone(session),
      expiresAt: options.expiresAt ?? (Date.now() + 60_000),
      revoked: options.revoked === true,
    });
  }

  getBindingForSession(sessionId) {
    const bindingId = this.sessionBindings.get(sessionId);
    return bindingId === undefined ? undefined : this.bindings.get(bindingId);
  }

  revokeBinding(bindingId) {
    const binding = this.bindings.get(bindingId);
    if (binding !== undefined) binding.active = false;
  }

  addDispatch(bindingId, dispatchId, spec = {}) {
    const binding = this.bindings.get(bindingId);
    if (binding === undefined) throw new Error('binding required');
    const key = bindingId + '\u0000' + dispatchId;
    this.dispatches.set(key, {
      binding_id: bindingId,
      dispatch_id: dispatchId,
      mode: spec.mode ?? (spec.previous_dispatch_id !== undefined ? 'resume' : 'dispatch'),
      previous_dispatch_id: spec.previous_dispatch_id,
      material: spec.material === undefined ? undefined : clone(spec.material),
      state: 'pending',
      acceptedResult: undefined,
    });
  }

  getDispatch(bindingId, dispatchId) {
    return this.dispatches.get(bindingId + '\u0000' + dispatchId);
  }

  setMaterial(bindingId, dispatchId, material) {
    const dispatch = this.getDispatch(bindingId, dispatchId);
    if (dispatch === undefined) throw new Error('dispatch required');
    dispatch.material = clone(material);
  }

  dropNextResponse(method, when = 'after', times = 1) {
    const current = this.faults.drop.get(method) ?? [];
    for (let index = 0; index < times; index++) current.push(when);
    this.faults.drop.set(method, current);
  }

  callHostVerify(bindingId, session) {
    if (!nonEmptyString(this.hostSocket)) return Promise.resolve({ ok: true });
    return new Promise((resolve) => {
      const id = 'relay-verify-' + (++this.hostCallCounter);
      const socket = net.createConnection({ path: this.hostSocket });
      const decoder = new FrameDecoder(1024 * 1024);
      let settled = false;
      const timer = setTimeout(() => finish({ ok: false, code: 'UNAVAILABLE' }), 1500);
      const finish = (value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        socket.destroy();
        resolve(value);
      };
      socket.once('connect', () => {
        try {
          socket.write(encodeFrame({ id, method: 'verify', params: { binding_id: bindingId, session } }, 1024 * 1024));
        } catch {
          finish({ ok: false, code: 'UNAVAILABLE' });
        }
      });
      socket.on('data', (chunk) => {
        let frames;
        try {
          frames = decoder.push(chunk);
        } catch {
          finish({ ok: false, code: 'UNAVAILABLE' });
          return;
        }
        if (frames.length === 0) return;
        const frame = frames[0];
        if (frame.id !== id) {
          finish({ ok: false, code: 'UNAVAILABLE' });
          return;
        }
        if (frame.error !== undefined) {
          finish({ ok: false, code: nonEmptyString(frame.error.code) ? frame.error.code : 'FORBIDDEN' });
          return;
        }
        finish({ ok: true });
      });
      socket.once('error', () => finish({ ok: false, code: 'UNAVAILABLE' }));
      socket.once('close', () => finish({ ok: false, code: 'UNAVAILABLE' }));
    });
  }

  forceError(method, code = 'UNAVAILABLE', times = 1) {
    const current = this.faults.error.get(method) ?? [];
    for (let index = 0; index < times; index++) current.push(code);
    this.faults.error.set(method, current);
  }

  handleConnection(socket) {
    this.sockets.add(socket);
    const decoder = new FrameDecoder(1024 * 1024);
    socket.on('data', (chunk) => {
      let frames;
      try {
        frames = decoder.push(chunk);
      } catch {
        socket.destroy();
        return;
      }
      for (const frame of frames) {
        void this.handleFrame(socket, frame).catch(() => socket.destroy());
      }
    });
    socket.on('error', () => {});
    socket.on('close', () => { this.sockets.delete(socket); });
  }

  send(socket, value) {
    if (socket.destroyed) return;
    try { socket.write(encodeFrame(value, 1024 * 1024)); } catch { socket.destroy(); }
  }

  error(id, code) {
    return { request_id: id, error: { code, message: FAULT_TEXT[code] ?? FAULT_TEXT.INTERNAL } };
  }

  result(id, result) {
    return { request_id: id, result };
  }

  async handleFrame(socket, frame) {
    if (!exactKeys(frame, ['session', 'request']) || !validSession(frame.session)) {
      socket.destroy();
      return;
    }
    const request = frame.request;
    if (!exactKeys(request, ['request_id', 'method', 'payload']) || !nonEmptyString(request.request_id)
      || !nonEmptyString(request.method) || request.payload === null || typeof request.payload !== 'object'
      || Array.isArray(request.payload) || !PLUGIN_METHODS.has(request.method)) {
      const id = nonEmptyString(request?.request_id) ? request.request_id : undefined;
      if (id === undefined) socket.destroy();
      else this.send(socket, this.error(id, 'INVALID_REQUEST'));
      return;
    }
    const method = request.method;
    const requestId = request.request_id;
    const session = frame.session;
    const payload = request.payload;
    this.rawRequests.push({ method, requestId, session: clone(session), payload: clone(payload) });
    if (this.faults.drop.has(method)) {
      const queue = this.faults.drop.get(method);
      const when = queue.shift();
      if (when === 'before') {
        this.counters.droppedBefore++;
        socket.destroy();
        return;
      }
      if (when === 'after') {
        this.counters.droppedAfter++;
        await this.process(method, session, payload, requestId);
        socket.destroy();
        return;
      }
      queue.unshift(when);
    }
    if (this.faults.error.has(method)) {
      const queue = this.faults.error.get(method);
      const code = queue.shift();
      if (code !== undefined) {
        this.send(socket, this.error(requestId, code));
        return;
      }
    }
    const outcome = await this.process(method, session, payload, requestId);
    if (outcome.idempotent) this.send(socket, outcome.response);
    else this.send(socket, outcome.response);
  }

  async process(method, session, payload, requestId) {
    this.counters[method]++;
    const fp = fingerprint(method, session, payload);
    const existing = this.requests.get(requestId);
    if (existing !== undefined) {
      if (existing.fingerprint !== fp) {
        this.counters.conflicts++;
        return { response: this.error(requestId, 'CONFLICT') };
      }
      this.counters.replays++;
      return { response: existing.response, idempotent: true };
    }
    let response;
    try {
      const value = await this.handleMethod(method, session, payload);
      if (value.error !== undefined) response = this.error(requestId, value.error);
      else response = this.result(requestId, value.result);
    } catch {
      response = this.error(requestId, 'INTERNAL');
    }
    this.requests.set(requestId, { fingerprint: fp, response: clone(response) });
    return { response };
  }

  async handleMethod(method, session, payload) {
    if (method === 'bind') return this.handleBind(session, payload);
    if (method === 'accept') return this.handleAccept(session, payload);
    if (method === 'read') return this.handleRead(session, payload);
    if (method === 'report') return this.handleReport(session, payload);
    return { error: 'INVALID_REQUEST' };
  }

  async handleBind(session, payload) {
    if (!exactKeys(payload, ['session', 'code']) || !validSession(payload.session)
      || !sameSession(payload.session, session) || !nonEmptyString(payload.code)) {
      return { error: 'INVALID_REQUEST' };
    }
    const codeRecord = this.codes.get(payload.code);
    if (codeRecord === undefined || codeRecord.revoked || codeRecord.expiresAt <= Date.now()
      || !sameSession(codeRecord.session, session)) {
      return { error: 'FORBIDDEN' };
    }
    const sessionKey = session.session_id;
    if (this.everRegistered.has(sessionKey)) return { error: 'FORBIDDEN' };
    const candidateId = 'B' + (this.bindingCounter + 1);
    const verified = await this.callHostVerify(candidateId, session);
    if (!verified.ok) {
      return { error: FAULT_TEXT[verified.code] !== undefined ? verified.code : 'FORBIDDEN' };
    }
    this.codes.delete(payload.code);
    this.everRegistered.add(sessionKey);
    this.bindingCounter++;
    const bindingId = candidateId;
    const binding = {
      binding_id: bindingId,
      session: clone(session),
      role: 'worker',
      active: true,
    };
    this.bindings.set(bindingId, binding);
    this.sessionBindings.set(sessionKey, bindingId);
    this.counters.bindCommits++;
    return { result: { binding_id: bindingId, session: clone(session) } };
  }

  handleAccept(session, payload) {
    if (!exactKeys(payload, ['binding_id', 'dispatch_id']) || !nonEmptyString(payload.binding_id)
      || !nonEmptyString(payload.dispatch_id)) {
      return { error: 'INVALID_REQUEST' };
    }
    const binding = this.bindings.get(payload.binding_id);
    if (binding === undefined || !binding.active) return { error: 'FORBIDDEN' };
    if (!sameSession(binding.session, session)) return { error: 'FORBIDDEN' };
    const dispatch = this.getDispatch(payload.binding_id, payload.dispatch_id);
    if (dispatch === undefined) return { error: 'FORBIDDEN' };
    if (dispatch.state !== 'pending') {
      this.counters.conflicts++;
      return { error: 'CONFLICT' };
    }
    if (dispatch.mode === 'resume') {
      if (dispatch.previous_dispatch_id === undefined) return { error: 'INVALID_REQUEST' };
      dispatch.state = 'accepted';
      dispatch.acceptedResult = {
        binding_id: payload.binding_id,
        dispatch_id: payload.dispatch_id,
        resume: true,
      };
    } else {
      if (dispatch.material === undefined) return { error: 'INVALID_REQUEST' };
      dispatch.state = 'accepted';
      dispatch.acceptedResult = {
        binding_id: payload.binding_id,
        dispatch_id: payload.dispatch_id,
        resume: false,
        material: clone(dispatch.material),
      };
    }
    this.counters.acceptCommits++;
    return { result: clone(dispatch.acceptedResult) };
  }

  handleRead(session, payload) {
    if (!exactKeys(payload, ['binding_id', 'dispatch_id', 'task_id', 'round_id', 'version'])
      || !nonEmptyString(payload.binding_id) || !nonEmptyString(payload.dispatch_id)
      || !nonEmptyString(payload.task_id) || !nonEmptyString(payload.round_id)
      || !nonEmptyString(payload.version)) {
      return { error: 'INVALID_REQUEST' };
    }
    const binding = this.bindings.get(payload.binding_id);
    if (binding === undefined || !binding.active || !sameSession(binding.session, session)) {
      return { error: 'FORBIDDEN' };
    }
    const dispatch = this.getDispatch(payload.binding_id, payload.dispatch_id);
    if (dispatch === undefined || dispatch.material === undefined) return { error: 'FORBIDDEN' };
    const material = dispatch.material;
    if (material.task_id !== payload.task_id || material.round_id !== payload.round_id
      || material.version !== payload.version) {
      return { error: 'CONFLICT' };
    }
    return { result: clone(material) };
  }

  handleReport(session, payload) {
    if (!exactKeys(payload, ['binding_id', 'dispatch_id', 'kind'])
      || !nonEmptyString(payload.binding_id) || !nonEmptyString(payload.dispatch_id)
      || (payload.kind !== 'accept_blocked' && payload.kind !== 'injection_blocked')) {
      return { error: 'INVALID_REQUEST' };
    }
    const binding = this.bindings.get(payload.binding_id);
    if (binding === undefined || !sameSession(binding.session, session)) return { error: 'FORBIDDEN' };
    if (this.getDispatch(payload.binding_id, payload.dispatch_id) === undefined) {
      return { error: 'FORBIDDEN' };
    }
    this.reports.push({
      binding_id: payload.binding_id,
      dispatch_id: payload.dispatch_id,
      kind: payload.kind,
    });
    return { result: {} };
  }
}
