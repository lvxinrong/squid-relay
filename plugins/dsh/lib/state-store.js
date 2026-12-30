import fs from 'node:fs';
import path from 'node:path';
import { randomBytes } from 'node:crypto';
import { exactKeys, nonEmptyString } from './framing.js';
import { PLUGIN_VERSION } from './config.js';
import { deriveHostId } from './identity.js';

const SESSION_KEYS = ['terminal_type', 'host_id', 'project', 'session_id'];
const PENDING_BIND_KEYS = ['request_id', 'code_hash', 'session', 'created_at', 'updated_at'];

function atomicWriteJson(file, value) {
  const text = JSON.stringify(value, null, 2) + '\n';
  const tmp = file + '.tmp-' + process.pid + '-' + randomBytes(6).toString('hex');
  let fd;
  try {
    fd = fs.openSync(tmp, 'wx', 0o600);
    fs.writeFileSync(fd, text, 'utf8');
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(tmp, file);
    try {
      const dirFd = fs.openSync(path.dirname(file), 'r');
      try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
    } catch {
      // The rename is atomic; a directory fsync failure on an unusual filesystem is not a state loss.
    }
  } catch (error) {
    if (fd !== undefined) {
      try { fs.closeSync(fd); } catch { /* ignore */ }
    }
    try { fs.unlinkSync(tmp); } catch { /* ignore */ }
    throw error;
  }
}

function ensurePrivateDir(dir) {
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  try { fs.chmodSync(dir, 0o700); } catch { /* best effort for existing directories */ }
}

function validSession(session) {
  if (!exactKeys(session, SESSION_KEYS)) return false;
  return SESSION_KEYS.every(key => nonEmptyString(session[key]));
}

function validateState(data) {
  if (data === null || typeof data !== 'object' || Array.isArray(data)) throw new Error('state root must be an object');
  if (data.schema !== 1) throw new Error('unsupported state schema');
  if (!nonEmptyString(data.host_id)) throw new Error('state host_id is missing');
  if (data.bindings === null || typeof data.bindings !== 'object' || Array.isArray(data.bindings)) {
    throw new Error('state bindings is invalid');
  }
  if (data.dispatches === null || typeof data.dispatches !== 'object' || Array.isArray(data.dispatches)) {
    throw new Error('state dispatches is invalid');
  }
  if (data.pending_binds !== undefined) {
    if (data.pending_binds === null || typeof data.pending_binds !== 'object' || Array.isArray(data.pending_binds)) {
      throw new Error('state pending_binds is invalid');
    }
    for (const [sessionId, pending] of Object.entries(data.pending_binds)) {
      if (!nonEmptyString(sessionId) || !exactKeys(pending, PENDING_BIND_KEYS)
        || !nonEmptyString(pending.request_id) || typeof pending.code_hash !== 'string'
        || !/^[0-9a-f]{64}$/.test(pending.code_hash) || !validSession(pending.session)
        || pending.session.session_id !== sessionId
        || typeof pending.created_at !== 'number' || typeof pending.updated_at !== 'number') {
        throw new Error('state pending bind entry is invalid');
      }
    }
  }
  for (const [sessionId, binding] of Object.entries(data.bindings)) {
    if (!nonEmptyString(sessionId) || binding === null || typeof binding !== 'object' || Array.isArray(binding)) {
      throw new Error('state binding entry is invalid');
    }
    if (!nonEmptyString(binding.binding_id) || !validSession(binding.session) || binding.session.session_id !== sessionId) {
      throw new Error('state binding identity is invalid');
    }
  }
  for (const [bindingId, byDispatch] of Object.entries(data.dispatches)) {
    if (!nonEmptyString(bindingId) || byDispatch === null || typeof byDispatch !== 'object' || Array.isArray(byDispatch)) {
      throw new Error('state dispatch table is invalid');
    }
    for (const [dispatchId, record] of Object.entries(byDispatch)) {
      if (!nonEmptyString(dispatchId) || record === null || typeof record !== 'object' || Array.isArray(record)) {
        throw new Error('state dispatch entry is invalid');
      }
      if (record.binding_id !== bindingId || record.dispatch_id !== dispatchId || !nonEmptyString(record.prompt_id)
        || !nonEmptyString(record.session_id) || (record.mode !== 'dispatch' && record.mode !== 'resume')
        || !nonEmptyString(record.status)) {
        throw new Error('state dispatch identity is invalid');
      }
    }
  }
}

export class StateStore {
  constructor(stateDir, stateFile, expectedHostId = deriveHostId()) {
    this.stateDir = stateDir;
    this.stateFile = stateFile;
    this.expectedHostId = expectedHostId;
    ensurePrivateDir(stateDir);
    if (fs.existsSync(stateFile)) {
      let parsed;
      try {
        parsed = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
      } catch {
        throw new Error('state file is not valid JSON; refusing to reset Relay worker state');
      }
      validateState(parsed);
      if (parsed.pending_binds === undefined) parsed.pending_binds = {};
      if (parsed.host_id !== expectedHostId) {
        throw new Error('state host_id does not match this DSH host; refusing to reuse foreign state');
      }
      this.data = parsed;
      try { fs.chmodSync(stateFile, 0o600); } catch { /* best effort */ }
    } else {
      this.data = {
        schema: 1,
        plugin_version: PLUGIN_VERSION,
        host_id: expectedHostId,
        bindings: {},
        dispatches: {},
        pending_binds: {},
      };
      this.save();
    }
  }

  save() {
    atomicWriteJson(this.stateFile, this.data);
  }

  mutate(operation) {
    const snapshot = structuredClone(this.data);
    try {
      const result = operation(this.data);
      this.save();
      return result;
    } catch (error) {
      this.data = snapshot;
      throw error;
    }
  }

  hostId() {
    return this.data.host_id;
  }

  getBindingBySessionId(sessionId) {
    const binding = this.data.bindings[sessionId];
    return binding === undefined ? undefined : structuredClone(binding);
  }

  getBindingByBindingId(bindingId) {
    for (const binding of Object.values(this.data.bindings)) {
      if (binding.binding_id === bindingId) return structuredClone(binding);
    }
    return undefined;
  }

  putBinding(session, bindingId, now = Date.now()) {
    if (!validSession(session) || !nonEmptyString(bindingId)) throw new Error('invalid binding');
    return this.mutate((data) => {
      const existing = data.bindings[session.session_id];
      if (existing !== undefined) {
        if (existing.binding_id === bindingId && validSession(existing.session)
          && SESSION_KEYS.every(key => existing.session[key] === session[key])) {
          return { created: false, binding: structuredClone(existing) };
        }
        throw new Error('session already has a different binding');
      }
      const record = {
        binding_id: bindingId,
        session: {
          terminal_type: session.terminal_type,
          host_id: session.host_id,
          project: session.project,
          session_id: session.session_id,
        },
        bound_at: now,
      };
      data.bindings[session.session_id] = record;
      return { created: true, binding: structuredClone(record) };
    });
  }

  getPendingBind(sessionId) {
    const pending = this.data.pending_binds[sessionId];
    return pending === undefined ? undefined : structuredClone(pending);
  }

  putPendingBind(sessionId, pending) {
    if (!nonEmptyString(sessionId) || !exactKeys(pending, PENDING_BIND_KEYS)
      || !nonEmptyString(pending.request_id) || typeof pending.code_hash !== 'string'
      || !/^[0-9a-f]{64}$/.test(pending.code_hash) || !validSession(pending.session)
      || pending.session.session_id !== sessionId
      || typeof pending.created_at !== 'number' || typeof pending.updated_at !== 'number') {
      throw new Error('invalid pending bind');
    }
    return this.mutate((data) => {
      data.pending_binds[sessionId] = structuredClone(pending);
      return structuredClone(pending);
    });
  }

  clearPendingBind(sessionId, requestId) {
    return this.mutate((data) => {
      const pending = data.pending_binds[sessionId];
      if (pending === undefined) return false;
      if (requestId !== undefined && pending.request_id !== requestId) return false;
      delete data.pending_binds[sessionId];
      return true;
    });
  }

  commitBinding(session, bindingId, now = Date.now()) {
    if (!validSession(session) || !nonEmptyString(bindingId)) throw new Error('invalid binding');
    return this.mutate((data) => {
      const existing = data.bindings[session.session_id];
      if (existing !== undefined) {
        if (existing.binding_id === bindingId && validSession(existing.session)
          && SESSION_KEYS.every(key => existing.session[key] === session[key])) {
          delete data.pending_binds[session.session_id];
          return { created: false, binding: structuredClone(existing) };
        }
        throw new Error('session already has a different binding');
      }
      const record = {
        binding_id: bindingId,
        session: {
          terminal_type: session.terminal_type,
          host_id: session.host_id,
          project: session.project,
          session_id: session.session_id,
        },
        bound_at: now,
      };
      data.bindings[session.session_id] = record;
      delete data.pending_binds[session.session_id];
      return { created: true, binding: structuredClone(record) };
    });
  }

  getDispatch(bindingId, dispatchId) {
    const record = this.data.dispatches[bindingId]?.[dispatchId];
    return record === undefined ? undefined : structuredClone(record);
  }

  createDispatch(record) {
    return this.mutate((data) => {
      const table = data.dispatches[record.binding_id] ?? (data.dispatches[record.binding_id] = {});
      if (table[record.dispatch_id] !== undefined) throw new Error('dispatch already recorded');
      table[record.dispatch_id] = structuredClone(record);
      return structuredClone(record);
    });
  }

  updateDispatch(bindingId, dispatchId, patch) {
    return this.mutate((data) => {
      const record = data.dispatches[bindingId]?.[dispatchId];
      if (record === undefined) throw new Error('dispatch record missing');
      Object.assign(record, structuredClone(patch), { updated_at: patch.updated_at ?? Date.now() });
      return structuredClone(record);
    });
  }

  claimDispatch(bindingId, dispatchId, acceptRequestId, now = Date.now()) {
    return this.mutate((data) => {
      const record = data.dispatches[bindingId]?.[dispatchId];
      if (record === undefined) throw new Error('dispatch record missing');
      if (record.status !== 'offered' || nonEmptyString(record.accept_request_id)) {
        throw new Error('dispatch already claimed');
      }
      record.status = 'claimed';
      record.accept_request_id = acceptRequestId;
      record.updated_at = now;
      return structuredClone(record);
    });
  }

  addReport(bindingId, dispatchId, kind, requestId, now = Date.now()) {
    return this.mutate((data) => {
      const record = data.dispatches[bindingId]?.[dispatchId];
      if (record === undefined) throw new Error('dispatch record missing');
      const reports = record.reports ?? (record.reports = {});
      const existing = reports[kind];
      if (existing !== undefined) {
        if (existing.request_id !== requestId) throw new Error('report request id conflict');
        return structuredClone(existing);
      }
      reports[kind] = {
        request_id: requestId,
        state: 'pending',
        created_at: now,
        updated_at: now,
      };
      record.updated_at = now;
      return structuredClone(reports[kind]);
    });
  }

  markReport(bindingId, dispatchId, kind, state, now = Date.now()) {
    return this.mutate((data) => {
      const report = data.dispatches[bindingId]?.[dispatchId]?.reports?.[kind];
      if (report === undefined) throw new Error('report record missing');
      if (report.state === 'pending' || report.state === state) {
        report.state = state;
        report.updated_at = now;
      }
      return structuredClone(report);
    });
  }

  pendingReports() {
    const pending = [];
    for (const [bindingId, table] of Object.entries(this.data.dispatches)) {
      for (const [dispatchId, record] of Object.entries(table)) {
        if (record.reports === undefined) continue;
        for (const [kind, report] of Object.entries(record.reports)) {
          if (report.state === 'pending') {
            pending.push({
              bindingId,
              dispatchId,
              kind,
              requestId: report.request_id,
              sessionId: record.session_id,
            });
          }
        }
      }
    }
    return pending;
  }
}
