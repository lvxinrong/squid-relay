import path from 'node:path';
import fs from 'node:fs';
import { createHash, randomUUID } from 'node:crypto';
import {
  PLUGIN_NAME,
  PLUGIN_VERSION,
  PROTOCOL_VERSION,
  resolveConfig,
} from './config.js';
import { exactKeys, nonEmptyString } from './framing.js';
import { StateStore } from './state-store.js';
import {
  sameSession,
  sessionIdentity,
  validSessionIdentity,
} from './identity.js';
import {
  GatewayClient,
  GatewayFault,
  GatewayTransportError,
} from './gateway-client.js';
import { HostRpcError, HostRpcServer } from './host-socket.js';
import {
  MODE_DISPATCH,
  MODE_RESUME,
  RESUME_CONTINUATION_TEXT,
  buildModelMessage,
  buildSignalMessage,
  isRelayMessage,
  parseSignal,
  validateAcceptance,
} from './signal.js';
import {
  analyzeDelivery,
  findTraceFromEvents,
} from './evidence.js';

const SESSION_KEYS = ['terminal_type', 'host_id', 'project', 'session_id'];
const SAFE_LOG_KEYS = new Set([
  'event', 'op', 'result', 'error_code', 'binding_id', 'dispatch_id',
  'session_id', 'request_id', 'attempt', 'elapsed_ms', 'mode', 'count',
]);
const REPORT_KINDS = ['accept_blocked', 'injection_blocked'];
const ACTIVE_HOST_SOCKETS = new Set();

function stableId(prefix, parts) {
  const hash = createHash('sha256');
  for (const part of parts) {
    const text = String(part);
    hash.update(String(Buffer.byteLength(text, 'utf8')));
    hash.update(':');
    hash.update(text);
    hash.update(';');
  }
  return prefix + '-' + hash.digest('hex').slice(0, 32);
}

function hashBindCode(code) {
  return createHash('sha256')
    .update('squid-relay-dsh-bind-code\u0000')
    .update(code)
    .digest('hex');
}

const DEFINITIVE_BIND_FAULTS = new Set(['INVALID_REQUEST', 'FORBIDDEN', 'CONFLICT', 'WORKER_BUSY']);

function safeDispose(target) {
  try {
    if (target === null || target === undefined) return;
    if (typeof target === 'function') target();
    else if (typeof target[Symbol.dispose] === 'function') target[Symbol.dispose]();
    else if (typeof target.dispose === 'function') target.dispose();
  } catch {
    // Cleanup is idempotent and must not mask the original failure.
  }
}

function sessionFromParams(params) {
  if (!exactKeys(params, ['binding_id', 'session'])) throw new HostRpcError('INVALID_REQUEST');
  if (!nonEmptyString(params.binding_id) || !validSessionIdentity(params.session)) {
    throw new HostRpcError('INVALID_REQUEST');
  }
  if (params.session.terminal_type !== 'dsh') throw new HostRpcError('FORBIDDEN');
  if (!path.isAbsolute(params.session.project)) throw new HostRpcError('INVALID_REQUEST');
  return { bindingId: params.binding_id, session: params.session };
}

function eventFromParams(params) {
  if (!exactKeys(params, ['binding_id', 'session', 'dispatch_id'])) throw new HostRpcError('INVALID_REQUEST');
  if (!nonEmptyString(params.binding_id) || !nonEmptyString(params.dispatch_id)
    || !validSessionIdentity(params.session)) {
    throw new HostRpcError('INVALID_REQUEST');
  }
  if (params.session.terminal_type !== 'dsh') throw new HostRpcError('FORBIDDEN');
  if (!path.isAbsolute(params.session.project)) throw new HostRpcError('INVALID_REQUEST');
  return { bindingId: params.binding_id, dispatchId: params.dispatch_id, session: params.session };
}

export class RelayService {
  constructor(ctx, rawConfig) {
    this.ctx = ctx;
    this.config = resolveConfig(rawConfig ?? {});
    this.logger = this.resolveLogger();
    this.state = new StateStore(this.config.stateDir, this.config.stateFile);
    this.instanceId = randomUUID();
    this.startedAt = Date.now();
    this.lifetime = new AbortController();
    this.disposers = [];
    this.stopped = false;
    this.pauseSets = new Map();
    this.activeBindAuth = new Map();
    this.reportTimer = undefined;
    this.flushingReports = false;
    this.reportDirty = false;
    this.gateway = new GatewayClient({
      socketPath: this.config.pluginSocket,
      maxFrameBytes: this.config.maxFrameBytes,
      timeoutMs: this.config.gatewayTimeoutMs,
      retries: this.config.gatewayRetries,
      retryDelayMs: this.config.retryDelayMs,
      lifetimeSignal: this.lifetime.signal,
      log: (fields) => this.log(fields),
    });
    this.hostServer = new HostRpcServer({
      socketPath: this.config.hostSocket,
      leasePath: this.config.leasePath,
      maxFrameBytes: this.config.maxFrameBytes,
      info: {
        protocol: PROTOCOL_VERSION,
        host_id: this.state.hostId(),
        instance_id: this.instanceId,
        version: PLUGIN_VERSION,
        started_at: this.startedAt,
      },
      handlers: this.hostHandlers(),
      log: (fields) => this.log(fields),
    });
  }

  resolveLogger() {
    const candidate = this.ctx.get?.('logger') ?? this.ctx.logger;
    if (candidate !== null && typeof candidate === 'object') {
      const info = typeof candidate.info === 'function' ? candidate.info.bind(candidate) : undefined;
      const warn = typeof candidate.warn === 'function' ? candidate.warn.bind(candidate) : undefined;
      return { info: info ?? (warn ?? (() => {})), warn: warn ?? (info ?? (() => {})) };
    }
    return {
      info: (line) => { console.info(line); },
      warn: (line) => { console.warn(line); },
    };
  }

  log(fields) {
    const clean = { component: PLUGIN_NAME, version: PLUGIN_VERSION };
    if (fields !== null && typeof fields === 'object') {
      for (const [key, value] of Object.entries(fields)) {
        if (!SAFE_LOG_KEYS.has(key)) continue;
        if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
          clean[key] = typeof value === 'string' ? value.slice(0, 160) : value;
        }
      }
    }
    let line;
    try { line = JSON.stringify(clean); } catch { line = '{"component":"squid-relay-dsh"}'; }
    try {
      if (clean.result === 'error' || clean.result === 'transport_error' || clean.result === 'rejected') {
        this.logger.warn(line);
      } else {
        this.logger.info(line);
      }
    } catch {
      // Logging must never break protocol handling.
    }
  }

  own(disposer) {
    if (typeof disposer === 'function') this.disposers.push(disposer);
    else if (disposer !== null && typeof disposer === 'object' && typeof disposer.dispose === 'function') {
      this.disposers.push(() => disposer.dispose());
    }
  }

  async start() {
    if (ACTIVE_HOST_SOCKETS.has(this.config.hostSocket)) {
      throw new Error('a squid-relay-dsh instance is already active for this host socket');
    }
    ACTIVE_HOST_SOCKETS.add(this.config.hostSocket);
    try {
      await this.hostServer.start();
    } catch (error) {
      ACTIVE_HOST_SOCKETS.delete(this.config.hostSocket);
      throw error;
    }
    try {
      this.own(this.ctx.on('agent/pre-step', (payload, next) => this.handlePreStep(payload, next)));
      this.own(this.ctx.on('agent/paused', (payload) => this.handlePaused(payload)));
      this.own(this.ctx.on('agent/resumed', (payload) => this.handleResumed(payload)));
      this.own(this.ctx.on('agent/disposed', (payload) => {
        const id = payload?.agent?.id;
        if (id !== undefined) this.pauseSets.delete(id);
      }));
      const commands = this.ctx.get?.('commands') ?? this.ctx.commands;
      if (commands !== undefined && typeof commands.register === 'function') {
        this.own(commands.register({
          name: 'relay',
          description: 'Bind this DSH session to Squid Relay with a one-time code',
          input: { hint: 'bind <one-time-code>' },
          recordInput: false,
          handler: (invocation) => this.handleCommand(invocation),
        }));
      }
    } catch (error) {
      ACTIVE_HOST_SOCKETS.delete(this.config.hostSocket);
      await this.stop().catch(() => {});
      throw error;
    }
    this.reportTimer = setInterval(() => {
      void this.flushPendingReports().catch(() => {});
    }, this.config.pollIntervalMs);
    this.reportTimer.unref?.();
    this.log({ event: 'plugin', op: 'start', result: 'ok' });
    void this.flushPendingReports().catch(() => {});
  }

  async stop() {
    if (this.stopped) return;
    this.stopped = true;
    ACTIVE_HOST_SOCKETS.delete(this.config.hostSocket);
    if (this.reportTimer !== undefined) {
      clearInterval(this.reportTimer);
      this.reportTimer = undefined;
    }
    this.lifetime.abort();
    const disposers = this.disposers.splice(0).reverse();
    for (const disposer of disposers) safeDispose(disposer);
    try {
      await this.hostServer.close();
    } catch {
      this.log({ event: 'plugin', op: 'stop', result: 'error', error_code: 'HOST_CLOSE' });
    }
    this.log({ event: 'plugin', op: 'stop', result: 'ok' });
  }

  handlePaused(payload) {
    const id = payload?.agent?.id;
    const pauseId = payload?.id;
    if (!nonEmptyString(id) || !nonEmptyString(pauseId)) return;
    let set = this.pauseSets.get(id);
    if (set === undefined) {
      set = new Set();
      this.pauseSets.set(id, set);
    }
    set.add(pauseId);
  }

  handleResumed(payload) {
    const id = payload?.agent?.id;
    const pauseId = payload?.id;
    if (!nonEmptyString(id) || !nonEmptyString(pauseId)) return;
    const set = this.pauseSets.get(id);
    if (set === undefined) return;
    set.delete(pauseId);
    if (set.size === 0) this.pauseSets.delete(id);
  }

  authorizeBinding(bindingId, session) {
    if (session.host_id !== this.state.hostId()) throw new HostRpcError('FORBIDDEN');
    const binding = this.state.getBindingBySessionId(session.session_id);
    if (binding === undefined || binding.binding_id !== bindingId || !sameSession(binding.session, session)) {
      throw new HostRpcError('FORBIDDEN');
    }
    return binding;
  }

  authorizeVerify(bindingId, session) {
    if (session.host_id !== this.state.hostId()) throw new HostRpcError('FORBIDDEN');
    const binding = this.state.getBindingBySessionId(session.session_id);
    if (binding !== undefined) {
      if (binding.binding_id === bindingId && sameSession(binding.session, session)) return;
      throw new HostRpcError('FORBIDDEN');
    }
    const active = this.activeBindAuth.get(session.session_id);
    if (active === undefined || active.count <= 0 || !sameSession(active.session, session)) {
      throw new HostRpcError('FORBIDDEN');
    }
  }

  activateBindAuth(session) {
    if (!validSessionIdentity(session)) throw new Error('invalid bind identity');
    const id = session.session_id;
    const existing = this.activeBindAuth.get(id);
    if (existing !== undefined) {
      if (!sameSession(existing.session, session)) throw new Error('active bind identity conflict');
      existing.count += 1;
    } else {
      this.activeBindAuth.set(id, { session, count: 1 });
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const current = this.activeBindAuth.get(id);
      if (current === undefined) return;
      current.count -= 1;
      if (current.count <= 0) this.activeBindAuth.delete(id);
    };
  }

  async liveIdentity(agent) {
    const identity = sessionIdentity(this.ctx, this.state.hostId(), agent);
    if (this.ctx.agents.get(agent.id) !== agent || this.ctx.sessions.get(agent.id) !== agent.session) {
      throw new HostRpcError('UNAVAILABLE');
    }
    return identity;
  }

  async getPendingInputs(agent) {
    const controller = this.ctx.get?.('sessionController');
    if (controller === undefined || typeof controller.state !== 'function') return [];
    const abort = new AbortController();
    const timer = setTimeout(() => abort.abort(), 2000);
    timer.unref?.();
    try {
      const state = await controller.state({ sessionId: agent.id }, abort.signal);
      if (state !== null && typeof state === 'object' && Array.isArray(state.pendingInput)) {
        return state.pendingInput.filter(kind => typeof kind === 'string');
      }
    } catch {
      return [];
    } finally {
      clearTimeout(timer);
    }
    return [];
  }

  async approvalState(agent) {
    const pending = await this.getPendingInputs(agent);
    const awaiting = pending.includes('approval');
    return {
      pending,
      awaiting,
      episode: awaiting ? 'approval:' + agent.id + ':' + agent.session.seq : undefined,
    };
  }

  async readOwnedEvents(agent) {
    const session = agent.session;
    if (typeof session.ownEvents === 'function') {
      return { events: session.ownEvents(), inheritedEventCount: 0 };
    }
    if (typeof session.snapshotEvents === 'function') {
      return {
        events: session.snapshotEvents(),
        inheritedEventCount: Number.isSafeInteger(session.inheritedEventCount) ? session.inheritedEventCount : 0,
      };
    }
    throw new HostRpcError('UNAVAILABLE');
  }

  async readStoredSession(sessionId, expectedProject) {
    const query = this.ctx.get?.('sessionQuery');
    if (query === undefined || typeof query.observeSession !== 'function') {
      throw new HostRpcError('UNAVAILABLE');
    }
    let observation;
    try {
      observation = await query.observeSession(sessionId, { projection: false });
    } catch (error) {
      if (error?.code === 'SESSION_QUERY_SESSION_NOT_FOUND' || error?.name === 'SessionQueryError') {
        return undefined;
      }
      throw new HostRpcError('UNAVAILABLE');
    }
    try {
      const header = observation?.header;
      if (header === undefined || header.id !== sessionId) throw new HostRpcError('FORBIDDEN');
      if (header.origin !== undefined) throw new HostRpcError('FORBIDDEN');
      let project;
      try {
        project = path.resolve(header.cwd ?? '');
        try { project = fs.realpathSync.native(project); } catch { /* lexical fallback */ }
      } catch {
        throw new HostRpcError('FORBIDDEN');
      }
      if (project !== expectedProject) throw new HostRpcError('FORBIDDEN');
      const events = Array.isArray(observation.events)
        ? observation.events
        : (typeof observation.data?.snapshotEvents === 'function' ? observation.data.snapshotEvents() : undefined);
      if (!Array.isArray(events)) throw new HostRpcError('UNAVAILABLE');
      return {
        events,
        inheritedEventCount: Number.isSafeInteger(observation.inheritedEventCount)
          ? observation.inheritedEventCount
          : (Number.isSafeInteger(observation.data?.inheritedEventCount) ? observation.data.inheritedEventCount : 0),
      };
    } finally {
      safeDispose(observation);
    }
  }

  hostHandlers() {
    return {
      hello: async (params) => {
        if (!exactKeys(params, [])) throw new HostRpcError('INVALID_REQUEST');
        return {
          protocol: PROTOCOL_VERSION,
          host_id: this.state.hostId(),
          instance_id: this.instanceId,
          pid: process.pid,
          version: PLUGIN_VERSION,
          started_at: this.startedAt,
        };
      },
      verify: async (params) => {
        const { bindingId, session } = sessionFromParams(params);
        this.authorizeVerify(bindingId, session);
        const agent = this.ctx.agents.get(session.session_id);
        if (agent !== undefined) {
          const identity = await this.liveIdentity(agent);
          if (!sameSession(identity, session)) throw new HostRpcError('FORBIDDEN');
          return {};
        }
        const stored = await this.readStoredSession(session.session_id, session.project);
        if (stored === undefined) throw new HostRpcError('FORBIDDEN');
        return {};
      },
      inspect: async (params) => {
        const { bindingId, session } = sessionFromParams(params);
        this.authorizeBinding(bindingId, session);
        const agent = this.ctx.agents.get(session.session_id);
        if (agent === undefined || this.ctx.sessions.get(session.session_id) !== agent.session) {
          return { state: 'missing' };
        }
        const identity = await this.liveIdentity(agent);
        if (!sameSession(identity, session)) throw new HostRpcError('FORBIDDEN');
        const nonce = await this.approvalState(agent);
        const pauses = this.pauseSets.get(agent.id);
        if (nonce.pending.length > 0 || (pauses !== undefined && pauses.size > 0)) {
          return { state: 'approval' };
        }
        if (agent.status === 'running') return { state: 'busy' };
        if (agent.inbox.nextTurn.length > 0 || agent.inbox.nextStep.length > 0) return { state: 'busy' };
        return { state: 'idle' };
      },
      dispatch: async (params) => {
        if (!exactKeys(params, ['binding_id', 'session', 'dispatch_id', 'mode'])) {
          throw new HostRpcError('INVALID_REQUEST');
        }
        if (params.mode !== MODE_DISPATCH) throw new HostRpcError('INVALID_REQUEST');
        return this.hostSend({
          binding_id: params.binding_id,
          session: params.session,
          dispatch_id: params.dispatch_id,
          mode: MODE_DISPATCH,
        });
      },
      resume: async (params) => {
        if (!exactKeys(params, ['binding_id', 'session', 'dispatch_id', 'previous_dispatch_id'])) {
          throw new HostRpcError('INVALID_REQUEST');
        }
        if (!nonEmptyString(params.previous_dispatch_id)
          || params.previous_dispatch_id === params.dispatch_id) {
          throw new HostRpcError('INVALID_REQUEST');
        }
        return this.hostSend({
          binding_id: params.binding_id,
          session: params.session,
          dispatch_id: params.dispatch_id,
          mode: MODE_RESUME,
          previous_dispatch_id: params.previous_dispatch_id,
        });
      },
      evidence: async (params) => {
        const { bindingId, dispatchId, session } = eventFromParams(params);
        this.authorizeBinding(bindingId, session);
        return this.buildEvidence(bindingId, dispatchId, session);
      },
    };
  }

  async hostSend(request) {
    const { binding_id: bindingId, session, dispatch_id: dispatchId, mode } = request;
    if (!nonEmptyString(bindingId) || !nonEmptyString(dispatchId) || !validSessionIdentity(session)) {
      throw new HostRpcError('INVALID_REQUEST');
    }
    if (session.terminal_type !== 'dsh') throw new HostRpcError('FORBIDDEN');
    if (!path.isAbsolute(session.project)) throw new HostRpcError('INVALID_REQUEST');
    this.authorizeBinding(bindingId, session);
    const existing = this.state.getDispatch(bindingId, dispatchId);
    if (existing !== undefined) {
      if (existing.session_id !== session.session_id || existing.mode !== mode
        || (mode === MODE_RESUME && existing.previous_dispatch_id !== request.previous_dispatch_id)) {
        throw new HostRpcError('CONFLICT');
      }
      if (existing.status !== 'not_sent') {
        return { dispatch_id: dispatchId, disposition: 'received', prompt_id: existing.prompt_id };
      }
    }
    const agent = this.ctx.agents.get(session.session_id);
    if (agent === undefined || this.ctx.sessions.get(session.session_id) !== agent.session) {
      this.log({ event: 'dispatch', op: mode, result: 'rejected', error_code: 'WORKER_BUSY', dispatch_id: dispatchId });
      throw new HostRpcError('WORKER_BUSY');
    }
    const identity = await this.liveIdentity(agent);
    if (!sameSession(identity, session)) throw new HostRpcError('FORBIDDEN');
    const promptId = existing?.prompt_id ?? randomUUID();
    const message = buildSignalMessage(mode, dispatchId, promptId);
    const now = Date.now();
    const record = existing ?? {
      binding_id: bindingId,
      dispatch_id: dispatchId,
      session_id: session.session_id,
      mode,
      prompt_id: promptId,
      ...(mode === MODE_RESUME ? { previous_dispatch_id: request.previous_dispatch_id } : {}),
      status: 'offered',
      created_at: now,
      updated_at: now,
    };
    let outcome;
    try {
      outcome = await agent.runMaintenance(() => {
        if (this.ctx.agents.get(session.session_id) !== agent) {
          return Promise.resolve({ error: 'FORBIDDEN' });
        }
        let identityNow;
        try {
          identityNow = sessionIdentity(this.ctx, this.state.hostId(), agent);
        } catch {
          return Promise.resolve({ error: 'FORBIDDEN' });
        }
        if (!sameSession(identityNow, session)) return Promise.resolve({ error: 'FORBIDDEN' });
        if (this.pauseSets.get(agent.id)?.size > 0) return Promise.resolve({ busy: true });
        if (agent.status === 'running') return Promise.resolve({ busy: true });
        if (agent.inbox.nextTurn.length > 0 || agent.inbox.nextStep.length > 0) return Promise.resolve({ busy: true });
        try {
          if (existing === undefined) {
            if (this.state.getDispatch(bindingId, dispatchId) !== undefined) return Promise.resolve({ conflict: true });
            this.state.createDispatch(record);
          } else {
            this.state.updateDispatch(bindingId, dispatchId, { status: 'offered' });
          }
        } catch {
          return Promise.resolve({ error: 'INTERNAL' });
        }
        try {
          agent.followup(message);
        } catch {
          try { this.state.updateDispatch(bindingId, dispatchId, { status: 'not_sent', reason: 'followup_failed' }); } catch { /* ignore */ }
          return Promise.resolve({ error: 'INTERNAL' });
        }
        return Promise.resolve({ ok: true });
      });
    } catch {
      this.log({ event: 'dispatch', op: mode, result: 'rejected', error_code: 'WORKER_BUSY', dispatch_id: dispatchId });
      throw new HostRpcError('WORKER_BUSY');
    }
    if (outcome?.ok === true) {
      this.log({ event: 'dispatch', op: mode, result: 'received', dispatch_id: dispatchId });
      return { dispatch_id: dispatchId, disposition: 'received', prompt_id: promptId };
    }
    if (outcome?.busy) {
      this.log({ event: 'dispatch', op: mode, result: 'rejected', error_code: 'WORKER_BUSY', dispatch_id: dispatchId });
      throw new HostRpcError('WORKER_BUSY');
    }
    if (outcome?.conflict) throw new HostRpcError('CONFLICT');
    if (outcome?.error === 'FORBIDDEN') throw new HostRpcError('FORBIDDEN');
    throw new HostRpcError('INTERNAL');
  }

  async buildEvidence(bindingId, dispatchId, session) {
    let record = this.state.getDispatch(bindingId, dispatchId);
    if (record !== undefined && (record.session_id !== session.session_id)) {
      throw new HostRpcError('FORBIDDEN');
    }
    if (record !== undefined && record.status === 'not_sent'
      && this.ctx.agents.get(session.session_id) === undefined) {
      return {
        dispatch_id: dispatchId,
        observation: 'not_sent',
        mode: record.mode,
        awaiting_approval: false,
        collection_blocked: false,
      };
    }
    const agent = this.ctx.agents.get(session.session_id);
    let events;
    let inheritedEventCount = 0;
    let inbox;
    let live = false;
    let awaiting = false;
    let approvalEpisode;
    if (agent !== undefined && this.ctx.sessions.get(session.session_id) === agent.session) {
      const identity = await this.liveIdentity(agent);
      if (!sameSession(identity, session)) throw new HostRpcError('FORBIDDEN');
      const owned = await this.readOwnedEvents(agent);
      events = owned.events;
      inheritedEventCount = owned.inheritedEventCount;
      inbox = {
        nextTurn: agent.inbox.nextTurn,
        nextStep: agent.inbox.nextStep,
      };
      live = true;
      const approval = await this.approvalState(agent);
      awaiting = approval.awaiting;
      approvalEpisode = approval.episode;
    } else {
      if (record !== undefined && record.status === 'not_sent') {
        return {
          dispatch_id: dispatchId,
          observation: 'not_sent',
          mode: record.mode,
          awaiting_approval: false,
          collection_blocked: false,
        };
      }
      let stored;
      try {
        stored = await this.readStoredSession(session.session_id, session.project);
      } catch (error) {
        if (error instanceof HostRpcError) throw error;
        stored = undefined;
      }
      if (stored === undefined) {
        if (record === undefined) {
          return {
            dispatch_id: dispatchId,
            observation: 'not_sent',
            awaiting_approval: false,
            collection_blocked: false,
          };
        }
        return {
          dispatch_id: dispatchId,
          observation: 'unknown',
          mode: record.mode,
          awaiting_approval: false,
          collection_blocked: true,
          reason: 'session_missing',
        };
      }
      events = stored.events;
      inheritedEventCount = stored.inheritedEventCount;
    }
    if (record === undefined) {
      const trace = findTraceFromEvents(events, { dispatch_id: dispatchId });
      let inboxTrace;
      if (inbox !== undefined) {
        const candidates = [];
        for (const list of [inbox.nextTurn, inbox.nextStep]) {
          for (const message of list) {
            const source = message?.source;
            if (source?.kind === 'squid-relay' && source.dispatch_id === dispatchId
              && (source.mode === MODE_DISPATCH || source.mode === MODE_RESUME)
              && nonEmptyString(message.id)) {
              candidates.push({ mode: source.mode, promptId: message.id });
            }
          }
        }
        if (candidates.length > 0) {
          const first = candidates[0];
          if (candidates.some(c => c.mode !== first.mode || c.promptId !== first.promptId)) {
            return {
              dispatch_id: dispatchId,
              observation: 'unknown',
              awaiting_approval: false,
              collection_blocked: true,
              reason: 'ambiguous_trace',
            };
          }
          inboxTrace = first;
        }
      }
      if (trace?.ambiguous === true) {
        return {
          dispatch_id: dispatchId,
          observation: 'unknown',
          awaiting_approval: false,
          collection_blocked: true,
          reason: 'ambiguous_trace',
        };
      }
      if (trace !== undefined && inboxTrace !== undefined
        && (trace.mode !== inboxTrace.mode || trace.promptId !== inboxTrace.promptId)) {
        return {
          dispatch_id: dispatchId,
          observation: 'unknown',
          awaiting_approval: false,
          collection_blocked: true,
          reason: 'ambiguous_trace',
        };
      }
      const chosen = trace ?? inboxTrace;
      if (chosen === undefined) {
        return {
          dispatch_id: dispatchId,
          observation: 'not_sent',
          awaiting_approval: false,
          collection_blocked: false,
        };
      }
      record = {
        binding_id: bindingId,
        dispatch_id: dispatchId,
        session_id: session.session_id,
        mode: chosen.mode,
        prompt_id: chosen.promptId,
        status: 'offered',
      };
    }
    const result = analyzeDelivery({
      record,
      events,
      inbox,
      live,
      awaitingApproval: awaiting,
      approvalEpisode,
      inheritedEventCount,
    });
    return {
      ...result,
      prompt_id: record.prompt_id,
    };
  }

  async handlePreStep(payload, next) {
    const messages = Array.isArray(payload?.messages) ? payload.messages : [];
    if (!messages.some(isRelayMessage)) return next();
    const reject = () => ({ kind: 'reject' });
    try {
      const agent = payload?.agent;
      if (agent === undefined || agent.session === undefined || messages.length !== 1) {
        this.log({ event: 'pre_step', op: 'signal', result: 'rejected', error_code: 'MIXED_INPUT' });
        return reject();
      }
      const signalMessage = messages[0];
      const parsed = parseSignal(signalMessage);
      if (parsed === undefined) {
        this.log({ event: 'pre_step', op: 'signal', result: 'rejected', error_code: 'MALFORMED_SIGNAL' });
        return reject();
      }
      if (this.ctx.agents.get(agent.id) !== agent || this.ctx.sessions.get(agent.id) !== agent.session) {
        this.log({ event: 'pre_step', op: 'signal', result: 'rejected', error_code: 'STALE_AGENT', dispatch_id: parsed.dispatchId });
        return reject();
      }
      let identity;
      try {
        identity = sessionIdentity(this.ctx, this.state.hostId(), agent);
      } catch {
        this.log({ event: 'pre_step', op: 'signal', result: 'rejected', error_code: 'IDENTITY', dispatch_id: parsed.dispatchId });
        return reject();
      }
      const binding = this.state.getBindingBySessionId(agent.id);
      if (binding === undefined || !sameSession(binding.session, identity)) {
        this.log({ event: 'pre_step', op: 'signal', result: 'rejected', error_code: 'UNBOUND', dispatch_id: parsed.dispatchId, session_id: agent.id });
        return reject();
      }
      const record = this.state.getDispatch(binding.binding_id, parsed.dispatchId);
      if (record === undefined || record.session_id !== agent.id || record.mode !== parsed.mode
        || record.prompt_id !== signalMessage.id || record.status !== 'offered'
        || nonEmptyString(record.accept_request_id)) {
        this.log({
          event: 'pre_step', op: 'signal', result: 'rejected', error_code: 'DUPLICATE_OR_MISMATCH',
          dispatch_id: parsed.dispatchId, binding_id: binding.binding_id,
        });
        return reject();
      }
      const delivery = { binding_id: binding.binding_id, dispatch_id: parsed.dispatchId };
      const acceptRequestId = stableId('dsh-accept', [binding.binding_id, parsed.dispatchId, 'accept']);
      try {
        this.state.claimDispatch(binding.binding_id, parsed.dispatchId, acceptRequestId);
      } catch {
        this.log({
          event: 'pre_step', op: 'claim', result: 'rejected', error_code: 'STATE_LOCK',
          dispatch_id: parsed.dispatchId, binding_id: binding.binding_id,
        });
        return reject();
      }
      let response;
      try {
        response = await this.gateway.call('accept', identity, delivery, acceptRequestId, {
          signal: payload.signal,
        });
      } catch (error) {
        let code = 'INTERNAL';
        if (error instanceof GatewayFault) code = error.code;
        else if (error instanceof GatewayTransportError) code = 'UNAVAILABLE';
        await this.blockDispatch(binding.binding_id, parsed.dispatchId, 'accept_blocked', code);
        return reject();
      }
      const verdict = validateAcceptance(parsed.mode, delivery, response);
      if (!verdict.ok) {
        await this.blockDispatch(binding.binding_id, parsed.dispatchId, verdict.reportKind, verdict.reason);
        return reject();
      }
      const text = parsed.mode === MODE_RESUME ? RESUME_CONTINUATION_TEXT : verdict.material.body;
      const modelMessage = buildModelMessage(signalMessage, parsed.mode, parsed.dispatchId, text);
      try {
        this.state.updateDispatch(binding.binding_id, parsed.dispatchId, { status: 'injected' });
      } catch {
        await this.blockDispatch(binding.binding_id, parsed.dispatchId, 'injection_blocked', 'state_write_failed');
        return reject();
      }
      this.log({
        event: 'pre_step', op: 'signal', result: 'injected', mode: parsed.mode,
        dispatch_id: parsed.dispatchId, binding_id: binding.binding_id,
      });
      return { kind: 'enter', messages: [modelMessage] };
    } catch (error) {
      this.log({
        event: 'pre_step', op: 'signal', result: 'error',
        error_code: error?.name === undefined ? 'Error' : String(error.name).slice(0, 32),
      });
      return reject();
    }
  }

  async blockDispatch(bindingId, dispatchId, reportKind, reason) {
    const safeReason = typeof reason === 'string' && /^[A-Za-z0-9_.:-]{1,64}$/.test(reason)
      ? reason : 'blocked';
    try {
      this.state.updateDispatch(bindingId, dispatchId, { status: 'blocked', reason: safeReason });
    } catch {
      this.log({
        event: 'pre_step', op: 'block', result: 'error', error_code: 'STATE_WRITE',
        binding_id: bindingId, dispatch_id: dispatchId,
      });
    }
    const kind = REPORT_KINDS.includes(reportKind) ? reportKind : 'accept_blocked';
    const requestId = stableId('dsh-report', [bindingId, dispatchId, kind]);
    try {
      this.state.addReport(bindingId, dispatchId, kind, requestId);
    } catch {
      this.log({
        event: 'report', op: kind, result: 'error', error_code: 'STATE_WRITE',
        binding_id: bindingId, dispatch_id: dispatchId,
      });
      return;
    }
    this.log({
      event: 'report', op: kind, result: 'queued', error_code: safeReason,
      binding_id: bindingId, dispatch_id: dispatchId,
    });
    void this.flushPendingReports().catch(() => {});
  }

  async flushPendingReports() {
    if (this.stopped) return;
    if (this.flushingReports) {
      this.reportDirty = true;
      return;
    }
    this.flushingReports = true;
    try {
      const pending = this.state.pendingReports();
      for (const item of pending) {
        if (this.stopped) break;
        const binding = this.state.getBindingByBindingId(item.bindingId);
        if (binding === undefined) {
          try { this.state.markReport(item.bindingId, item.dispatchId, item.kind, 'dropped'); } catch { /* ignore */ }
          continue;
        }
        if (binding.session.host_id !== this.state.hostId()) continue;
        const event = {
          binding_id: item.bindingId,
          dispatch_id: item.dispatchId,
          kind: item.kind,
        };
        try {
          await this.gateway.call('report', binding.session, event, item.requestId);
          try { this.state.markReport(item.bindingId, item.dispatchId, item.kind, 'sent'); } catch { /* ignore */ }
          this.log({
            event: 'report', op: item.kind, result: 'sent',
            binding_id: item.bindingId, dispatch_id: item.dispatchId,
          });
        } catch (error) {
          if (error instanceof GatewayFault
            && (error.code === 'FORBIDDEN' || error.code === 'INVALID_REQUEST' || error.code === 'CONFLICT')) {
            try { this.state.markReport(item.bindingId, item.dispatchId, item.kind, 'dropped'); } catch { /* ignore */ }
            this.log({
              event: 'report', op: item.kind, result: 'rejected', error_code: error.code,
              binding_id: item.bindingId, dispatch_id: item.dispatchId,
            });
          } else {
            const code = error instanceof GatewayFault ? error.code
              : (error instanceof GatewayTransportError ? 'UNAVAILABLE' : 'INTERNAL');
            this.log({
              event: 'report', op: item.kind, result: 'error', error_code: code,
              binding_id: item.bindingId, dispatch_id: item.dispatchId,
            });
            break;
          }
        }
      }
    } finally {
      this.flushingReports = false;
      if (this.reportDirty && !this.stopped) {
        this.reportDirty = false;
        queueMicrotask(() => {
          void this.flushPendingReports().catch(() => {});
        });
      }
    }
  }

  commandError(text) {
    return { kind: 'error', text };
  }

  commandSuccess(text) {
    return { kind: 'success', text };
  }

  async handleCommand(invocation) {
    const rawInput = typeof invocation?.rawInput === 'string' ? invocation.rawInput : '';
    const trimmed = rawInput.trim();
    const parts = trimmed.length === 0 ? [] : trimmed.split(/\s+/);
    if (parts[0] === 'bind') {
      if (parts.length !== 2) return this.commandError('用法：/relay bind <一次性码>');
      return this.bindSession(invocation.agent, parts[1]);
    }
    if (parts[0] === 'status' && parts.length === 1) {
      return this.statusCommand(invocation.agent);
    }
    return this.commandError('用法：/relay bind <一次性码> 或 /relay status');
  }

  async bindSession(agent, code) {
    let releaseBindAuth;
    try {
      if (agent === undefined || this.ctx.agents.get(agent.id) !== agent) {
        return this.commandError('绑定失败：当前会话不可用。');
      }
      let identity;
      try {
        identity = sessionIdentity(this.ctx, this.state.hostId(), agent);
      } catch {
        return this.commandError('绑定失败：仅本机普通会话可绑定 Relay。');
      }
      if (typeof code !== 'string' || !/^[^\s\u0000-\u001f]{1,256}$/.test(code)) {
        return this.commandError('绑定失败：一次性码格式无效。');
      }
      const existing = this.state.getBindingBySessionId(agent.id);
      if (existing !== undefined) {
        if (sameSession(existing.session, identity)) {
          return this.commandError('此会话已绑定 Relay（binding_id=' + existing.binding_id + '），不能重复注册。');
        }
        return this.commandError('此会话身份与原绑定不一致，拒绝重新绑定。');
      }
      const codeHash = hashBindCode(code);
      let pending = this.state.getPendingBind(agent.id);
      let requestId;
      if (pending !== undefined) {
        if (!validSessionIdentity(pending.session) || !sameSession(pending.session, identity)) {
          this.log({
            event: 'bind', op: 'bind', result: 'rejected', error_code: 'PENDING_IDENTITY', session_id: agent.id,
          });
          return this.commandError('绑定失败：存在与当前会话身份不一致的未决绑定，拒绝复用原请求。');
        }
        if (pending.code_hash !== codeHash) {
          this.log({
            event: 'bind', op: 'bind', result: 'rejected', error_code: 'PENDING_CODE', session_id: agent.id,
          });
          return this.commandError('绑定结果尚未确认：请再次输入上次的一次性码以继续原请求。');
        }
        requestId = pending.request_id;
        this.log({
          event: 'bind', op: 'bind', result: 'reuse', request_id: requestId, session_id: agent.id,
        });
      } else {
        requestId = 'dsh-bind-' + randomUUID();
        const now = Date.now();
        try {
          this.state.putPendingBind(agent.id, {
            request_id: requestId,
            code_hash: codeHash,
            session: identity,
            created_at: now,
            updated_at: now,
          });
        } catch {
          this.log({
            event: 'bind', op: 'bind', result: 'error', error_code: 'STATE_WRITE', session_id: agent.id,
          });
          return this.commandError('绑定失败：本地绑定状态写入失败。');
        }
      }
      try {
        releaseBindAuth = this.activateBindAuth(identity);
      } catch {
        this.log({
          event: 'bind', op: 'bind', result: 'error', error_code: 'BIND_AUTH', session_id: agent.id,
        });
        return this.commandError('绑定失败：当前会话绑定状态冲突。');
      }
      let response;
      try {
        response = await this.gateway.call('bind', identity, { session: identity, code }, requestId);
      } catch (error) {
        if (error instanceof GatewayFault) {
          if (DEFINITIVE_BIND_FAULTS.has(error.code)) {
            try { this.state.clearPendingBind(agent.id, requestId); } catch { /* keep original failure */ }
          }
          this.log({
            event: 'bind', op: 'bind', result: 'error', error_code: error.code, session_id: agent.id,
          });
          if (error.code === 'FORBIDDEN') {
            return this.commandError('绑定失败：一次性码无效、已过期，或该会话与宿主/工程不匹配。');
          }
          if (error.code === 'CONFLICT') return this.commandError('绑定失败：请求冲突，请核对当前绑定。');
          if (error.code === 'INVALID_REQUEST') return this.commandError('绑定失败：请求无效。');
          return this.commandError('绑定失败：Relay 暂不可用或结果未明，请确认 Relay 状态后再次执行同一命令重试。');
        }
        this.log({
          event: 'bind', op: 'bind', result: 'transport_error', error_code: 'UNAVAILABLE', session_id: agent.id,
        });
        return this.commandError('绑定失败：无法连接 Relay，请确认 Relay 已启动后再次执行同一命令重试。');
      }
      if (!exactKeys(response, ['binding_id', 'session']) || !nonEmptyString(response.binding_id)
        || !validSessionIdentity(response.session) || !sameSession(response.session, identity)) {
        this.log({
          event: 'bind', op: 'bind', result: 'rejected', error_code: 'BIND_RESPONSE', session_id: agent.id,
        });
        return this.commandError('绑定失败：Relay 返回的身份不一致，未保存绑定。');
      }
      try {
        this.state.commitBinding(identity, response.binding_id);
      } catch {
        this.log({
          event: 'bind', op: 'bind', result: 'error', error_code: 'STATE_WRITE', session_id: agent.id,
        });
        return this.commandError('绑定失败：本地绑定状态写入失败。');
      }
      this.log({
        event: 'bind', op: 'bind', result: 'ok', session_id: agent.id, binding_id: response.binding_id,
      });
      return this.commandSuccess([
        '已绑定 Relay Worker。',
        '角色：Worker（仅接单，不启用 Manager 权限）',
        'binding_id：' + response.binding_id,
        'host_id：' + identity.host_id,
        'project：' + identity.project,
        'session_id：' + identity.session_id,
      ].join('\n'));
    } catch (error) {
      this.log({
        event: 'bind', op: 'bind', result: 'error',
        error_code: error?.name === undefined ? 'Error' : String(error.name).slice(0, 32),
        session_id: agent?.id,
      });
      return this.commandError('绑定失败：内部错误。');
    } finally {
      if (releaseBindAuth !== undefined) releaseBindAuth();
    }
  }

  statusCommand(agent) {
    if (agent === undefined) return this.commandError('当前会话不可用。');
    const binding = this.state.getBindingBySessionId(agent.id);
    if (binding === undefined) return this.commandSuccess('当前会话尚未绑定 Relay。');
    return this.commandSuccess([
      'Relay Worker 本地绑定：',
      'binding_id：' + binding.binding_id,
      'host_id：' + binding.session.host_id,
      'project：' + binding.session.project,
      'session_id：' + binding.session.session_id,
    ].join('\n'));
  }
}
