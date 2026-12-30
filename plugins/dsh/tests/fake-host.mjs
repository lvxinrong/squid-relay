import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';

export function safeDispose(target) {
  try {
    if (typeof target === 'function') return target();
    if (target !== null && target !== undefined && typeof target[Symbol.dispose] === 'function') return target[Symbol.dispose]();
    if (target !== null && target !== undefined && typeof target.dispose === 'function') return target.dispose();
  } catch {
    return undefined;
  }
  return undefined;
}

export async function disposeAll(disposers) {
  for (const disposer of disposers.splice(0).reverse()) {
    try {
      const value = safeDispose(disposer);
      if (value && typeof value.then === 'function') await value;
    } catch {
      // Tests continue disposal so every owned resource is released.
    }
  }
}

export function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

export async function waitFor(predicate, options = {}) {
  const timeoutMs = options.timeoutMs ?? 4000;
  const started = Date.now();
  for (;;) {
    let value;
    try { value = await predicate(); } catch { value = false; }
    if (value) return value;
    if (Date.now() - started > timeoutMs) throw new Error('timed out waiting for condition');
    await new Promise(resolve => setTimeout(resolve, 5));
  }
}

export function inboxFromEvents(events) {
  const queues = { 'next-turn': [], 'next-step': [] };
  for (const event of events) {
    if (event.type !== 'agent/inbox/spliced') continue;
    const { target, start, removedCount = 0, inserted = [] } = event.data;
    if (!queues[target]) continue;
    queues[target].splice(start, removedCount, ...structuredClone(inserted));
  }
  return queues;
}

class FakeSession {
  constructor(host, header, events = []) {
    this.host = host;
    this.header = structuredClone(header);
    this.events = events.map(event => structuredClone(event));
    this.inheritedEventCount = 0;
    this.surface = { nodes: [], systemNodes: [], replaceGeneration: 0, contentGeneration: 0 };
  }

  get id() { return this.header.id; }
  get seq() { return this.events.length; }

  append(type, data) {
    const event = {
      type,
      seq: this.events.length,
      time: Date.now(),
      data: structuredClone(data),
    };
    this.events.push(event);
    this.host.saveSession(this);
    this.host.emit('session/event', this, event);
    return event;
  }

  snapshotEvents(from = 0, toExclusive) {
    return this.events.slice(from, toExclusive).map(event => structuredClone(event));
  }

  ownEvents() {
    return this.snapshotEvents(0);
  }

  eventAt(seq) {
    const event = this.events[seq];
    return event === undefined ? undefined : structuredClone(event);
  }

  async readEvents(from = 0, toExclusive) {
    return this.snapshotEvents(from, toExclusive);
  }
}

class FakeAgent {
  constructor(host, session) {
    this.host = host;
    this.id = session.id;
    this.session = session;
    const queues = inboxFromEvents(session.events);
    this.queues = queues;
    this.pendingInputs = new Set();
    this.phase = { kind: 'idle', lastTurn: this.host.lastTurnOf(session) };
    this.activityDone = Promise.resolve();
    this.disposed = false;
    this.wakeRequested = false;
    const self = this;
    this.inbox = {
      get nextTurn() { return self.queues['next-turn']; },
      get nextStep() { return self.queues['next-step']; },
      clear: () => {
        self.splice('next-step', 0, self.queues['next-step'].length, [], true);
        self.splice('next-turn', 0, self.queues['next-turn'].length, [], true);
      },
      append: (target, message) => self.splice(target, self.queues[target].length, 0, [message], false),
      prepend: (target, message) => self.splice(target, 0, 0, [message], false),
      remove: (id) => {
        for (const target of ['next-turn', 'next-step']) {
          const index = self.queues[target].findIndex(message => message.id === id);
          if (index >= 0) { self.splice(target, index, 1, [], true); return true; }
        }
        return false;
      },
      splice: (target, start, deleteCount, inserted) => self.splice(target, start, deleteCount, inserted, true),
    };
  }

  get status() {
    return this.phase.kind === 'idle' || this.phase.kind === 'maintenance' ? 'idle' : 'running';
  }

  get hasPending() {
    return this.queues['next-turn'].length > 0 || this.queues['next-step'].length > 0;
  }

  splice(target, start, deleteCount, inserted, discardRemoved) {
    const queue = this.queues[target];
    const removed = queue.splice(start, deleteCount, ...structuredClone(inserted));
    const outcome = discardRemoved && removed.length > 0 ? 'canceled' : undefined;
    const data = {
      target,
      start,
      ...(removed.length === 0 ? {} : { removedCount: removed.length }),
      inserted: structuredClone(inserted),
      ...(outcome === undefined ? {} : { outcome }),
    };
    this.session.append('agent/inbox/spliced', data);
    if (discardRemoved) {
      for (const message of removed) this.host.emit('agent/inbox/discarded', { agent: this, message });
    }
    for (const message of inserted) this.host.emit('agent/inbox/inserted', { agent: this, message });
    return removed;
  }

  send(message, target, wakeup) {
    if (this.disposed) throw new Error('agent disposed');
    const wakingAfterAbort = wakeup && this.phase.kind === 'running' && this.phase.abort.signal.aborted;
    const resolvedTarget = wakingAfterAbort ? 'next-turn' : target;
    this.splice(resolvedTarget, this.queues[resolvedTarget].length, 0, [message], false);
    if (wakeup) this.wakeDriver(wakingAfterAbort);
  }

  followup(message) { this.send(message, 'next-turn', true); }
  steer(message) { this.send(message, 'next-step', true); }
  inject(message) { this.send(message, 'next-step', false); }

  wake() {
    if (this.disposed || !this.hasPending) return;
    this.wakeDriver(this.phase.kind === 'running' && this.phase.abort.signal.aborted);
  }

  wakeDriver(wakeAfterAbort = false) {
    if (this.disposed) return;
    if (this.phase.kind !== 'idle') {
      if (this.phase.kind === 'maintenance' || wakeAfterAbort) this.phase.wakeRequested = true;
      return;
    }
    const done = deferred();
    this.activityDone = done.promise;
    this.phase = {
      kind: 'running',
      abort: new AbortController(),
      turn: this.phase.lastTurn,
      step: 0,
      wakeRequested: false,
      done,
    };
    this.host.emit('agent/status', { agent: this, status: 'running' });
    if (this.host.holdDrivers) {
      this.host.heldDrivers.add(this);
      return;
    }
    setImmediate(() => { void this.kick(); });
  }

  async kick() {
    try {
      while (!this.disposed && !this.host.crashed && await this.turn()) {}
    } catch {
      // Driver failures are contained here like DSH's agent loop.
    } finally {
      if (this.phase.kind === 'running') {
        const { done, turn, wakeRequested } = this.phase;
        this.phase = { kind: 'idle', lastTurn: turn };
        this.host.emit('agent/status', { agent: this, status: 'idle' });
        done?.resolve();
        if (wakeRequested && this.hasPending && !this.disposed) this.wakeDriver();
      }
    }
  }

  async preStep(target, position, signal) {
    const claimed = [];
    if (this.queues['next-step'].length > 0) {
      claimed.push(...this.splice('next-step', 0, this.queues['next-step'].length, [], false));
    }
    if (target === 'next-turn' && this.queues['next-turn'].length > 0) {
      claimed.push(...this.splice('next-turn', 0, 1, [], false));
    }
    for (const message of claimed) {
      this.host.emit('agent/inbox/claimed', { agent: this, message, turn: position.turn });
    }
    this.host.metrics.preStepCalls++;
    const fallback = () => Promise.resolve({ kind: 'enter', messages: claimed });
    return this.host.waterfall('agent/pre-step', {
      agent: this,
      messages: claimed,
      turn: position.turn,
      step: position.step,
      signal,
      modelSelection: { provider: 'fake', model: 'fake' },
    }, fallback);
  }

  async turn() {
    if (this.phase.kind !== 'running') return false;
    const phase = this.phase;
    const { signal } = phase.abort;
    if (signal.aborted) throw signal.reason;
    const turn = phase.turn + 1;
    this.session.append('turn/start', { turn });
    this.host.metrics.turnsStarted++;
    phase.turn = turn;
    let turnEnd = null;
    let target = 'next-turn';
    try {
      for (;;) {
        if (signal.aborted) throw signal.reason;
        const step = phase.step + 1;
        const decision = await this.preStep(target, { turn, step }, signal);
        if (signal.aborted) throw signal.reason;
        if (decision.kind === 'reject') {
          turnEnd = { kind: 'blocked' };
          return false;
        }
        if (turnEnd !== null && decision.messages.length === 0) break;
        if (phase.step === 0 && decision.messages.length === 0) {
          turnEnd = { kind: 'completed' };
          return false;
        }
        this.session.append('step/start', { turn, step });
        phase.step = step;
        let stepEnd;
        try {
          stepEnd = await this.runStep(phase, turn, step, decision, signal);
        } finally {
          this.session.append('step/end', { turn, step });
        }
        if (signal.aborted) throw signal.reason;
        if (stepEnd?.interrupted) {
          turnEnd = { kind: 'interrupted' };
          break;
        }
        if (turnEnd === null || turnEnd.kind !== 'max-tokens') turnEnd = stepEnd?.reason ?? null;
        this.host.emit('agent/turn-stopping', { agent: this, turn, signal });
        if (turnEnd && this.queues['next-step'].length === 0) break;
        target = 'next-step';
      }
    } catch (error) {
      if (signal.aborted) {
        const cause = signal.reason && typeof signal.reason === 'object' && signal.reason.kind
          ? signal.reason : { kind: 'user' };
        turnEnd = { kind: 'aborted', reason: { kind: cause.kind, ...(cause.kind === 'hook' ? { reason: 'redacted' } : {}) } };
      } else {
        const failure = error && typeof error === 'object' && error.code
          ? { code: String(error.code), message: String(error.message ?? '') }
          : { code: 'UNKNOWN', message: String(error?.message ?? error) };
        turnEnd = { kind: 'error', error: failure };
      }
    } finally {
      this.session.append('turn/end', { turn, reason: turnEnd ?? { kind: 'completed' } });
    }
    if (this.queues['next-step'].length > 0) {
      phase.step = 0;
      return true;
    }
    if (!this.hasPending) return false;
    phase.abort = new AbortController();
    phase.step = 0;
    return true;
  }

  async runStep(phase, turn, step, decision, signal) {
    for (const message of decision.messages) {
      this.session.append('user/message', message);
    }
    const messages = decision.messages;
    this.host.metrics.modelStarts++;
    const hook = this.host.model;
    let result;
    try {
      result = await Promise.race([
        Promise.resolve(hook({
          host: this.host,
          agent: this,
          turn,
          step,
          messages,
          signal,
        })),
        new Promise((_, reject) => {
          if (signal.aborted) reject(signal.reason);
          else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
        }),
      ]);
    } catch (error) {
      if (signal.aborted) throw signal.reason;
      throw error;
    }
    if (signal.aborted) throw signal.reason;
    result = result ?? { answer: 'ok' };
    if (result.interrupted) return { interrupted: true };
    if (result.abort) {
      const cause = typeof result.abort === 'string' ? { kind: result.abort } : result.abort;
      this.cancel(cause, { keepInbox: true });
      throw cause;
    }
    if (result.stream) {
      for (const frame of result.stream) this.host.emit('agent/assistant-stream', { agent: this, frame });
    }
    if (result.answer !== undefined || result.toolCall !== undefined) {
      const content = [];
      if (result.answer !== undefined) content.push({ type: 'text', text: result.answer });
      if (result.toolCall !== undefined) {
        content.push({
          type: 'tool-call',
          id: result.toolCall.id ?? 'call-' + randomUUID(),
          name: result.toolCall.name ?? 'fake',
          arguments: result.toolCall.arguments ?? '{}',
        });
      }
      if (content.length > 0) {
        this.session.append('assistant/message', {
          turn,
          step,
          message: {
            id: randomUUID(),
            role: 'assistant',
            content,
            source: { kind: 'model', provider: 'fake', model: 'fake' },
          },
          stream: [],
          ...(result.maxTokens ? {} : {}),
        });
      }
    }
    if (result.maxTokens) return { reason: { kind: 'max-tokens' } };
    if (result.error) {
      const error = new Error(result.error.message ?? 'model failure');
      error.code = result.error.code ?? 'UNKNOWN';
      throw error;
    }
    if (result.toolCall !== undefined) {
      this.session.append('tool/call', {
        turn,
        step,
        callId: result.toolCall.id ?? 'call',
        name: result.toolCall.name ?? 'fake',
        arguments: result.toolCall.arguments ?? '{}',
      });
      this.session.append('tool/result', {
        turn,
        step,
        message: {
          id: randomUUID(),
          role: 'tool',
          content: [{ type: 'text', text: result.toolCall.result ?? 'tool result' }],
          source: { kind: 'tool', callId: result.toolCall.id ?? 'call' },
          toolCallId: result.toolCall.id ?? 'call',
        },
      });
      return { reason: null };
    }
    return { reason: { kind: 'completed' } };
  }

  async runMaintenance(task) {
    if (this.phase.kind !== 'idle') throw new Error('agent already has active work');
    const done = deferred();
    const maintenance = {
      kind: 'maintenance',
      abort: new AbortController(),
      lastTurn: this.phase.lastTurn,
      wakeRequested: false,
      done,
    };
    this.phase = maintenance;
    this.activityDone = done.promise;
    return (async () => {
      try {
        return await task(maintenance.abort.signal);
      } finally {
        const previous = this.phase;
        this.phase = { kind: 'idle', lastTurn: previous.lastTurn };
        if (previous.wakeRequested && this.hasPending && !this.disposed) this.wakeDriver();
        done.resolve();
      }
    })();
  }

  async whenIdle() {
    let activity;
    do {
      activity = this.activityDone;
      await activity;
    } while (activity !== this.activityDone);
  }

  cancel(cause = { kind: 'user' }, options = {}) {
    try {
      if (!options.keepInbox) this.inbox.clear();
    } finally {
      if (this.phase.kind !== 'idle') {
        if (!options.keepInbox) this.phase.wakeRequested = false;
        this.phase.abort.abort(cause);
      }
    }
  }

  dispose() {
    if (this.disposed) return;
    this.disposed = true;
    this.host.emit('agent/disposed', { agent: this });
  }
}

class PluginContext {
  constructor(host) {
    this.host = host;
    this.disposers = [];
    this.services = host.services;
    for (const [key, value] of Object.entries(host.services)) {
      this[key] = value;
    }
    this.logger = host.services.logger;
  }

  get(name) {
    return this.services[name];
  }

  on(event, listener) {
    const dispose = this.host.on(event, listener);
    let done = false;
    const wrapped = () => { if (!done) { done = true; dispose(); } };
    this.disposers.push(wrapped);
    return wrapped;
  }

  effect(callback, _label) {
    const cleanup = callback();
    let done = false;
    const dispose = () => {
      if (done) return undefined;
      done = true;
      return safeDispose(cleanup);
    };
    this.disposers.push(dispose);
    return dispose;
  }

  async dispose() {
    await disposeAll(this.disposers);
  }
}

export class FakeHost {
  constructor(options = {}) {
    this.dir = options.dir;
    this.sessionsDir = path.join(this.dir, 'sessions');
    fs.mkdirSync(this.sessionsDir, { recursive: true });
    this.listeners = new Map();
    this.sessions = new Map();
    this.agents = new Map();
    this.commands = new Map();
    this.heldDrivers = new Set();
    this.holdDrivers = false;
    this.crashed = false;
    this.focusedSessionId = undefined;
    this.logs = [];
    this.metrics = { preStepCalls: 0, modelStarts: 0, turnsStarted: 0 };
    this.model = options.model ?? (() => ({ answer: 'ok' }));
    this.approvals = new Map();
    const logs = this.logs;
    this.logger = {
      info: (line) => { logs.push(String(line)); },
      warn: (line) => { logs.push(String(line)); },
      error: (line) => { logs.push(String(line)); },
    };
    const host = this;
    this.services = {
      agents: {
        get: (id) => host.agents.get(id),
        list: () => [...host.agents.values()],
      },
      sessions: {
        get: (id) => host.sessions.get(id),
        list: () => [...host.sessions.values()],
      },
      commands: {
        register: (definition) => host.registerCommand(definition),
        find: (agent, name) => host.commands.get(name),
        list: () => [...host.commands.keys()],
      },
      workingDirectory: {
        get: (session) => session.header.cwd,
        host: () => undefined,
      },
      sessionController: {
        state: async (request) => {
          const agent = host.agents.get(request.sessionId);
          if (agent === undefined) {
            return { cursor: -1, active: false, running: false, queue: null, pendingInput: [] };
          }
          return {
            cursor: agent.session.seq - 1,
            active: true,
            running: agent.status === 'running',
            queue: [],
            pendingInput: [...agent.pendingInputs],
          };
        },
      },
      sessionQuery: {
        observeSession: async (sessionId) => host.observeSession(sessionId),
      },
      profileContext: {},
      logger: this.logger,
    };
    if (options.logger) this.logger = options.logger;
    this.services.logger = this.logger;
  }

  on(event, listener) {
    let list = this.listeners.get(event);
    if (list === undefined) {
      list = [];
      this.listeners.set(event, list);
    }
    list.push(listener);
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      const index = list.indexOf(listener);
      if (index >= 0) list.splice(index, 1);
    };
  }

  emit(event, ...args) {
    const list = this.listeners.get(event);
    if (list === undefined) return;
    for (const listener of [...list]) {
      try { listener(...args); } catch { /* contained */ }
    }
  }

  async waterfall(event, payload, fallback) {
    const list = [...(this.listeners.get(event) ?? [])];
    let index = 0;
    const next = async () => {
      if (index >= list.length) return fallback();
      const listener = list[index++];
      return listener(payload, next);
    };
    return next();
  }

  sessionPath(id) {
    return path.join(this.sessionsDir, id + '.json');
  }

  saveSession(session) {
    const file = this.sessionPath(session.id);
    fs.writeFileSync(file, JSON.stringify({ header: session.header, events: session.events }, null, 2));
  }

  loadSessionRecord(id) {
    const file = this.sessionPath(id);
    if (!fs.existsSync(file)) return undefined;
    const parsed = JSON.parse(fs.readFileSync(file, 'utf8'));
    if (parsed === null || typeof parsed !== 'object' || parsed.header?.id !== id || !Array.isArray(parsed.events)) {
      throw new Error('corrupt session file');
    }
    return parsed;
  }

  lastTurnOf(session) {
    let last = 0;
    for (const event of session.events) {
      if (event.type === 'turn/start' && Number.isSafeInteger(event.data?.turn)) last = Math.max(last, event.data.turn);
    }
    return last;
  }

  createSession({ id = 'session-' + randomUUID(), cwd, live = true, headerCreatedAt = Date.now() } = {}) {
    if (cwd === undefined) throw new Error('cwd required');
    fs.mkdirSync(cwd, { recursive: true });
    const header = {
      version: 4,
      id,
      createdAt: headerCreatedAt,
      cwd: fs.realpathSync.native(cwd),
      isSeeded: false,
    };
    const session = new FakeSession(this, header, []);
    this.sessions.set(id, session);
    this.saveSession(session);
    let agent;
    if (live) {
      agent = new FakeAgent(this, session);
      this.agents.set(id, agent);
      this.emit('agent/created', { agent, source: 'startup' });
    }
    return { session, agent };
  }

  openSession(id, options = {}) {
    const record = this.loadSessionRecord(id);
    if (record === undefined) throw new Error('stored session not found');
    if (this.agents.has(id)) return this.agents.get(id);
    const session = new FakeSession(this, record.header, record.events);
    this.sessions.set(id, session);
    const agent = new FakeAgent(this, session);
    this.agents.set(id, agent);
    this.emit('agent/created', { agent, source: 'resume' });
    if (options.wake === true && agent.hasPending) agent.wake();
    return agent;
  }

  closeSession(id) {
    const agent = this.agents.get(id);
    if (agent !== undefined) {
      agent.dispose();
      this.agents.delete(id);
    }
    this.sessions.delete(id);
  }

  crash() {
    this.crashed = true;
    for (const agent of this.agents.values()) {
      agent.disposed = true;
    }
    this.agents.clear();
    this.sessions.clear();
    this.heldDrivers.clear();
  }

  releaseDrivers() {
    this.holdDrivers = false;
    const held = [...this.heldDrivers];
    this.heldDrivers.clear();
    for (const agent of held) setImmediate(() => { void agent.kick(); });
  }

  observeSession(sessionId) {
    const live = this.sessions.get(sessionId);
    if (live !== undefined) {
      return {
        source: 'live',
        header: structuredClone(live.header),
        inheritedEventCount: live.inheritedEventCount,
        cursor: live.seq - 1,
        events: live.snapshotEvents(),
        data: { snapshotEvents: () => live.snapshotEvents(), inheritedEventCount: live.inheritedEventCount },
        dispose() {},
        [Symbol.dispose]() {},
      };
    }
    const record = this.loadSessionRecord(sessionId);
    if (record === undefined) {
      const error = new Error('session not found');
      error.name = 'SessionQueryError';
      error.code = 'SESSION_QUERY_SESSION_NOT_FOUND';
      throw error;
    }
    const events = record.events.map(event => structuredClone(event));
    let openTurn;
    for (const event of events) {
      if (event.type === 'turn/start') openTurn = event.data.turn;
      else if (event.type === 'turn/end') openTurn = undefined;
    }
    if (openTurn !== undefined) {
      events.push({
        type: 'turn/end',
        seq: events.length,
        time: Date.now(),
        data: { turn: openTurn, reason: { kind: 'interrupted' } },
      });
    }
    return {
      source: 'prepared',
      header: structuredClone(record.header),
      inheritedEventCount: 0,
      cursor: events.length - 1,
      events,
      data: { snapshotEvents: () => events.map(event => structuredClone(event)), inheritedEventCount: 0 },
      dispose() {},
      [Symbol.dispose]() {},
    };
  }

  registerCommand(definition) {
    if (typeof definition?.name !== 'string' || typeof definition?.handler !== 'function') {
      throw new Error('invalid command definition');
    }
    if (this.commands.has(definition.name)) throw new Error('duplicate command name');
    this.commands.set(definition.name, definition);
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      if (this.commands.get(definition.name) === definition) this.commands.delete(definition.name);
    };
  }

  async executeCommand(line, agent) {
    if (!line.startsWith('/')) return undefined;
    const match = /^\/([a-z0-9_-]+)(?=\s|$)/.exec(line);
    if (match === null) return undefined;
    const name = match[1];
    const definition = this.commands.get(name);
    if (definition === undefined) return undefined;
    const rawInput = line.slice(1 + name.length);
    const commandId = 'cmd-' + randomUUID();
    agent.session.append('command/run', {
      commandId,
      name,
      ...(definition.recordInput === false ? {} : { args: rawInput }),
      source: { kind: 'user' },
    });
    let result;
    try {
      result = await definition.handler({
        commandId,
        agent,
        rawInput,
        attachments: [],
        signal: new AbortController().signal,
      });
    } catch {
      result = { kind: 'error', text: 'command failed' };
    }
    agent.session.append('command/done', {
      commandId,
      kind: result.kind,
      ...(result.text === undefined ? {} : { text: result.text }),
      ...(result.sourceEventSeq === undefined ? {} : { sourceEventSeq: result.sourceEventSeq }),
    });
    return { commandId, result };
  }

  async approvalGate(agent, pauseId = 'pause-' + randomUUID()) {
    return new Promise((resolve) => {
      agent.pendingInputs.add('approval');
      this.approvals.set(agent.id, { pauseId, agent, resolve });
      this.emit('agent/paused', { agent, id: pauseId });
    });
  }

  releaseApproval(agent) {
    const entry = this.approvals.get(agent.id);
    if (entry === undefined) return false;
    this.approvals.delete(agent.id);
    agent.pendingInputs.delete('approval');
    this.emit('agent/resumed', { agent, id: entry.pauseId });
    entry.resolve();
    return true;
  }

  async loadPlugin(module, config = {}) {
    const ctx = new PluginContext(this);
    await module.apply(ctx, config);
    return {
      ctx,
      dispose: async () => {
        await ctx.dispose();
      },
    };
  }

  async waitIdle() {
    for (const agent of this.agents.values()) {
      await agent.whenIdle();
    }
    await new Promise(resolve => setTimeout(resolve, 5));
    for (const agent of this.agents.values()) {
      await agent.whenIdle();
    }
  }

  async close() {
    for (const agent of this.agents.values()) agent.dispose();
    this.agents.clear();
    this.sessions.clear();
    this.listeners.clear();
    this.commands.clear();
  }
}
