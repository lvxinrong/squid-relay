import net from 'node:net';
import { FrameDecoder, FrameError, encodeFrame, exactKeys, nonEmptyString } from './framing.js';
import { publicSession, validSessionIdentity } from './identity.js';

const PLUGIN_METHODS = new Set(['bind', 'accept', 'read', 'report']);
const FAULT_CODES = new Set([
  'INVALID_REQUEST', 'FORBIDDEN', 'CONFLICT', 'WORKER_BUSY', 'UNAVAILABLE', 'OUTCOME_UNKNOWN', 'INTERNAL',
]);
const RESPONSE_KEYS_SUCCESS = ['request_id', 'result'];
const RESPONSE_KEYS_ERROR = ['request_id', 'error'];
const ERROR_KEYS = ['code', 'message'];

export class GatewayFault extends Error {
  constructor(code) {
    super(code);
    this.name = 'GatewayFault';
    this.code = code;
  }
}

export class GatewayTransportError extends Error {
  constructor(reason) {
    super(reason);
    this.name = 'GatewayTransportError';
    this.reason = reason;
  }
}

function abortError() {
  const error = new Error('aborted');
  error.name = 'AbortError';
  return error;
}

function sleep(ms, signal) {
  if (ms <= 0) return Promise.resolve();
  return new Promise((resolve, reject) => {
    if (signal?.aborted) { reject(abortError()); return; }
    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      cleanup();
      reject(abortError());
    };
    const cleanup = () => signal?.removeEventListener('abort', onAbort);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function combineSignals(signals) {
  const active = signals.filter(signal => signal !== undefined && signal !== null);
  if (active.length === 0) return undefined;
  if (active.length === 1) return active[0];
  if (typeof AbortSignal.any === 'function') return AbortSignal.any(active);
  const controller = new AbortController();
  const onAbort = (event) => {
    const target = event.target;
    controller.abort(target?.reason);
  };
  for (const signal of active) {
    if (signal.aborted) { controller.abort(signal.reason); break; }
    signal.addEventListener('abort', onAbort, { once: true });
  }
  return controller.signal;
}

function parseResponseFrame(frame, expectedId) {
  const keys = Object.keys(frame).sort();
  const success = keys.length === RESPONSE_KEYS_SUCCESS.length && RESPONSE_KEYS_SUCCESS.every(key => Object.prototype.hasOwnProperty.call(frame, key));
  const failure = keys.length === RESPONSE_KEYS_ERROR.length && RESPONSE_KEYS_ERROR.every(key => Object.prototype.hasOwnProperty.call(frame, key));
  if (!success && !failure) throw new GatewayTransportError('protocol');
  if (frame.request_id !== expectedId) throw new GatewayTransportError('request_id_mismatch');
  if (failure) {
    const error = frame.error;
    if (!exactKeys(error, ERROR_KEYS) || !nonEmptyString(error.code) || !nonEmptyString(error.message)
      || !FAULT_CODES.has(error.code)) {
      throw new GatewayTransportError('protocol');
    }
    throw new GatewayFault(error.code);
  }
  if (frame.result === null || typeof frame.result !== 'object' || Array.isArray(frame.result)) {
    throw new GatewayTransportError('protocol');
  }
  return frame.result;
}

export class GatewayClient {
  constructor(options) {
    this.socketPath = options.socketPath;
    this.maxFrameBytes = options.maxFrameBytes;
    this.timeoutMs = options.timeoutMs;
    this.retries = options.retries;
    this.retryDelayMs = options.retryDelayMs;
    this.lifetimeSignal = options.lifetimeSignal;
    this.log = options.log ?? (() => {});
  }

  async call(method, session, payload, requestId, options = {}) {
    if (!PLUGIN_METHODS.has(method)) throw new Error('gateway method is not allowed for plugin');
    if (!validSessionIdentity(session)) throw new Error('invalid host session identity');
    if (!nonEmptyString(requestId)) throw new Error('request id is required');
    if (method === 'bind' && !exactKeys(payload, ['session', 'code'])) throw new Error('invalid bind payload');
    if (method === 'accept' && !exactKeys(payload, ['binding_id', 'dispatch_id'])) throw new Error('invalid accept payload');
    if (method === 'read' && !exactKeys(payload, ['binding_id', 'dispatch_id', 'task_id', 'round_id', 'version'])) {
      throw new Error('invalid read payload');
    }
    if (method === 'report' && !exactKeys(payload, ['binding_id', 'dispatch_id', 'kind'])) throw new Error('invalid report payload');
    const envelope = {
      session: publicSession(session),
      request: {
        request_id: requestId,
        method,
        payload,
      },
    };
    const signal = combineSignals([this.lifetimeSignal, options.signal]);
    const attempts = this.retries + 1;
    let lastError;
    for (let attempt = 1; attempt <= attempts; attempt++) {
      const startedAt = Date.now();
      try {
        const result = await this.callOnce(envelope, requestId, signal);
        this.log({
          event: 'gateway',
          op: method,
          result: 'ok',
          attempt,
          elapsed_ms: Date.now() - startedAt,
        });
        return result;
      } catch (error) {
        if (error instanceof GatewayFault) {
          const retryable = error.code === 'UNAVAILABLE' || error.code === 'INTERNAL';
          this.log({
            event: 'gateway',
            op: method,
            result: 'error',
            error_code: error.code,
            attempt,
            elapsed_ms: Date.now() - startedAt,
          });
          if (!retryable || attempt === attempts) throw error;
          lastError = error;
        } else if (error instanceof GatewayTransportError) {
          this.log({
            event: 'gateway',
            op: method,
            result: 'transport_error',
            error_code: error.reason,
            attempt,
            elapsed_ms: Date.now() - startedAt,
          });
          if (signal?.aborted || attempt === attempts) throw error;
          lastError = error;
        } else {
          throw error;
        }
        try {
          await sleep(this.retryDelayMs * attempt, signal);
        } catch {
          throw lastError;
        }
      }
    }
    throw lastError;
  }

  callOnce(envelope, requestId, signal) {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) { reject(abortError()); return; }
      let settled = false;
      let timer;
      let abortListener;
      const socket = net.createConnection({ path: this.socketPath });
      const decoder = new FrameDecoder(this.maxFrameBytes);
      const cleanup = () => {
        if (timer !== undefined) clearTimeout(timer);
        if (abortListener !== undefined) signal?.removeEventListener('abort', abortListener);
        socket.removeAllListeners();
        if (!socket.destroyed) socket.destroy();
      };
      const finish = (error, result) => {
        if (settled) return;
        settled = true;
        cleanup();
        if (error !== undefined) reject(error);
        else resolve(result);
      };
      const onAbort = () => finish(abortError());
      abortListener = onAbort;
      signal?.addEventListener('abort', abortListener, { once: true });
      timer = setTimeout(() => finish(new GatewayTransportError('timeout')), this.timeoutMs);
      socket.once('connect', () => {
        let frame;
        try {
          frame = encodeFrame(envelope, this.maxFrameBytes);
        } catch (error) {
          finish(new GatewayTransportError(error instanceof FrameError ? error.code : 'encode_failed'));
          return;
        }
        socket.write(frame, (writeError) => {
          if (writeError !== undefined && writeError !== null) finish(new GatewayTransportError('write_failed'));
        });
      });
      socket.on('data', (chunk) => {
        let frames;
        try {
          frames = decoder.push(chunk);
        } catch (error) {
          finish(new GatewayTransportError(error instanceof FrameError ? error.code : 'protocol'));
          return;
        }
        if (frames.length === 0) return;
        if (frames.length > 1) {
          finish(new GatewayTransportError('protocol'));
          return;
        }
        try {
          finish(undefined, parseResponseFrame(frames[0], requestId));
        } catch (error) {
          finish(error);
        }
      });
      socket.once('error', () => finish(new GatewayTransportError('connection')));
      socket.once('close', () => finish(new GatewayTransportError('closed')));
    });
  }
}
