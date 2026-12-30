import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { randomBytes } from 'node:crypto';
import { FrameDecoder, FrameError, encodeFrame, exactKeys, nonEmptyString } from './framing.js';

const FAULT_CODES = new Set([
  'INVALID_REQUEST', 'FORBIDDEN', 'CONFLICT', 'WORKER_BUSY', 'UNAVAILABLE', 'OUTCOME_UNKNOWN', 'INTERNAL',
]);
const FAULT_TEXT = {
  INVALID_REQUEST: 'invalid request',
  FORBIDDEN: 'forbidden',
  CONFLICT: 'conflict',
  WORKER_BUSY: 'worker busy',
  UNAVAILABLE: 'unavailable',
  OUTCOME_UNKNOWN: 'outcome unknown',
  INTERNAL: 'internal error',
};

export class HostRpcError extends Error {
  constructor(code) {
    super(FAULT_TEXT[code] ?? FAULT_TEXT.INTERNAL);
    this.name = 'HostRpcError';
    this.code = FAULT_CODES.has(code) ? code : 'INTERNAL';
  }
}

export function processAlive(pid) {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error?.code === 'EPERM';
  }
}

function ensureSocketDirectory(socketPath) {
  const dir = path.dirname(socketPath);
  fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  try { fs.chmodSync(dir, 0o700); } catch { /* best effort */ }
}

export function writeLease(leasePath, lease) {
  ensureSocketDirectory(leasePath);
  const tmp = leasePath + '.tmp-' + process.pid + '-' + randomBytes(4).toString('hex');
  let fd;
  try {
    fd = fs.openSync(tmp, 'wx', 0o600);
    fs.writeFileSync(fd, JSON.stringify(lease, null, 2) + '\n', 'utf8');
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(tmp, leasePath);
  } catch (error) {
    if (fd !== undefined) {
      try { fs.closeSync(fd); } catch { /* ignore */ }
    }
    try { fs.unlinkSync(tmp); } catch { /* ignore */ }
    throw error;
  }
}

function readLeaseFile(leasePath) {
  try {
    const value = JSON.parse(fs.readFileSync(leasePath, 'utf8'));
    if (value === null || typeof value !== 'object' || Array.isArray(value)) return undefined;
    return value;
  } catch {
    return undefined;
  }
}

export class HostRpcServer {
  constructor(options) {
    this.socketPath = options.socketPath;
    this.leasePath = options.leasePath;
    this.maxFrameBytes = options.maxFrameBytes;
    this.handlers = options.handlers;
    this.info = options.info;
    this.log = options.log ?? (() => {});
    this.server = undefined;
    this.sockets = new Set();
    this.socketIdentity = undefined;
    this.closed = false;
  }

  async start() {
    ensureSocketDirectory(this.socketPath);
    const lease = readLeaseFile(this.leasePath);
    if (lease?.status === 'running' && lease.pid !== process.pid && processAlive(lease.pid)) {
      throw new Error('host socket is held by another live DSH host instance');
    }
    try {
      const existing = fs.lstatSync(this.socketPath);
      if (!existing.isSocket()) throw new Error('host socket path exists and is not a socket');
      fs.unlinkSync(this.socketPath);
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
    const server = net.createServer((socket) => this.handleConnection(socket));
    this.server = server;
    await new Promise((resolve, reject) => {
      const onError = (error) => {
        server.removeListener('listening', onListening);
        reject(error);
      };
      const onListening = () => {
        server.removeListener('error', onError);
        resolve();
      };
      server.once('error', onError);
      server.once('listening', onListening);
      server.listen(this.socketPath);
    });
    try { fs.chmodSync(this.socketPath, 0o600); } catch { /* best effort */ }
    try {
      const stat = fs.lstatSync(this.socketPath);
      this.socketIdentity = { dev: stat.dev, ino: stat.ino };
    } catch {
      this.socketIdentity = undefined;
    }
    const now = Date.now();
    writeLease(this.leasePath, {
      schema: 1,
      protocol: this.info.protocol,
      host_id: this.info.host_id,
      instance_id: this.info.instance_id,
      pid: process.pid,
      status: 'running',
      started_at: now,
      version: this.info.version,
    });
    this.log({ event: 'host_socket', op: 'start', result: 'ok' });
  }

  handleConnection(socket) {
    this.sockets.add(socket);
    const decoder = new FrameDecoder(this.maxFrameBytes);
    let chain = Promise.resolve();
    const send = (value) => {
      if (socket.destroyed) return;
      try {
        socket.write(encodeFrame(value, this.maxFrameBytes));
      } catch {
        socket.destroy();
      }
    };
    socket.on('data', (chunk) => {
      let frames;
      try {
        frames = decoder.push(chunk);
      } catch (error) {
        this.log({
          event: 'host_socket',
          op: 'frame',
          result: 'rejected',
          error_code: error instanceof FrameError ? error.code : 'protocol',
        });
        socket.destroy();
        return;
      }
      for (const frame of frames) {
        chain = chain.then(async () => {
          const response = await this.dispatchFrame(frame);
          if (response !== undefined) send(response);
        }).catch(() => {
          this.log({ event: 'host_socket', op: 'frame', result: 'error', error_code: 'INTERNAL' });
          socket.destroy();
        });
      }
    });
    socket.on('error', () => {});
    socket.on('close', () => {
      this.sockets.delete(socket);
    });
  }

  async dispatchFrame(frame) {
    if (!exactKeys(frame, ['id', 'method', 'params']) || !nonEmptyString(frame.id)
      || !nonEmptyString(frame.method) || frame.params === null || typeof frame.params !== 'object'
      || Array.isArray(frame.params)) {
      const id = frame !== null && typeof frame === 'object' && nonEmptyString(frame.id) ? frame.id : undefined;
      if (id === undefined) return undefined;
      return { id, error: { code: 'INVALID_REQUEST', message: FAULT_TEXT.INVALID_REQUEST } };
    }
    const handler = this.handlers[frame.method];
    if (typeof handler !== 'function') {
      return { id: frame.id, error: { code: 'INVALID_REQUEST', message: FAULT_TEXT.INVALID_REQUEST } };
    }
    try {
      const result = await handler(frame.params);
      if (result === null || typeof result !== 'object' || Array.isArray(result)) {
        return { id: frame.id, error: { code: 'INTERNAL', message: FAULT_TEXT.INTERNAL } };
      }
      return { id: frame.id, result };
    } catch (error) {
      const code = error instanceof HostRpcError && FAULT_CODES.has(error.code) ? error.code : 'INTERNAL';
      if (!(error instanceof HostRpcError)) {
        this.log({
          event: 'host_socket',
          op: frame.method,
          result: 'error',
          error_code: error?.name === undefined ? 'Error' : String(error.name).slice(0, 32),
        });
      }
      return { id: frame.id, error: { code, message: FAULT_TEXT[code] } };
    }
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    for (const socket of this.sockets) socket.destroy();
    this.sockets.clear();
    if (this.server !== undefined) {
      const server = this.server;
      this.server = undefined;
      await new Promise((resolve) => server.close(() => resolve()));
    }
    try {
      const lease = readLeaseFile(this.leasePath);
      if (lease?.pid === process.pid && lease?.instance_id === this.info.instance_id) {
        writeLease(this.leasePath, {
          ...lease,
          status: 'stopped',
          stopped_at: Date.now(),
        });
      }
    } catch {
      this.log({ event: 'host_socket', op: 'close', result: 'error', error_code: 'LEASE_WRITE' });
    }
    try {
      const stat = fs.lstatSync(this.socketPath);
      if (stat.isSocket() && (this.socketIdentity === undefined
        || (stat.dev === this.socketIdentity.dev && stat.ino === this.socketIdentity.ino))) {
        fs.unlinkSync(this.socketPath);
      }
    } catch (error) {
      if (error?.code !== 'ENOENT') {
        this.log({ event: 'host_socket', op: 'close', result: 'error', error_code: 'SOCKET_UNLINK' });
      }
    }
    this.log({ event: 'host_socket', op: 'close', result: 'ok' });
  }
}
