export class FrameError extends Error {
  constructor(code, message) {
    super(message ?? code);
    this.name = 'FrameError';
    this.code = code;
  }
}

export function encodeFrame(value, maxFrameBytes) {
  let text;
  try {
    text = JSON.stringify(value);
  } catch {
    throw new FrameError('INVALID_JSON', 'frame value is not JSON serializable');
  }
  if (typeof text !== 'string') throw new FrameError('INVALID_JSON', 'frame value has no JSON representation');
  const body = Buffer.from(text, 'utf8');
  if (body.length === 0) throw new FrameError('EMPTY_FRAME', 'empty frame');
  if (body.length > maxFrameBytes) throw new FrameError('FRAME_TOO_LARGE', 'frame exceeds limit');
  const frame = Buffer.allocUnsafe(4 + body.length);
  frame.writeUInt32BE(body.length, 0);
  body.copy(frame, 4);
  return frame;
}

export class FrameDecoder {
  constructor(maxFrameBytes) {
    this.maxFrameBytes = maxFrameBytes;
    this.buffer = Buffer.alloc(0);
  }

  push(chunk) {
    if (!Buffer.isBuffer(chunk)) throw new FrameError('INVALID_CHUNK', 'chunk must be a Buffer');
    if (chunk.length === 0) return [];
    this.buffer = this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);
    const frames = [];
    while (this.buffer.length >= 4) {
      const length = this.buffer.readUInt32BE(0);
      if (length === 0) throw new FrameError('EMPTY_FRAME', 'zero-length frame');
      if (length > this.maxFrameBytes) throw new FrameError('FRAME_TOO_LARGE', 'frame exceeds limit');
      if (this.buffer.length < 4 + length) break;
      const body = this.buffer.subarray(4, 4 + length);
      this.buffer = this.buffer.subarray(4 + length);
      let value;
      try {
        value = JSON.parse(body.toString('utf8'));
      } catch {
        throw new FrameError('INVALID_JSON', 'frame body is not valid JSON');
      }
      if (value === null || typeof value !== 'object' || Array.isArray(value)) {
        throw new FrameError('INVALID_JSON', 'frame body must be an object');
      }
      frames.push(value);
    }
    return frames;
  }

  remaining() {
    return this.buffer.length;
  }
}

export function exactKeys(value, keys) {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return false;
  const actual = Object.keys(value);
  if (actual.length !== keys.length) return false;
  for (const key of keys) {
    if (!Object.prototype.hasOwnProperty.call(value, key)) return false;
  }
  return true;
}

export function nonEmptyString(value) {
  return typeof value === 'string' && value.length > 0;
}
