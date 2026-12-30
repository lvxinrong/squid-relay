import { randomUUID } from 'node:crypto';
import { exactKeys, nonEmptyString } from './framing.js';

export const SIGNAL_KIND = 'squid-relay';
export const MODE_DISPATCH = 'dispatch';
export const MODE_RESUME = 'resume';
export const RESUME_CONTINUATION_TEXT = '请继续完成之前的任务。';

const SOURCE_KEYS = ['kind', 'mode', 'dispatch_id'];
const MATERIAL_KEYS = ['task_id', 'round_id', 'version', 'body', 'attachment_refs'];
const ACCEPTED_KEYS = ['binding_id', 'dispatch_id', 'resume', 'material'];

export function signalText(mode, dispatchId) {
  return '[squid-relay] mode=' + mode + ' dispatch_id=' + dispatchId;
}

export function buildSignalMessage(mode, dispatchId, id = randomUUID()) {
  if ((mode !== MODE_DISPATCH && mode !== MODE_RESUME) || !nonEmptyString(dispatchId) || !nonEmptyString(id)) {
    throw new Error('invalid signal parameters');
  }
  return Object.freeze({
    id,
    role: 'user',
    content: Object.freeze([Object.freeze({ type: 'text', text: signalText(mode, dispatchId) })]),
    source: Object.freeze({ kind: SIGNAL_KIND, mode, dispatch_id: dispatchId }),
  });
}

export function isRelayMessage(message) {
  return message !== null && typeof message === 'object'
    && message.source !== null && typeof message.source === 'object'
    && message.source.kind === SIGNAL_KIND;
}

export function parseSignal(message) {
  if (message === null || typeof message !== 'object' || Array.isArray(message)) return undefined;
  if (!exactKeys(message, ['id', 'role', 'content', 'source'])) return undefined;
  if (message.role !== 'user' || !nonEmptyString(message.id) || !Array.isArray(message.content)) return undefined;
  if (!exactKeys(message.source, SOURCE_KEYS)) return undefined;
  const { mode, dispatch_id: dispatchId } = message.source;
  if ((mode !== MODE_DISPATCH && mode !== MODE_RESUME) || !nonEmptyString(dispatchId)) return undefined;
  if (message.content.length !== 1) return undefined;
  const block = message.content[0];
  if (block === null || typeof block !== 'object' || Array.isArray(block)) return undefined;
  if (!exactKeys(block, ['type', 'text']) || block.type !== 'text' || block.text !== signalText(mode, dispatchId)) {
    return undefined;
  }
  return {
    id: message.id,
    mode,
    dispatchId,
  };
}

export function buildModelMessage(signalMessage, mode, dispatchId, text) {
  if (!nonEmptyString(text)) throw new Error('model message text is empty');
  return Object.freeze({
    id: signalMessage.id,
    role: 'user',
    content: Object.freeze([Object.freeze({ type: 'text', text })]),
    source: Object.freeze({ kind: SIGNAL_KIND, mode, dispatch_id: dispatchId }),
  });
}

function validMaterial(material) {
  if (material === null || typeof material !== 'object' || Array.isArray(material)) return { ok: false, reason: 'material_missing' };
  const keys = Object.keys(material);
  for (const key of keys) {
    if (!MATERIAL_KEYS.includes(key)) return { ok: false, reason: 'material_shape' };
  }
  for (const key of ['task_id', 'round_id', 'version']) {
    if (!nonEmptyString(material[key])) return { ok: false, reason: 'revision_missing' };
  }
  if (typeof material.body !== 'string' || material.body.trim().length === 0) {
    return { ok: false, reason: 'body_missing' };
  }
  if (material.attachment_refs !== undefined) {
    if (!Array.isArray(material.attachment_refs)) return { ok: false, reason: 'attachments_invalid' };
    if (material.attachment_refs.length > 0) return { ok: false, reason: 'attachments_unverifiable' };
  }
  return { ok: true, material };
}

export function validateAcceptance(mode, delivery, response) {
  if (response === null || typeof response !== 'object' || Array.isArray(response)) {
    return { ok: false, reportKind: 'injection_blocked', reason: 'accept_shape' };
  }
  for (const key of Object.keys(response)) {
    if (!ACCEPTED_KEYS.includes(key)) return { ok: false, reportKind: 'injection_blocked', reason: 'accept_shape' };
  }
  if (response.binding_id !== delivery.binding_id || response.dispatch_id !== delivery.dispatch_id) {
    return { ok: false, reportKind: 'injection_blocked', reason: 'delivery_mismatch' };
  }
  if (typeof response.resume !== 'boolean') {
    return { ok: false, reportKind: 'injection_blocked', reason: 'resume_flag_invalid' };
  }
  if (mode === MODE_RESUME) {
    if (response.resume !== true) return { ok: false, reportKind: 'injection_blocked', reason: 'mode_mismatch' };
    if (response.material !== undefined && response.material !== null) {
      return { ok: false, reportKind: 'injection_blocked', reason: 'unexpected_material' };
    }
    return { ok: true, material: undefined };
  }
  if (response.resume !== false) return { ok: false, reportKind: 'injection_blocked', reason: 'mode_mismatch' };
  if (response.material === undefined || response.material === null) {
    return { ok: false, reportKind: 'injection_blocked', reason: 'material_missing' };
  }
  const checked = validMaterial(response.material);
  if (!checked.ok) return { ok: false, reportKind: 'injection_blocked', reason: checked.reason };
  return { ok: true, material: checked.material };
}
