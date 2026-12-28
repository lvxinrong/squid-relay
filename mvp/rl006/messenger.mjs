// RL-006 local messenger helpers. This module validates envelope shape,
// stores/reads letters, and records who asked for a letter. It deliberately
// does not import rules.mjs and does not judge report content, approve, request
// rework, or suspend work. Decisions belong to the trial supervisor (scripted
// rehearsal) or a human using pilot-cli.mjs.

import { createHash, randomUUID } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import {
  dedupeLettersByLetterId,
  envelopeHasOnlyAllowedFields,
  normalizeEnvelope,
  pendingLetters,
} from '../rl003/relay-core.mjs';

const sha256 = (text) => createHash('sha256').update(text).digest('hex');
const canonical = (value) => {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) out[key] = canonical(value[key]);
    return out;
  }
  return value;
};
const sameJson = (left, right) =>
  JSON.stringify(canonical(left)) === JSON.stringify(canonical(right));
async function readIf(filePath, fallback = null) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return fallback;
    throw error;
  }
}

export async function readPilotLetters(pilotDir) {
  const inboxDir = path.join(pilotDir, 'inbox');
  let names = [];
  try {
    names = (await fs.readdir(inboxDir))
      .filter((name) => name.endsWith('.json'))
      .sort();
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const letters = [];
  const invalid = [];
  for (const fileName of names) {
    try {
      const raw = await fs.readFile(path.join(inboxDir, fileName), 'utf8');
      letters.push({
        fileName,
        envelope: normalizeEnvelope(JSON.parse(raw)),
        sha256: sha256(raw),
      });
    } catch (error) {
      invalid.push({
        fileName,
        error: String(error?.message ?? error).slice(0, 200),
      });
    }
  }
  return { letters, invalid };
}

export async function readProxyState(runtimeDir) {
  const raw = await readIf(path.join(runtimeDir, 'proxy-state.json'), null);
  return raw === null
    ? { receiveCount: 0, consumedLetterIds: [], maxDeliveredWorkRound: 0, finished: false }
    : JSON.parse(raw);
}

export async function pilotPendingLetters(pilotDir, runtimeDir, recipient) {
  const { letters } = await readPilotLetters(pilotDir);
  const state = await readProxyState(runtimeDir);
  return pendingLetters(
    dedupeLettersByLetterId(letters.map((record) => record.envelope)),
    state,
    recipient
  );
}

function conflictError(letterId, fileName, cause = null) {
  const error = new Error(`letterId conflict: ${letterId}`);
  error.code = 'LETTER_ID_CONFLICT';
  error.letterId = letterId;
  error.fileName = fileName;
  if (cause) error.cause = cause;
  return error;
}
async function compareExisting(filePath, fileName, letter) {
  let existing;
  try {
    existing = normalizeEnvelope(
      JSON.parse(await fs.readFile(filePath, 'utf8'))
    );
  } catch (error) {
    throw conflictError(letter.letterId, fileName, error);
  }
  if (!sameJson(existing, letter)) {
    throw conflictError(letter.letterId, fileName);
  }
  return { created: false, duplicatePrevented: true, fileName, envelope: letter };
}
async function appendMessengerLog(pilotDir, record) {
  await fs.appendFile(
    path.join(pilotDir, 'messenger-log.jsonl'),
    `${JSON.stringify(record)}\n`,
    'utf8'
  );
}

// Save one minimal-envelope letter into pilot/inbox. `sender` is a display
// label such as "scripted-trial-supervisor (drill; not 老墨)" or a human's
// name. This function never interprets report/review quality.
export async function savePilotLetter({
  pilotDir,
  letter,
  sender,
  tempDir = null,
  requireMaterial = true,
}) {
  if (typeof sender !== 'string' || sender.trim() === '') {
    throw new Error('sender label is required for the messenger log');
  }
  if (!envelopeHasOnlyAllowedFields(letter)) {
    const error = new Error('letter envelope has missing or extra fields');
    error.code = 'INVALID_LETTER_ENVELOPE';
    throw error;
  }
  const normalized = normalizeEnvelope(letter);
  if (requireMaterial) {
    const materialPath = path.join(pilotDir, normalized.material);
    try {
      await fs.access(materialPath);
    } catch {
      const error = new Error(
        `referenced material does not exist in pilot: ${normalized.material}`
      );
      error.code = 'MATERIAL_NOT_FOUND';
      throw error;
    }
  }
  const inboxDir = path.join(pilotDir, 'inbox');
  await fs.mkdir(inboxDir, { recursive: true, mode: 0o700 });
  const safeId = normalized.letterId.replace(/[^A-Za-z0-9._-]/g, '_');
  const fileName = `letter-${safeId}.json`;
  const filePath = path.join(inboxDir, fileName);
  const text = `${JSON.stringify(normalized, null, 2)}\n`;
  const logBase = {
    at: new Date().toISOString(),
    atEpoch: Date.now(),
    sender,
    letterId: normalized.letterId,
    kind: normalized.kind,
    taskId: normalized.taskId,
    round: normalized.round,
    material: normalized.material,
    sha256: sha256(text),
  };
  try {
    await fs.access(filePath);
    const result = await compareExisting(filePath, fileName, normalized);
    await appendMessengerLog(pilotDir, {
      ...logBase,
      event: 'duplicate_prevented',
      created: false,
    });
    return result;
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const tmpBase = tempDir ?? inboxDir;
  await fs.mkdir(tmpBase, { recursive: true, mode: 0o700 });
  const tmpPath = path.join(
    tmpBase,
    `pilot-letter-${process.pid}-${randomUUID()}.tmp`
  );
  try {
    const handle = await fs.open(tmpPath, 'wx', 0o600);
    try {
      await handle.writeFile(text, 'utf8');
      await handle.sync();
    } finally {
      await handle.close();
    }
    try {
      await fs.link(tmpPath, filePath);
    } catch (error) {
      if (error?.code === 'EEXIST') {
        const result = await compareExisting(filePath, fileName, normalized);
        await appendMessengerLog(pilotDir, {
          ...logBase,
          event: 'duplicate_prevented',
          created: false,
        });
        return result;
      }
      throw error;
    }
    await appendMessengerLog(pilotDir, {
      ...logBase,
      event: 'letter_saved',
      created: true,
    });
    return {
      created: true,
      duplicatePrevented: false,
      fileName,
      envelope: normalized,
      sha256: sha256(text),
    };
  } finally {
    await fs.rm(tmpPath, { force: true });
  }
}
