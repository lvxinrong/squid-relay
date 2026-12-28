// Local JSON mailbox helpers for RL-003. These read/write only the trial
// directory. They never touch credentials or start a model/client.

import { promises as fs } from 'node:fs';
import { createHash, randomUUID } from 'node:crypto';
import path from 'node:path';
import {
  dedupeLettersByLetterId,
  normalizeEnvelope,
  pendingLetters,
} from './relay-core.mjs';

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

async function readJsonIf(filePath, fallback = null) {
  const text = await readIf(filePath);
  return text === null ? fallback : JSON.parse(text);
}

function conflictError(letterId, fileName, cause = null) {
  const error = new Error(`letterId conflict: ${letterId}`);
  error.code = 'LETTER_ID_CONFLICT';
  error.letterId = letterId;
  error.fileName = fileName;
  if (cause) error.cause = cause;
  return error;
}

async function compareExistingLetter(filePath, fileName, letter) {
  let existing;
  try {
    const raw = await fs.readFile(filePath, 'utf8');
    existing = normalizeEnvelope(JSON.parse(raw));
  } catch (error) {
    throw conflictError(letter.letterId, fileName, error);
  }
  if (!sameJson(existing, letter)) {
    throw conflictError(letter.letterId, fileName);
  }
  return {
    created: false,
    duplicatePrevented: true,
    fileName,
    envelope: letter,
  };
}

export async function readInboxRecords(runDir) {
  const inboxDir = path.join(runDir, 'mailbox', 'inbox');
  let names = [];
  try {
    names = (await fs.readdir(inboxDir))
      .filter((name) => name.endsWith('.json'))
      .sort();
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const records = [];
  const invalid = [];
  for (const fileName of names) {
    const filePath = path.join(inboxDir, fileName);
    try {
      const raw = await fs.readFile(filePath, 'utf8');
      records.push({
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
  return { records, invalid };
}

export async function saveLetterUnique(runDir, rawLetter) {
  const letter = normalizeEnvelope(rawLetter);
  const inboxDir = path.join(runDir, 'mailbox', 'inbox');
  const runtimeDir = path.join(runDir, 'runtime');
  await fs.mkdir(inboxDir, { recursive: true, mode: 0o700 });
  await fs.mkdir(runtimeDir, { recursive: true, mode: 0o700 });
  const { records } = await readInboxRecords(runDir);
  const duplicate = records.find(
    (record) => record.envelope.letterId === letter.letterId
  );
  if (duplicate) {
    return compareExistingLetter(
      path.join(inboxDir, duplicate.fileName),
      duplicate.fileName,
      letter
    );
  }
  const safeId = letter.letterId.replace(/[^A-Za-z0-9._-]/g, '_');
  const fileName = `letter-${safeId}.json`;
  const filePath = path.join(inboxDir, fileName);
  try {
    await fs.access(filePath);
    return await compareExistingLetter(filePath, fileName, letter);
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }

  const text = `${JSON.stringify(letter, null, 2)}\n`;
  const tmpPath = path.join(
    runtimeDir,
    `mailbox-save-${process.pid}-${randomUUID()}.tmp`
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
      // A hard link is an atomic, exclusive creation of the final name. The
      // target is only visible after the complete, fsynced file exists.
      await fs.link(tmpPath, filePath);
    } catch (error) {
      if (error?.code === 'EEXIST') {
        return await compareExistingLetter(filePath, fileName, letter);
      }
      throw error;
    }
    return {
      created: true,
      duplicatePrevented: false,
      fileName,
      envelope: letter,
      sha256: sha256(text),
    };
  } finally {
    // Cleanup is safe while another concurrent writer has its own unique temp
    // file; no shared temp path is ever renamed or removed.
    await fs.rm(tmpPath, { force: true });
  }
}

async function readJsonFiles(dir) {
  let names = [];
  try {
    names = (await fs.readdir(dir)).filter((name) => name.endsWith('.json')).sort();
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const out = [];
  for (const fileName of names) {
    const raw = await fs.readFile(path.join(dir, fileName), 'utf8');
    let parsed = null;
    let parseError = null;
    try {
      parsed = JSON.parse(raw);
    } catch (error) {
      parseError = String(error?.message ?? error);
    }
    out.push({
      fileName,
      sha256: sha256(raw),
      content: parsed,
      ...(parseError ? { parseError } : {}),
    });
  }
  return out;
}

// Deterministic disk snapshot used by the local mailbox reader. Reopening the
// reader creates a new snapshot from disk; it never writes a receipt.
export async function snapshotMailbox(runDir, recipient) {
  const state =
    (await readJsonIf(path.join(runDir, 'runtime', 'proxy-state.json'), null)) ?? {
      receiveCount: 0,
      consumedLetterIds: [],
    };
  const { records, invalid } = await readInboxRecords(runDir);
  const deduped = dedupeLettersByLetterId(
    records.map((record) => record.envelope)
  );
  const consumed = new Set(state.consumedLetterIds ?? []);
  const pending = pendingLetters(deduped, state, recipient);
  const reports = await readJsonFiles(path.join(runDir, 'reports'));
  const outbox = await readJsonFiles(path.join(runDir, 'mailbox', 'outbox'));
  const workReceipts = outbox.filter(
    (record) => record.fileName !== 'close-ack.json'
  );
  const closeAckRecord =
    outbox.find((record) => record.fileName === 'close-ack.json') ?? null;
  const finishDecisionPath = path.join(
    runDir,
    'blackboard',
    'decision-finish.md'
  );
  const finishDecisionText = await readIf(finishDecisionPath);
  const supervisorResult = await readJsonIf(
    path.join(runDir, 'runtime', 'messenger-result.json'),
    null
  );

  return {
    recipient,
    proxyState: state,
    pendingLetters: pending,
    pendingCount: pending.length,
    letters: deduped.map((letter) => ({
      ...letter,
      consumed: consumed.has(letter.letterId),
    })),
    invalidInboxFiles: invalid,
    reports,
    workReceipts,
    closeAck: closeAckRecord,
    finishDecision: {
      path: 'blackboard/decision-finish.md',
      present: finishDecisionText !== null,
      sha256: finishDecisionText === null ? null : sha256(finishDecisionText),
    },
    supervisorResult,
    counts: {
      reports: reports.length,
      workReceipts: workReceipts.length,
      closeAck: closeAckRecord ? 1 : 0,
      pendingLetters: pending.length,
    },
  };
}
