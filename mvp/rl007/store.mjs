// RL-007 session storage and environment discovery. This module never reads or
// copies credentials. Only session-controller.mjs does that, and only when the
// 老墨 explicitly runs `study.mjs start`.

import { constants as fsConstants, promises as fs } from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import os from 'node:os';
import path from 'node:path';
import { normalizeTaskBindings } from '../rl003/relay-core.mjs';
import {
  DEFAULT_LIMITS,
  DEFAULT_TASK_ID,
  HARD_LIMITS,
  SENDER_KIND,
  SENDER_LABEL,
  SENDER_NOTE,
  STUDY_RECIPIENT,
} from './config.mjs';

export const SESSION_SCHEMA = 'relay-rl007-session/v1';
export const STATE_SCHEMA = 'relay-rl007-session-state/v1';
export const CONFIG_FILE = 'session-config.json';
export const STATE_FILE = 'session-state.json';
export const DEFAULT_DSH_EXECUTABLE =
  '/Applications/DeepSeek Harness.app/Contents/MacOS/DeepSeek Harness';
export const DEFAULT_DSH_INSTALL_DIR =
  '/Applications/DeepSeek Harness.app/Contents/Resources/app.asar/dsh/node_modules/@deepseek-ai/dsh';

export const sha256 = (text) => createHash('sha256').update(text).digest('hex');
export const CANONICAL = (value) => {
  if (Array.isArray(value)) return value.map(CANONICAL);
  if (value && typeof value === 'object') {
    const out = {};
    for (const key of Object.keys(value).sort()) out[key] = CANONICAL(value[key]);
    return out;
  }
  return value;
};
export const SAME_JSON = (left, right) =>
  JSON.stringify(CANONICAL(left)) === JSON.stringify(CANONICAL(right));

export async function readIf(filePath, fallback = null) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return fallback;
    throw error;
  }
}
export async function readJsonIf(filePath, fallback = null) {
  const raw = await readIf(filePath);
  return raw === null ? fallback : JSON.parse(raw);
}
export async function writeAtomic(filePath, content, mode = 0o600) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const tmp = `${filePath}.tmp-${process.pid}-${Date.now()}-${randomBytes(4).toString('hex')}`;
  const handle = await fs.open(tmp, 'w', mode);
  try {
    await handle.writeFile(content, 'utf8');
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fs.rename(tmp, filePath);
}
export async function writeJson(filePath, value, mode = 0o600) {
  await writeAtomic(filePath, `${JSON.stringify(value, null, 2)}\n`, mode);
}
export async function appendJsonl(filePath, value) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.appendFile(filePath, `${JSON.stringify(value)}\n`, 'utf8');
}
export function resolveInside(base, relative) {
  if (typeof relative !== 'string' || relative.trim() === '') {
    throw new Error('a relative path is required');
  }
  if (path.isAbsolute(relative)) {
    throw new Error('path must be relative to the board');
  }
  const root = path.resolve(base);
  const resolved = path.resolve(root, relative);
  if (resolved !== root && !resolved.startsWith(`${root}${path.sep}`)) {
    throw new Error(`path escapes its root: ${relative}`);
  }
  return resolved;
}
export async function listNames(dir) {
  try {
    return (await fs.readdir(dir)).sort();
  } catch (error) {
    if (error?.code === 'ENOENT') return [];
    throw error;
  }
}
export async function pathExists(filePath) {
  try {
    await fs.access(filePath);
    return true;
  } catch {
    return false;
  }
}
export function processAlive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if (error?.code === 'ESRCH') return false;
    if (error?.code === 'EPERM') return true;
    throw error;
  }
}

export async function resolveDsh({ executable = null, installDir = null } = {}) {
  const executableCandidates = [
    executable,
    process.env.DSH_NODE_EXECUTABLE,
    DEFAULT_DSH_EXECUTABLE,
  ].filter(Boolean);
  const installCandidates = [
    installDir,
    process.env.DSH_INSTALL_DIR,
    DEFAULT_DSH_INSTALL_DIR,
  ].filter(Boolean);
  let resolvedExecutable = null;
  for (const candidate of executableCandidates) {
    try {
      await fs.access(candidate, fsConstants.X_OK);
      resolvedExecutable = path.resolve(candidate);
      break;
    } catch {
      // try the next candidate
    }
  }
  let resolvedInstall = null;
  let version = null;
  let versionSource = null;
  const electronProbe = (candidate, electron) => {
    const script = [
      'const fs=require("fs");',
      `const p=${JSON.stringify(path.join(candidate, 'package.json'))};`,
      `const b=${JSON.stringify(path.join(candidate, 'lib', 'bin.js'))};`,
      'if(!fs.existsSync(b)) process.exit(3);',
      'process.stdout.write(JSON.parse(fs.readFileSync(p,"utf8")).version);',
    ].join('');
    try {
      const cleanEnv = {};
      for (const [key, value] of Object.entries(process.env)) {
        if (key.startsWith('DSH_')) continue;
        if (key === 'DEEPSEEK_API_KEY' || key === 'DEEPSEEK_BASE_URL') continue;
        cleanEnv[key] = value;
      }
      cleanEnv.ELECTRON_RUN_AS_NODE = '1';
      return execFileSync(electron, ['-e', script], {
        env: cleanEnv,
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'pipe'],
        timeout: 20_000,
      }).trim();
    } catch {
      return null;
    }
  };
  for (const candidate of installCandidates) {
    let filesystemVersion = null;
    let filesystemManifest = false;
    try {
      filesystemVersion = JSON.parse(
        await fs.readFile(path.join(candidate, 'package.json'), 'utf8')
      ).version;
      filesystemManifest = true;
    } catch (error) {
      if (error?.code !== 'ENOTDIR' && error?.code !== 'ENOENT') throw error;
    }
    if (filesystemManifest) {
      if (!await pathExists(path.join(candidate, 'lib', 'bin.js'))) continue;
      version = filesystemVersion;
      versionSource = 'filesystem';
      resolvedInstall = path.resolve(candidate);
      break;
    }
    // The installed app may keep DSH inside app.asar. Ordinary Node cannot
    // traverse the archive, but the DSH Electron runtime can. Probe it read-only.
    const asarIndex = candidate.indexOf('.asar');
    if (asarIndex >= 0 && resolvedExecutable) {
      const asarPath = candidate.slice(0, asarIndex + '.asar'.length);
      if (await pathExists(asarPath)) {
        const probed = electronProbe(candidate, resolvedExecutable);
        if (probed) {
          version = probed;
          versionSource = 'electron-asar-probe';
          resolvedInstall = path.resolve(candidate);
          break;
        }
      }
    }
  }
  if (!resolvedExecutable) {
    throw new Error(
      'DSH executable not found. Pass --dsh-executable or install the app at the standard path.'
    );
  }
  if (!resolvedInstall) {
    throw new Error(
      'DSH install directory not found. Pass --dsh-install-dir or install the app at the standard path.'
    );
  }
  return {
    executable: resolvedExecutable,
    installDir: resolvedInstall,
    version,
    versionSource,
  };
}

export function normalizeLimits(overrides = {}) {
  const limits = {
    sessionSeconds: Number(
      overrides.sessionSeconds ?? DEFAULT_LIMITS.sessionSeconds
    ),
    receiveWaitSeconds: Number(
      overrides.receiveWaitSeconds ?? DEFAULT_LIMITS.receiveWaitSeconds
    ),
    maxToolCalls: Number(
      overrides.maxToolCalls ?? DEFAULT_LIMITS.maxToolCalls
    ),
    maxReceiveCalls: Number(
      overrides.maxReceiveCalls ?? DEFAULT_LIMITS.maxReceiveCalls
    ),
    waitReceiptSeconds: Number(
      overrides.waitReceiptSeconds ?? DEFAULT_LIMITS.waitReceiptSeconds
    ),
  };
  const isPositiveInt = (value) => Number.isInteger(value) && value > 0;
  for (const [key, value] of Object.entries(limits)) {
    if (!isPositiveInt(value)) {
      throw new Error(`limit ${key} must be a positive integer`);
    }
  }
  if (limits.sessionSeconds > HARD_LIMITS.sessionSeconds) {
    throw new Error(
      `sessionSeconds must be <= ${HARD_LIMITS.sessionSeconds} (30 minutes)`
    );
  }
  if (limits.receiveWaitSeconds > HARD_LIMITS.receiveWaitSeconds) {
    throw new Error(
      `receiveWaitSeconds must be <= ${HARD_LIMITS.receiveWaitSeconds} (proven 10-minute window)`
    );
  }
  return limits;
}

export function deciderFor(session) {
  if (session.simulation === true) {
    return {
      label: '离线模拟上级（非老墨）',
      kind: 'offline-simulation',
      isHuman: false,
      isDean: false,
      note: 'Offline drill only; this is not the real 老墨 session.',
    };
  }
  return {
    label: SENDER_LABEL,
    kind: SENDER_KIND,
    isHuman: false,
    isDean: false,
    note: SENDER_NOTE,
  };
}
export function senderFor(session) {
  return deciderFor(session).label;
}

export async function boardIsFreshForTrial(board) {
  const checks = {};
  for (const [name, relative] of [
    ['inboxEmpty', 'inbox'],
    ['outboxEmpty', 'outbox'],
    ['reportsEmpty', 'reports'],
    ['reviewsEmpty', 'reviews'],
  ]) {
    const names = (await listNames(path.join(board, relative))).filter((entry) =>
      entry.endsWith('.json') || entry.endsWith('.md')
    );
    checks[name] = names.length === 0;
  }
  return checks;
}

export async function initSession({
  liveDir,
  board,
  decisionsDir = null,
  runtimeEvidenceDir = null,
  taskId = DEFAULT_TASK_ID,
  limits = {},
  simulation = false,
  dshExecutable = null,
  dshInstallDir = null,
  credentialsSource = null,
}) {
  const live = path.resolve(liveDir);
  const boardPath = path.resolve(board);
  const parent = path.dirname(boardPath);
  const decisions = path.resolve(decisionsDir ?? path.join(parent, 'decisions'));
  const runtimeEvidence = path.resolve(
    runtimeEvidenceDir ?? path.join(parent, 'runtime')
  );
  if ((await pathExists(live)) && (await listNames(live)).length > 0) {
    throw new Error(`live dir is not empty: ${live}`);
  }
  const requiredDirs = ['materials', 'reports', 'reviews', 'evidence', 'inbox', 'outbox'];
  for (const relative of requiredDirs) {
    if (!(await pathExists(path.join(boardPath, relative)))) {
      throw new Error(`trial board lacks directory ${relative}: ${boardPath}`);
    }
  }
  const freshness = await boardIsFreshForTrial(boardPath);
  for (const [name, ok] of Object.entries(freshness)) {
    if (!ok) throw new Error(`trial board is not fresh: ${name}`);
  }
  const existingDecisions = (await listNames(decisions)).filter((name) =>
    /^decision-\d+\.json$/.test(name)
  );
  if (existingDecisions.length > 0) {
    throw new Error('decision directory already contains a trial');
  }
  if (!taskId || typeof taskId !== 'string') throw new Error('taskId is required');
  const normalizedLimits = normalizeLimits(limits);
  const dsh = simulation
    ? {
        executable: null,
        installDir: null,
        version: null,
        versionSource: 'skipped-for-offline-simulation',
      }
    : await resolveDsh({
        executable: dshExecutable,
        installDir: dshInstallDir,
      });
  const credentials =
    credentialsSource ??
    process.env.DSH_CREDENTIALS_SOURCE ??
    path.join(os.homedir(), '.dsh', '.credentials.yaml');
  const createdAtEpoch = Date.now();
  const sessionId = `rl007-${createdAtEpoch}-${randomBytes(3).toString('hex')}`;
  const config = {
    schema: SESSION_SCHEMA,
    sessionId,
    taskId,
    recipient: STUDY_RECIPIENT,
    board: boardPath,
    decisions: decisions,
    runtimeEvidence: runtimeEvidence,
    liveDir: live,
    limits: normalizedLimits,
    dsh,
    credentialsSource: path.resolve(credentials),
    simulation: simulation === true,
    createdAtEpoch,
    createdAt: new Date(createdAtEpoch).toISOString(),
    promptVersion: 'rl007-protocol-v1',
  };
  for (const dir of [
    live,
    path.join(live, 'proxy-runtime'),
    path.join(live, 'observed'),
    path.join(live, 'control'),
    path.join(live, 'private'),
    path.join(live, 'dsh-home'),
    decisions,
    runtimeEvidence,
  ]) {
    await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  }
  const binding = {
    version: 2,
    recipient: STUDY_RECIPIENT,
    tasks: [{ taskId, workRounds: [] }],
  };
  normalizeTaskBindings(binding, STUDY_RECIPIENT);
  await writeJson(
    path.join(live, 'proxy-runtime', 'task-bindings.json'),
    binding
  );
  await writeJson(path.join(live, CONFIG_FILE), config);
  const state = {
    schema: STATE_SCHEMA,
    sessionId,
    taskId,
    phase: 'prepared',
    createdAtEpoch,
    startedAtEpoch: null,
    deadlineEpoch: null,
    endedAtEpoch: null,
    endReason: null,
    controllerPid: null,
    dshPid: null,
    dshExit: null,
    initialPromptCount: 0,
    toolCallCount: 0,
    receiveCallCount: 0,
    simulation: simulation === true,
  };
  await writeJson(path.join(live, STATE_FILE), state);
  return { config, state };
}

export async function readSession(liveDir) {
  const live = path.resolve(liveDir);
  const config = await readJsonIf(path.join(live, CONFIG_FILE), null);
  if (!config) {
    throw new Error(
      `session-config.json not found under ${live}; run init-session first`
    );
  }
  const state =
    (await readJsonIf(path.join(live, STATE_FILE), null)) ?? {
      schema: STATE_SCHEMA,
      phase: 'prepared',
      controllerPid: null,
    };
  return { liveDir: live, ...config, state };
}

export async function readProxyState(liveDir) {
  return (await readJsonIf(
    path.join(liveDir, 'proxy-runtime', 'proxy-state.json'),
    null
  )) ?? {
    receiveCount: 0,
    consumedLetterIds: [],
    maxDeliveredWorkRound: 0,
    finished: false,
    tasks: {},
  };
}

export function credentialsCopyPath(liveDir) {
  return path.join(liveDir, 'private', '.credentials.yaml');
}
export function controllerLogPath(liveDir) {
  return path.join(liveDir, 'controller.log');
}
