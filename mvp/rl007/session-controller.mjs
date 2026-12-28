#!/usr/bin/env node
// RL-007 single-employee session controller.
//
// This file is executed only by the explicit, human-run `study.mjs start`
// command. It launches one DSH headless session with an isolated DSH_HOME,
// monitors the stated limits and the explicit hold request, and cleans up the
// credential copy. It never makes a work/acceptance decision, never sends a
// task letter, never restarts a session, and never rebinds deliveries.

import { createHash } from 'node:crypto';
import { spawn, execFileSync } from 'node:child_process';
import { constants as fsConstants, createWriteStream } from 'node:fs';
import { promises as fs } from 'node:fs';
import { once } from 'node:events';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';
import {
  CONFIG_FILE,
  STATE_FILE,
  appendJsonl,
  controllerLogPath,
  credentialsCopyPath,
  deciderFor,
  processAlive,
  readSession,
  resolveInside,
  sha256,
  writeAtomic,
  writeJson,
} from './store.mjs';
import {
  readDecisionRecords,
  deriveLedger,
} from './decisions.mjs';
import { initialPrompt, initialPromptMeta } from './protocol.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const iso = (ms = Date.now()) => new Date(ms).toISOString();

function readCommand(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return null;
  try {
    return execFileSync('ps', ['-ww', '-p', String(pid), '-o', 'command='], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    }).trim();
  } catch {
    return null;
  }
}
function commandContains(pid, needle) {
  const command = readCommand(pid);
  return typeof command === 'string' && command.includes(needle);
}

async function acquireControllerLock(live) {
  const lockPath = path.join(live, 'control', 'controller.lock');
  await fs.mkdir(path.dirname(lockPath), { recursive: true });
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      const handle = await fs.open(lockPath, 'wx', 0o600);
      await handle.writeFile(
        `${JSON.stringify({ pid: process.pid, atEpoch: Date.now() })}\n`
      );
      await handle.close();
      return lockPath;
    } catch (error) {
      if (error?.code !== 'EEXIST') throw error;
      let holder = null;
      try {
        holder = JSON.parse(await fs.readFile(lockPath, 'utf8'));
      } catch {
        holder = null;
      }
      if (holder?.pid && processAlive(holder.pid)) {
        throw new Error(
          `a controller is already running for this live dir (pid ${holder.pid})`
        );
      }
      await fs.rm(lockPath, { force: true });
    }
  }
  throw new Error('could not acquire controller lock');
}

function buildOverlay({
  credentialsCopy,
  board,
  proxyRuntimeDir,
  recipient,
  maxWaitMs,
  maxReceiveCalls,
}) {
  return [
    '# Temporary isolated overlay for the RL-007 single-employee trial.',
    '- id: credentials',
    '  disabled: false',
    '  config:',
    `    path: ${JSON.stringify(credentialsCopy)}`,
    '    watch: false',
    '- id: authorization',
    '  disabled: false',
    '- id: deepseek-account',
    '  disabled: false',
    '- id: agent-default-model',
    '  config:',
    '    provider: deepseek-account',
    '    model: deepseek-flash',
    '- insert:',
    '    - id: relay-rl007-mvp',
    "      name: '@deepseek-ai/dsh-mcp-client'",
    '      config:',
    '        serverName: relay',
    '        transport: stdio',
    `        command: ${JSON.stringify(process.execPath)}`,
    '        args:',
    `          - ${JSON.stringify(path.join(here, '..', 'rl003', 'proxy.mjs'))}`,
    `        cwd: ${JSON.stringify(board)}`,
    '        env:',
    `          RELAY_RUN_DIR: ${JSON.stringify(board)}`,
    `          RELAY_RUNTIME_DIR: ${JSON.stringify(proxyRuntimeDir)}`,
    `          RELAY_INBOX_DIR: ${JSON.stringify(path.join(board, 'inbox'))}`,
    `          RELAY_RECIPIENT: ${JSON.stringify(recipient)}`,
    `          RELAY_MAX_WAIT_MS: ${JSON.stringify(String(maxWaitMs))}`,
    `          RELAY_MAX_RECEIVE_CALLS: ${JSON.stringify(String(maxReceiveCalls))}`,
    `        toolCallTimeoutMs: ${maxWaitMs + 60_000}`,
    '        startupTimeoutMs: 30000',
    '        failOnStartupError: true',
    '        reconnect:',
    '          enabled: false',
    '',
  ].join('\n');
}

function dependencyPresent() {
  try {
    execFileSync(
      process.execPath,
      [
        '-e',
        `require.resolve('@modelcontextprotocol/server', {paths: [${JSON.stringify(
          path.resolve(here, '..')
        )}]});`,
      ],
      { stdio: 'ignore' }
    );
    return true;
  } catch {
    return false;
  }
}

export async function runController(liveDir, { logToConsole = true, mode = 'detached' } = {}) {
  const live = path.resolve(liveDir);
  let session = await readSession(live);
  if (session.simulation === true) {
    throw new Error('this controller refuses an offline simulation session');
  }
  if (session.state.phase !== 'prepared') {
    throw new Error(
      `session is not prepared (phase=${session.state.phase}); a new live dir is required`
    );
  }
  const lockPath = await acquireControllerLock(live);
  session = await readSession(live);
  if (session.state.phase !== 'prepared') {
    await fs.rm(lockPath, { force: true });
    throw new Error(`session is no longer prepared (phase=${session.state.phase})`);
  }

  const {
    board,
    recipient,
    taskId,
    limits,
    dsh,
  } = session;
  const proxyRuntimeDir = path.join(live, 'proxy-runtime');
  const overlayPath = path.join(live, 'dsh-mcp-overlay.yml');
  const promptPath = path.join(live, 'initial-prompt.txt');
  const observedDir = path.join(live, 'observed');
  const controlDir = path.join(live, 'control');
  const privateDir = path.join(live, 'private');
  const credentialsCopy = credentialsCopyPath(live);
  const logPath = controllerLogPath(live);
  const eventsPath = path.join(observedDir, 'controller-events.jsonl');
  const stderrPath = path.join(observedDir, 'dsh-stderr.log');
  const nonJsonPath = path.join(observedDir, 'dsh-nonjson.log');
  const observedPath = path.join(observedDir, 'dsh-events-observed.jsonl');

  let state = { ...session.state };
  let endRequest = null;
  let child = null;
  let childExit = null;
  let exitInfo = null;
  let stdoutRl = null;
  let stderrStream = null;
  let nonJsonStream = null;
  let observedStream = null;
  let exitResolve = null;
  const exitPromise = new Promise((resolve) => {
    exitResolve = resolve;
  });
  const sessionRefs = new Set();
  const receiveToolName = /__receive$/;
  let stopSeen = false;
  let stopRejectedLogged = false;
  let signalHandled = false;
  let failure = null;
  let lockReleased = false;
  let timerFired = false;
  let terminationStartedAt = null;
  let persistentStateQueue = Promise.resolve();
  let eventQueue = Promise.resolve();
  let logQueue = Promise.resolve();
  let finishEventWritten = false;

  const logLine = (message) => {
    const line = `[${iso()}] ${message}\n`;
    logQueue = logQueue
      .then(() => fs.appendFile(logPath, line, { encoding: 'utf8', mode: 0o600 }))
      .catch(() => {});
    if (logToConsole) console.log(message);
    return logQueue;
  };
  const event = (name, fields = {}) => {
    eventQueue = eventQueue
      .then(() =>
        appendJsonl(eventsPath, {
          at: iso(),
          atEpoch: Date.now(),
          event: name,
          taskId,
          ...fields,
        })
      )
      .catch(() => {});
    return eventQueue;
  };
  const persist = () => {
    persistentStateQueue = persistentStateQueue
      .then(() =>
        writeJson(path.join(live, STATE_FILE), state)
      )
      .catch((error) => logLine(`state write failed: ${error.message}`));
    return persistentStateQueue;
  };
  const setEndRequest = (phase, reason, extra = {}) => {
    if (endRequest) return;
    endRequest = { phase, reason, ...extra };
    event('end_requested', { phase, reason, ...extra });
  };
  const onSignal = (signal) => {
    if (signalHandled) return;
    signalHandled = true;
    setEndRequest('ended', 'controller_signal', { signal });
    logLine(`received ${signal}; stopping the one owned session without acceptance`);
  };
  const requestEnd = (reason, extra = {}) => {
    setEndRequest('ended', reason, extra);
  };
  const observeProxyPid = async (includeEvents = false) => {
    if (state.proxyPid && processAlive(state.proxyPid)) return;
    let waitingPid = null;
    try {
      const waiting = JSON.parse(
        await fs.readFile(path.join(proxyRuntimeDir, 'proxy-waiting.json'), 'utf8')
      );
      if (
        Number.isInteger(waiting.pid) &&
        processAlive(waiting.pid)
      ) {
        waitingPid = waiting.pid;
      }
    } catch {
      // The Proxy may not have written its waiting record yet.
    }
    if (waitingPid) {
      state.proxyPid = waitingPid;
      await event('proxy_waiting_pid_observed', {
        pid: waitingPid,
        source: 'proxy-waiting.json',
      });
      persist();
      return;
    }
    if (!includeEvents) return;
    // Stop can arrive before the 250ms monitor loop first reads the waiting
    // record. proxy-events.jsonl stores the real Proxy PID on every event and
    // lives only in this session's private runtime directory. Use it as a
    // final, command-verified attribution fallback.
    try {
      const lines = (await fs.readFile(
        path.join(proxyRuntimeDir, 'proxy-events.jsonl'),
        'utf8'
      ))
        .split('\n')
        .filter(Boolean);
      for (let index = lines.length - 1; index >= 0; index -= 1) {
        const entry = JSON.parse(lines[index]);
        if (
          Number.isInteger(entry.pid) &&
          processAlive(entry.pid) &&
          commandContains(entry.pid, path.resolve(here, '..', 'rl003', 'proxy.mjs'))
        ) {
          state.proxyPid = entry.pid;
          await event('proxy_pid_observed_from_events', {
            pid: entry.pid,
            source: 'proxy-events.jsonl',
          });
          persist();
          return;
        }
      }
    } catch {
      // No event log or no live matching Proxy.
    }
  };
  const killChild = (signal = 'SIGTERM') => {
    if (child && child.exitCode === null && child.signalCode === null) {
      try {
        child.kill(signal);
      } catch (error) {
        logLine(`kill ${signal} failed: ${error.message}`);
      }
    }
  };

  const startedAtMs = Date.now();
  state = {
    ...state,
    phase: 'starting',
    controllerPid: process.pid,
    controllerMode: mode,
    controllerStartedAtEpoch: startedAtMs,
    startedAtEpoch: startedAtMs,
    deadlineEpoch: startedAtMs + limits.sessionSeconds * 1000,
    endedAtEpoch: null,
    endReason: null,
    error: null,
    credentialsCopyPresent: true,
    toolCallLimitHit: false,
    receiveCallLimitHit: false,
    sessionTimeLimitHit: false,
    initialPromptCount: 0,
    initialPromptSha256: null,
    toolCallCount: 0,
    receiveCallCount: 0,
    observedSessionRefs: [],
    observedSessionEventCount: 0,
    proxyPid: null,
    proxyCleanup: null,
    dshExit: null,
    controllerPidFinal: null,
  };
  process.on('SIGINT', onSignal);
  process.on('SIGTERM', onSignal);

  try {
    await fs.mkdir(observedDir, { recursive: true, mode: 0o700 });
    await event('controller_started', {
      mode,
      limits,
      dshVersion: dsh?.version ?? null,
      dshVersionSource: dsh?.versionSource ?? null,
      client:
        'DeepSeek Harness headless (single employee, isolated DSH_HOME)',
      provider: 'deepseek-account',
      model: 'deepseek-flash',
      permissionMode: 'workspace-write',
      approvalPolicy: 'never',
      reconnectEnabled: false,
    });
    await logLine(
      `controller starting for ${taskId}; one DSH headless employee; max ${limits.sessionSeconds}s; no automatic decisions`
    );
    await persist();

    if (!dependencyPresent()) {
      throw new Error(
        'missing mvp/node_modules dependency @modelcontextprotocol/server; run npm ci in mvp first'
      );
    }
    await fs.access(session.credentialsSource, fsConstants.R_OK);
    const credentialsStat = await fs.stat(session.credentialsSource);
    if (!credentialsStat.isFile() || credentialsStat.size === 0) {
      throw new Error('credentials source is not a non-empty file');
    }
    await fs.mkdir(privateDir, { recursive: true, mode: 0o700 });
    await fs.copyFile(session.credentialsSource, credentialsCopy);
    await fs.chmod(credentialsCopy, 0o600);
    await event('credentials_copy_made', {
      mode: '0600',
      privateDirMode: '0700',
      contentRecorded: false,
    });

    const overlayText = buildOverlay({
      credentialsCopy,
      board,
      proxyRuntimeDir,
      recipient,
      maxWaitMs: limits.receiveWaitSeconds * 1000,
      maxReceiveCalls: limits.maxReceiveCalls,
    });
    await writeAtomic(overlayPath, overlayText, 0o600);
    const prompt = initialPrompt({ recipient });
    await writeAtomic(promptPath, prompt, 0o600);
    state.initialPromptSha256 = sha256(prompt);
    await event('prompt_prepared', {
      promptSha256: state.initialPromptSha256,
      promptChars: prompt.length,
      meta: initialPromptMeta(),
    });

    const dshBin = path.join(dsh.installDir, 'lib', 'bin.js');
    const cleanEnv = {};
    for (const [key, value] of Object.entries(process.env)) {
      if (key.startsWith('DSH_')) continue;
      if (key === 'DEEPSEEK_API_KEY' || key === 'DEEPSEEK_BASE_URL') continue;
      cleanEnv[key] = value;
    }
    cleanEnv.ELECTRON_RUN_AS_NODE = '1';
    cleanEnv.DSH_HOME = path.join(live, 'dsh-home');
    child = spawn(
      dsh.executable,
      [
        dshBin,
        '--profile',
        'headless',
        '--patch',
        overlayPath,
        '--json',
        '--permission-mode',
        'workspace-write',
        '--approval-policy',
        'never',
        '-',
      ],
      { cwd: board, env: cleanEnv, stdio: ['pipe', 'pipe', 'pipe'] }
    );
    childExit = { code: undefined, signal: undefined, atEpoch: null, error: null };
    // Attach first: spawn errors are emitted asynchronously and must never be
    // lost while the controller writes its launch records.
    child.once('error', (error) => {
      childExit = {
        ...childExit,
        error: String(error?.message ?? error).slice(0, 300),
      };
      if (!childExit.atEpoch || childExit.code === undefined) {
        childExit.atEpoch = Date.now();
      }
      exitInfo = childExit;
      event('dsh_spawn_error', { message: childExit.error });
      setEndRequest('failed', 'dsh_spawn_error');
      exitResolve?.(childExit);
      exitResolve = null;
    });
    child.once('close', (code, signal) => {
      childExit = {
        ...childExit,
        code,
        signal,
        atEpoch: Date.now(),
      };
      exitInfo = childExit;
      state.dshExit = { ...childExit };
      event('dsh_closed', { code, signal });
      exitResolve?.(childExit);
      exitResolve = null;
    });
    if (child.stdout) {
      stderrStream = createWriteStream(stderrPath, { flags: 'a', mode: 0o600 });
      child.stderr?.on('data', (chunk) => stderrStream.write(chunk));
      nonJsonStream = createWriteStream(nonJsonPath, { flags: 'a', mode: 0o600 });
      observedStream = createWriteStream(observedPath, { flags: 'a', mode: 0o600 });
    }
    if (child.pid) {
      state.phase = 'running';
      state.dshPid = child.pid;
      state.dshSpawnedAtEpoch = Date.now();
      await event('dsh_spawned', {
        childPid: child.pid,
        initialPromptCount: 0,
        permissionMode: 'workspace-write',
        approvalPolicy: 'never',
      });
      await logLine(
        `single DSH spawned pid=${child.pid}; initial prompt is protocol-only; no task content sent`
      );
      await persist();
    } else {
      await logLine('DSH spawn did not return a pid; awaiting the spawn error');
    }
    if (child.stdout) {
      stdoutRl = readline.createInterface({ input: child.stdout, crlfDelay: Infinity });
      stdoutRl.on('line', (line) => {
      if (!line.trim()) return;
      let parsed;
      try {
        parsed = JSON.parse(line);
      } catch {
        nonJsonStream.write(`${line}\n`);
        return;
      }
      const observedAtEpoch = Date.now();
      const observed = {
        observedAt: iso(observedAtEpoch),
        observedAtEpoch,
        type: parsed?.type ?? 'unknown',
      };
      if (parsed?.type === 'session' && parsed.sessionId) {
        const ref = `session-sha256:${sha256(String(parsed.sessionId)).slice(0, 16)}`;
        sessionRefs.add(ref);
        state.observedSessionRefs = [...sessionRefs].sort();
        state.observedSessionEventCount += 1;
        observed.sessionRef = ref;
        event('driver_session_seen', {
          sessionRef: ref,
          distinctSessions: sessionRefs.size,
        });
        persist();
      } else if (parsed?.type === 'status') {
        observed.phase = parsed.phase;
        if (Number.isInteger(parsed.turn)) observed.turn = parsed.turn;
        if (Number.isInteger(parsed.step)) observed.step = parsed.step;
      } else if (parsed?.type === 'tool_call') {
        const tool = typeof parsed.tool === 'string' ? parsed.tool : 'unknown';
        const isReceive = receiveToolName.test(tool);
        observed.tool = tool;
        observed.callId = parsed.callId ?? null;
        observed.receive = isReceive;
        state.toolCallCount += 1;
        if (isReceive) state.receiveCallCount += 1;
        if (state.toolCallCount > limits.maxToolCalls && !state.toolCallLimitHit) {
          state.toolCallLimitHit = true;
          requestEnd('tool_call_limit', {
            toolCallCount: state.toolCallCount,
            maxToolCalls: limits.maxToolCalls,
          });
        }
        if (
          state.receiveCallCount > limits.maxReceiveCalls &&
          !state.receiveCallLimitHit
        ) {
          state.receiveCallLimitHit = true;
          requestEnd('receive_call_limit', {
            receiveCallCount: state.receiveCallCount,
            maxReceiveCalls: limits.maxReceiveCalls,
          });
        }
        persist();
      } else if (parsed?.type === 'tool_result') {
        observed.callId = parsed.callId ?? null;
        observed.status = parsed.status ?? null;
      } else if (parsed?.type === 'final') {
        observed.reasonKind = parsed.reason?.kind ?? null;
      } else {
        // Never copy model text, tool inputs, tool outputs or unknown payloads.
      }
        observedStream.write(`${JSON.stringify(observed)}\n`);
      });
    }
    if (!exitInfo) {
      await logLine('sending exactly one initial protocol prompt and closing stdin');
      state.initialPromptCount = 1;
      await event('initial_prompt_sent', {
        promptCount: 1,
        promptSha256: state.initialPromptSha256,
        protocolOnly: true,
      });
      await persist();
      child.stdin?.end(prompt);
      child.stdin?.on('error', () => {});
    }

    while (!exitInfo) {
      if (endRequest) {
        if (terminationStartedAt === null) terminationStartedAt = Date.now();
        if (endRequest.reason === 'session_time_limit' && !timerFired) {
          timerFired = true;
          state.sessionTimeLimitHit = true;
        }
        killChild('SIGTERM');
        await Promise.race([exitPromise, sleep(250)]);
        if (!exitInfo && Date.now() - terminationStartedAt > 3000) {
          killChild('SIGKILL');
        }
        continue;
      }
      if (Date.now() >= state.deadlineEpoch) {
        state.sessionTimeLimitHit = true;
        timerFired = true;
        setEndRequest('ended', 'session_time_limit', {
          elapsedMs: Date.now() - state.startedAtEpoch,
        });
        await logLine('session time limit reached; stopping the one owned employee (not an acceptance)');
        continue;
      }
      await observeProxyPid(false);
      if (!stopSeen) {
        try {
          const stop = JSON.parse(
            await fs.readFile(path.join(controlDir, 'stop.json'), 'utf8')
          );
          stopSeen = true;
          const records = await readDecisionRecords(session);
          const matching = records.find(
            (record) =>
              record.action === 'hold' &&
              record.signalId === stop.signalId &&
              record.taskId === taskId
          );
          if (matching) {
            await event('hold_request_verified', {
              signalId: stop.signalId,
              decider: matching.decider?.label ?? null,
            });
            setEndRequest('held', 'hold_requested', {
              signalId: stop.signalId,
            });
            await logLine(
              `hold ${stop.signalId} verified in the decision ledger; stopping this one employee`
            );
          } else if (!stopRejectedLogged) {
            stopRejectedLogged = true;
            await event('stop_request_unverified', {
              signalId: stop.signalId ?? null,
            });
            await logLine('stop file has no matching explicit hold record; not stopping');
          }
        } catch (error) {
          if (error?.code !== 'ENOENT') {
            if (!stopRejectedLogged) {
              stopRejectedLogged = true;
              await event('stop_request_unreadable', {
                message: String(error?.message ?? error).slice(0, 200),
              });
            }
          }
        }
      }
      await Promise.race([exitPromise, sleep(250)]);
    }

    if (stdoutRl) {
      await Promise.race([once(stdoutRl, 'close'), sleep(500)]).catch(() => {});
    }
    if (!endRequest) {
      setEndRequest('ended', 'dsh_exited');
    }
    if (endRequest.phase !== 'held') {
      state.phase = endRequest.phase;
    } else {
      state.phase = 'held';
    }
    state.endReason = endRequest.reason;
    await logLine(
      `employee exited code=${childExit?.code ?? 'null'} signal=${childExit?.signal ?? 'null'}; endReason=${endRequest.reason}; no acceptance inferred`
    );
  } catch (error) {
    failure = error;
    state.phase = 'failed';
    state.endReason = endRequest?.reason ?? 'controller_error';
    state.error = String(error?.message ?? error).slice(0, 500);
    await event('controller_error', {
      message: state.error,
      name: error?.name ?? 'Error',
    }).catch(() => {});
    await logLine(`controller error: ${state.error}`).catch(() => {});
  } finally {
    process.removeListener('SIGINT', onSignal);
    process.removeListener('SIGTERM', onSignal);
    if (child && child.exitCode === null && child.signalCode === null) {
      try {
        child.kill('SIGTERM');
      } catch {
        // Ignore; the ownership check below records what remains.
      }
      await Promise.race([
        new Promise((resolve) => {
          child.once('close', resolve);
        }),
        sleep(3000),
      ]);
      if (child.exitCode === null && child.signalCode === null) {
        try {
          child.kill('SIGKILL');
        } catch {
          // Ignore.
        }
        await Promise.race([
          new Promise((resolve) => {
            child.once('close', resolve);
          }),
          sleep(1500),
        ]);
      }
    }
    if (stdoutRl) stdoutRl.close();
    for (const stream of [stderrStream, nonJsonStream, observedStream]) {
      if (stream) await new Promise((resolve) => stream.end(resolve));
    }

    // The Proxy is the child of the DSH session. Only clean up the one PID
    // actually observed writing this session's proxy-waiting record, and only
    // when its command line still identifies the Relay Proxy script.
    await observeProxyPid(true);
    if (state.proxyPid && processAlive(state.proxyPid)) {
      const proxyCommand = readCommand(state.proxyPid);
      const proxyPath = path.resolve(here, '..', 'rl003', 'proxy.mjs');
      if (proxyCommand?.includes(proxyPath)) {
        try {
          process.kill(state.proxyPid, 'SIGTERM');
        } catch {
          // It may have exited between checks.
        }
        for (let i = 0; i < 12 && processAlive(state.proxyPid); i += 1) {
          await sleep(250);
        }
        state.proxyCleanup = {
          pid: state.proxyPid,
          stopped: !processAlive(state.proxyPid),
          verifiedCommand: true,
        };
      } else {
        state.proxyCleanup = {
          pid: state.proxyPid,
          stopped: false,
          verifiedCommand: false,
          note: 'PID was reused or command no longer identifies the Relay Proxy; not signalled',
        };
      }
    } else if (state.proxyPid) {
      state.proxyCleanup = {
        pid: state.proxyPid,
        stopped: true,
        verifiedCommand: null,
        note: 'already exited',
      };
    }

    try {
      await fs.rm(privateDir, { recursive: true, force: true });
    } catch (error) {
      await logLine(`credential copy removal failed: ${error.message}`).catch(() => {});
    }
    try {
      await fs.access(credentialsCopy);
      state.credentialsCopyPresent = true;
      state.credentialsRemovalError = 'credential copy still present';
    } catch {
      state.credentialsCopyPresent = false;
      state.credentialsRemovedAtEpoch = Date.now();
    }

    if (state.phase === 'starting' || state.phase === 'running') {
      state.phase = endRequest?.phase === 'held' ? 'held' : 'ended';
      state.endReason = endRequest?.reason ?? 'controller_stopped';
    }
    if (failure) {
      state.phase = 'failed';
      state.endReason = endRequest?.reason ?? 'controller_error';
    }
    state.endedAtEpoch = state.endedAtEpoch ?? Date.now();
    state.closedAtEpoch = Date.now();
    state.dshExit = childExit ? { ...childExit } : null;
    state.controllerPidFinal = process.pid;
    state.controllerPid = null;
    state.controllerExitedAtEpoch = Date.now();
    state.credentialsSource = undefined;
    await event('credentials_copy_removed', {
      present: state.credentialsCopyPresent,
    });
    await event('controller_finished', {
      phase: state.phase,
      endReason: state.endReason,
      toolCallCount: state.toolCallCount,
      receiveCallCount: state.receiveCallCount,
      observedSessionRefs: state.observedSessionRefs,
      credentialsCopyPresent: state.credentialsCopyPresent,
    });
    await persist();
    await eventQueue;
    await logQueue;
    try {
      await fs.rm(lockPath, { force: true });
      lockReleased = true;
    } catch {
      // The cleanup command can remove a stale lock.
    }
    await logLine(
      `controller finished phase=${state.phase} endReason=${state.endReason} credentialsCopyPresent=${state.credentialsCopyPresent} lockReleased=${lockReleased}`
    ).catch(() => {});
    finishEventWritten = true;
  }
  if (failure) throw failure;
  return state;
}

async function main() {
  const args = process.argv.slice(2);
  const index = args.indexOf('--live');
  if (index < 0 || !args[index + 1]) {
    console.error('usage: session-controller.mjs --live <LIVE_DIR>');
    process.exit(2);
  }
  try {
    await runController(args[index + 1], {
      logToConsole: false,
      mode: 'detached',
    });
  } catch (error) {
    console.error(String(error?.message ?? error));
    process.exitCode = 1;
  }
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  main();
}

export { buildOverlay, dependencyPresent, commandContains, readCommand };
