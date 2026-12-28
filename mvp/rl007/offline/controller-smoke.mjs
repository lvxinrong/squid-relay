#!/usr/bin/env node
// RL-007 controller smoke test — fake DSH only, no real DSH, no model, no real
// credentials. The executable and install package are offline fixtures with
// version 0.0.0-offline-fake-not-deepseek-harness. The real study.mjs CLI and
// real session-controller.mjs are exercised with that fake executable.
//
// It verifies: real init-session path, explicit detached start, isolated
// DSH_HOME/environment, one protocol prompt, Proxy receive waiting, DSH JSON
// event observation, total-time safety stop, credential copy removal, and
// cleanup --stop-owned. No decisions are written (so no simulated superior can
// masquerade as 老墨).

import { closeSync, existsSync, mkdirSync, openSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { promises as fs } from 'node:fs';
import { spawn, spawnSync, execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const here = path.dirname(fileURLToPath(import.meta.url));
const mvpRoot = path.resolve(here, '..', '..');
const repoRoot = path.resolve(mvpRoot, '..');
const studyPath = path.resolve(here, '..', 'study.mjs');
const fakeDsh = path.join(here, 'fake-dsh.mjs');
const fakeInstall = path.join(here, 'fake-dsh-install');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const sha256 = (value) => createHash('sha256').update(value).digest('hex');
const rootIndex = process.argv.indexOf('--root');
if (rootIndex < 0 || !process.argv[rootIndex + 1]) {
  console.error('usage: node rl007/offline/controller-smoke.mjs --root <NEW_OFFLINE_DIR>');
  process.exit(2);
}
const root = path.resolve(process.argv[rootIndex + 1]);
if (existsSync(root) && readdirSync(root).length > 0) {
  console.error(`root is not empty: ${root}`);
  process.exit(2);
}
await fs.mkdir(root, { recursive: true });

const childEnv = {};
for (const [key, value] of Object.entries(process.env)) {
  if (key.startsWith('DSH_')) continue;
  if (key === 'DEEPSEEK_API_KEY' || key === 'DEEPSEEK_BASE_URL') continue;
  childEnv[key] = value;
}
const checks = [];
const commands = [];
function check(name, condition, detail = null) {
  const ok = Boolean(condition);
  checks.push({ name, ok, detail });
  if (!ok) throw new Error(`check failed: ${name}${detail ? ` :: ${detail}` : ''}`);
  process.stdout.write(`  ok  ${name}\n`);
}
function readJson(file) {
  return JSON.parse(readFileSync(file, 'utf8'));
}
function readJsonLines(file) {
  if (!existsSync(file)) return [];
  return readFileSync(file, 'utf8')
    .split('\n')
    .filter((line) => line.trim())
    .map((line) => {
      try {
        return JSON.parse(line);
      } catch {
        return { unparsed: true };
      }
    });
}
function alive(pid) {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error?.code === 'EPERM';
  }
}
function proxyPidsObserved(live) {
  const pids = new Set();
  try {
    const waiting = readJson(path.join(live, 'proxy-runtime', 'proxy-waiting.json'));
    if (Number.isInteger(waiting.pid)) pids.add(waiting.pid);
  } catch {
    // The waiting file is optional after a kill.
  }
  for (const entry of readJsonLines(path.join(live, 'proxy-runtime', 'proxy-events.jsonl'))) {
    if (Number.isInteger(entry.pid)) pids.add(entry.pid);
  }
  return [...pids];
}
async function waitFor(read, predicate, timeoutMs, label) {
  const until = Date.now() + timeoutMs;
  let last = null;
  while (Date.now() < until) {
    last = await read();
    if (predicate(last)) return last;
    await sleep(100);
  }
  throw new Error(`timeout waiting for ${label}; last=${JSON.stringify(last)?.slice(0, 400)}`);
}
function runStudy(args, timeoutMs = 30000) {
  const result = spawnSync(process.execPath, [studyPath, ...args], {
    cwd: mvpRoot,
    env: childEnv,
    encoding: 'utf8',
    timeout: timeoutMs,
  });
  let json = null;
  try {
    json = JSON.parse(result.stdout);
  } catch {
    json = null;
  }
  commands.push({
    at: new Date().toISOString(),
    argv: ['node', studyPath, ...args],
    exitCode: result.status,
    signal: result.signal,
    stdout: result.stdout,
    stderr: result.stderr,
    timedOut: result.error?.code === 'ETIMEDOUT',
  });
  if (result.error) throw new Error(`study command failed to run: ${result.error.message}`);
  return { code: result.status, json, stdout: result.stdout, stderr: result.stderr };
}
function runStudyAsync(args, timeoutMs = 30000) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [studyPath, ...args], {
      cwd: mvpRoot,
      env: childEnv,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    let settled = false;
    child.stdout.on('data', (chunk) => {
      stdout += chunk;
    });
    child.stderr.on('data', (chunk) => {
      stderr += chunk;
    });
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      child.kill('SIGKILL');
      reject(new Error(`async study command timed out: ${args.join(' ')}`));
    }, timeoutMs);
    child.once('error', (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(error);
    });
    child.once('close', (code, signal) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      let json = null;
      try {
        json = JSON.parse(stdout);
      } catch {
        json = null;
      }
      commands.push({
        at: new Date().toISOString(),
        argv: ['node', studyPath, ...args],
        exitCode: code,
        signal,
        stdout,
        stderr,
        async: true,
      });
      resolve({ code, json, stdout, stderr });
    });
  });
}
function makeBoard(base) {
  const board = path.join(base, 'board');
  for (const rel of ['materials', 'reports', 'reviews', 'evidence', 'inbox', 'outbox']) {
    mkdirSync(path.join(board, rel), { recursive: true });
  }
  writeFileSync(
    path.join(board, 'OFFLINE-FAKE-DSH.md'),
    '# OFFLINE FAKE-DSH CONTROLLER SMOKE\n\n' +
      '本目录只用于离线测试控制器生命周期。这里没有真实 DSH、没有模型、没有任务、没有真实凭据，也没有老墨决定。\n',
    'utf8'
  );
  return board;
}
function initiate({ name, sessionSeconds }) {
  const base = path.join(root, name);
  const board = makeBoard(base);
  const live = path.join(base, 'live');
  const dummyCredentials = path.join(base, 'dummy-credentials.txt');
  writeFileSync(
    dummyCredentials,
    'OFFLINE-ONLY-DUMMY-CREDENTIAL-MARKER; this is not a real credential.\n',
    { mode: 0o600 }
  );
  const init = runStudy(
    [
      'init-session',
      '--board',
      board,
      '--live',
      live,
      '--task-id',
      `RL-007-OFFLINE-${name}`,
      '--credentials-source',
      dummyCredentials,
      '--dsh-executable',
      fakeDsh,
      '--dsh-install-dir',
      fakeInstall,
      '--session-seconds',
      String(sessionSeconds),
      '--receive-wait-seconds',
      '600',
      '--max-tool-calls',
      '20',
      '--max-receive-calls',
      '5',
      '--wait-receipt-seconds',
      '2',
    ]
  );
  return { base, board, live, dummyCredentials, init };
}

async function cleanupIfActive(live) {
  if (!existsSync(path.join(live, 'session-state.json'))) return null;
  const state = readJson(path.join(live, 'session-state.json'));
  const orphanProxy = proxyPidsObserved(live).some((pid) => alive(pid));
  const orphanProcess =
    orphanProxy ||
    alive(state.controllerPid) ||
    alive(state.dshPid) ||
    alive(state.proxyPid);
  if (['starting', 'running', 'ready'].includes(state.phase) || orphanProcess) {
    return runStudy(['cleanup', '--live', live, '--stop-owned'], 25000);
  }
  return null;
}

const scenarioResults = [];

async function scenarioTimeout() {
  const name = 'a-timeout-and-credential-cleanup';
  const base = path.join(root, name);
  const checkStart = checks.length;
  let ctx = null;
  try {
    ctx = initiate({ name, sessionSeconds: 8 });
    const { board, live, dummyCredentials, init } = ctx;
    check('真实 init-session 路径接受 fake DSH 安装并返回', init.code === 0 && init.json?.ok === true);
    check('init 返回未启动、未复制凭据、未计时', init.json?.dshStarted === false && init.json?.credentialsCopied === false && init.json?.countdownStarted === false && init.json?.phase === 'prepared');
    const config = readJson(path.join(live, 'session-config.json'));
    const prepared = readJson(path.join(live, 'session-state.json'));
    check('会话配置指向 fake DSH 安装而不是真实 DSH', config.dsh.executable === fakeDsh && config.dsh.installDir === fakeInstall && config.dsh.version === '0.0.0-offline-fake-not-deepseek-harness');
    check('真实入口初始化后尚未开始', prepared.phase === 'prepared' && prepared.startedAtEpoch === null && prepared.initialPromptCount === 0);
    check('初始化阶段没有凭据副本', !existsSync(path.join(live, 'private', '.credentials.yaml')));

    const start = runStudy(['start', '--live', live, '--ready-timeout-seconds', '30'], 40000);
    check('显式 start 在 fake DSH 就绪后成功返回', start.code === 0 && start.json?.ready === true && start.json?.controllerDetached === true, `code=${start.code}`);
    const state = readJson(path.join(live, 'session-state.json'));
    check('start 后进入 running 且只发一次协议提示', state.phase === 'running' && state.initialPromptCount === 1 && state.controllerMode === 'detached' && state.simulation === false);
    const credentialCopy = path.join(live, 'private', '.credentials.yaml');
    const copyStat = await fs.stat(credentialCopy);
    const dummySha = sha256(readFileSync(dummyCredentials));
    check('start 才复制凭据占位文件，权限 0600、内容相同', (copyStat.mode & 0o777) === 0o600 && sha256(readFileSync(credentialCopy)) === dummySha && config.credentialsSource === dummyCredentials);

    const fakeLog = await waitFor(
      async () => readJsonLines(path.join(live, 'observed', 'fake-dsh.jsonl')),
      (events) => events.some((event) => event.event === 'started') && events.some((event) => event.event === 'prompt_received') && events.some((event) => event.event === 'relay_connected'),
      8000,
      'fake DSH event log'
    );
    const started = fakeLog.find((event) => event.event === 'started');
    const promptEvent = fakeLog.find((event) => event.event === 'prompt_received');
    check('控制器启动一个 fake DSH，形状参数正确', started.argv.includes('--profile') && started.argv.includes('headless') && started.argv.includes('--patch') && started.argv.includes('--json') && started.argv.includes('--permission-mode') && started.argv.includes('workspace-write') && started.argv.includes('--approval-policy') && started.argv.includes('never') && started.argv.includes('-'));
    check('隔离 DSH_HOME；DSH_/API 环境已剥离', started.env.dshEnvKeys.length === 1 && started.env.dshEnvKeys[0] === 'DSH_HOME' && started.env.DSH_HOME === path.join(live, 'dsh-home') && started.env.hasDeepseekApiKey === false && started.env.hasDeepseekBaseUrl === false);
    check('fake DSH 只收到一次初始提示且哈希与状态一致', promptEvent.count === 1 && promptEvent.sha256 === state.initialPromptSha256 && fakeLog.filter((event) => event.event === 'prompt_received').length === 1);
    const overlay = readFileSync(path.join(live, 'dsh-mcp-overlay.yml'), 'utf8');
    check('overlay 使用 Relay Proxy、禁用重连/审批', overlay.includes("name: '@deepseek-ai/dsh-mcp-client'") && overlay.includes('serverName: relay') && overlay.includes('reconnect:') && overlay.includes('enabled: false') && overlay.includes('toolCallTimeoutMs: 660000') && overlay.includes(path.join(live, 'private', '.credentials.yaml')));
    const proxied = await waitFor(
      async () => readJson(path.join(live, 'session-state.json')),
      (current) => current.toolCallCount >= 1 && current.receiveCallCount >= 1,
      5000,
      'controller observing fake DSH tool_call'
    );
    check('控制器观察到一次 receive tool_call（实际 Proxy）', proxied.toolCallCount === 1 && proxied.receiveCallCount === 1);
    const observed = readJsonLines(path.join(live, 'observed', 'dsh-events-observed.jsonl'));
    check('观察事件含脱敏 session ref 与 receive 调用', observed.some((event) => event.type === 'session' && event.sessionRef === 'session-sha256:' + sha256('offline-fake-dsh-session-001').slice(0, 16)) && observed.some((event) => event.type === 'tool_call' && event.tool === 'mcp__relay__receive' && event.receive === true));
    const waiting = await waitFor(
      async () => {
        try {
          return readJson(path.join(live, 'proxy-runtime', 'proxy-waiting.json'));
        } catch {
          return null;
        }
      },
      (value) => value?.state === 'waiting' && value?.receiveIndex >= 1 && alive(value?.pid),
      5000,
      'actual Proxy waiting with fake DSH'
    );
    check('实际 Proxy 正在 receive 等待', waiting.receiveIndex === 1);
    const status = runStudy(['status', '--live', live, '--json']);
    check('运行中 status 只读、可看就绪与剩余时间', status.code === 0 && status.json?.readOnly === true && status.json?.ready?.controllerAlive === true && status.json?.ready?.employeeWaitingNow === true && status.json?.remainingSeconds > 0 && status.json?.credentialsCopyPresent === true);

    const ended = await waitFor(
      async () => readJson(path.join(live, 'session-state.json')),
      (current) => ['ended', 'held', 'failed'].includes(current.phase),
      25000,
      'session time limit'
    );
    check('总时限到点停止本次 fake DSH（不是验收）', ended.endReason === 'session_time_limit' && ended.sessionTimeLimitHit === true && ended.phase === 'ended');
    await waitFor(
      async () => {
        const current = readJson(path.join(live, 'session-state.json'));
        return current.controllerPidFinal && !alive(current.controllerPidFinal) ? current : null;
      },
      Boolean,
      10000,
      'controller process exit'
    );
    const finalState = readJson(path.join(live, 'session-state.json'));
    check('控制器退出后记录 DSH 退出与 Proxy 清理', finalState.dshExit !== null && finalState.controllerPidFinal !== null && finalState.proxyCleanup?.stopped === true);
    check('本次会话记录到的 Proxy PID 全部退出', finalState.proxyPid !== null && proxyPidsObserved(live).every((pid) => !alive(pid)));
    check('凭据副本在控制器收尾时删除', !existsSync(credentialCopy) && finalState.credentialsCopyPresent === false && finalState.controllerPid === null);
    check('没有真实凭据残留（只接触过占位文件）', readFileSync(dummyCredentials, 'utf8').startsWith('OFFLINE-ONLY-DUMMY-CREDENTIAL-MARKER') && sha256(readFileSync(dummyCredentials)) === dummySha);
    check('没有产生决定、投信、报告或验收', readdirSync(path.join(base, 'decisions')).filter((name) => name.startsWith('decision-')).length === 0 && readdirSync(path.join(live, 'proxy-runtime')).length > 0 && existsSync(path.join(live, 'proxy-runtime', 'proxy-state.json')) && JSON.parse(readFileSync(path.join(live, 'proxy-runtime', 'proxy-state.json'), 'utf8')).consumedLetterIds.length === 0 && readdirSync(path.join(board, 'reports')).length === 0 && readdirSync(path.join(board, 'inbox')).length === 0 && readdirSync(path.join(board, 'outbox')).length === 0);
    check('进程退出已核对', !alive(finalState.dshPid) && !alive(finalState.proxyPid) && finalState.controllerPidFinal !== null && !alive(finalState.controllerPidFinal));
    const statusEnded = runStudy(['status', '--live', live, '--json']);
    check('结束后 status 显示终局但没有验收决定', statusEnded.code === 0 && statusEnded.json?.ledger?.accept === false && statusEnded.json?.ledger?.held === false && statusEnded.json?.decisions?.length === 0);

    const cleanup = runStudy(['cleanup', '--live', live]);
    check('普通 cleanup 成功并保留 live 证据', cleanup.code === 0 && cleanup.json?.credentialsRemoved === true && cleanup.json?.liveKept === true && existsSync(live));
    const purgeWithoutCollect = runStudy(['cleanup', '--live', live, '--purge-live']);
    check('未 collect 时 --purge-live 被拒绝且不删 live', purgeWithoutCollect.code === 1 && purgeWithoutCollect.json?.error?.code === 'collect_first' && existsSync(live));

    scenarioResults.push({
      name,
      passed: true,
      directory: base,
      checks: checks.slice(checkStart),
    });
  } catch (error) {
    try {
      await cleanupIfActive(ctx?.live);
    } catch (cleanupError) {
      checks.push({ name: 'failure-cleanup', ok: false, detail: String(cleanupError?.message ?? cleanupError) });
    }
    checks.push({ name: 'scenario a completed', ok: false, detail: String(error?.message ?? error) });
  } finally {
    const statePath = ctx ? path.join(ctx.live, 'session-state.json') : null;
    const state = statePath && existsSync(statePath) ? readJson(statePath) : null;
    writeFileSync(
      path.join(root, `${name}.json`),
      `${JSON.stringify({ name, state, checks: checks.slice(checkStart) }, null, 2)}\n`,
      'utf8'
    );
  }
}

async function scenarioCleanupStop() {
  const name = 'b-cleanup-stop-owned';
  const base = path.join(root, name);
  const checkStart = checks.length;
  let ctx = null;
  try {
    ctx = initiate({ name, sessionSeconds: 60 });
    const { live } = ctx;
    check('stop 场景初始化成功', ctx.init.code === 0);
    const start = runStudy(['start', '--live', live, '--ready-timeout-seconds', '30'], 40000);
    check('stop 场景显式启动成功', start.code === 0 && start.json?.ready === true);
    const during = readJson(path.join(live, 'session-state.json'));
    check('stop 场景开始时 controller/DSH/凭据副本存在', alive(during.controllerPid) && alive(during.dshPid) && existsSync(path.join(live, 'private', '.credentials.yaml')));
    const stop = runStudy(['cleanup', '--live', live, '--stop-owned'], 30000);
    check('cleanup --stop-owned 成功', stop.code === 0 && stop.json?.ok === true && stop.json?.stoppedProcesses === true, `code=${stop.code}`);
    check('cleanup 只对归属可确认的 controller 发信号', stop.json?.actions?.some((line) => String(line).includes('controller') && String(line).includes('SIGTERM')));
    const state = readJson(path.join(live, 'session-state.json'));
    check('显式 stop 记录为安全结束而非验收', state.phase === 'ended' && ['controller_signal', 'cleanup_stop_owned'].includes(state.endReason) && state.credentialsCopyPresent === false);
    check('stop 后无本轮进程存活', !alive(state.controllerPid) && !alive(state.dshPid) && !alive(state.proxyPid) && !alive(state.controllerPidFinal));
    check('stop 前尚未及时轮询到的 Proxy PID 也被记录并清理', state.proxyPid !== null && proxyPidsObserved(live).every((pid) => !alive(pid)) && state.proxyCleanup?.stopped === true);
    check('stop 后没有决定、信件或验收', readdirSync(path.join(base, 'decisions')).filter((item) => item.startsWith('decision-')).length === 0);
    check('stop 后凭据副本已删除', !existsSync(path.join(live, 'private', '.credentials.yaml')));
    scenarioResults.push({ name, passed: true, directory: base, checks: checks.slice(checkStart) });
  } catch (error) {
    try {
      await cleanupIfActive(ctx?.live);
    } catch {
      // The failure and its cleanup error are recorded in commands/logs.
    }
    checks.push({ name: 'scenario b completed', ok: false, detail: String(error?.message ?? error) });
  } finally {
    const statePath = ctx ? path.join(ctx.live, 'session-state.json') : null;
    const state = statePath && existsSync(statePath) ? readJson(statePath) : null;
    writeFileSync(
      path.join(root, `${name}.json`),
      `${JSON.stringify({ name, state, checks: checks.slice(checkStart) }, null, 2)}\n`,
      'utf8'
    );
  }
}

async function scenarioForeground() {
  const name = 'c-foreground-controller';
  const base = path.join(root, name);
  const checkStart = checks.length;
  let ctx = null;
  let child = null;
  let exitPromise = null;
  try {
    ctx = initiate({ name, sessionSeconds: 7 });
    const { live } = ctx;
    check('foreground 场景初始化成功', ctx.init.code === 0);
    const stdoutFd = openSync(path.join(base, 'foreground.stdout.log'), 'w');
    const stderrFd = openSync(path.join(base, 'foreground.stderr.log'), 'w');
    child = spawn(
      process.execPath,
      [studyPath, 'start', '--live', live, '--foreground'],
      {
        cwd: mvpRoot,
        env: childEnv,
        stdio: ['ignore', stdoutFd, stderrFd],
      }
    );
    closeSync(stdoutFd);
    closeSync(stderrFd);
    exitPromise = new Promise((resolve) => {
      child.once('exit', (code, signal) => resolve({ code, signal, atEpoch: Date.now() }));
    });
    const foregroundRecord = {
      at: new Date().toISOString(),
      argv: ['node', studyPath, 'start', '--live', live, '--foreground'],
      pid: child.pid,
      exitCode: null,
      signal: null,
      stdoutLog: path.join(base, 'foreground.stdout.log'),
      stderrLog: path.join(base, 'foreground.stderr.log'),
    };
    commands.push(foregroundRecord);
    exitPromise.then((exit) => {
      foregroundRecord.exitCode = exit.code;
      foregroundRecord.signal = exit.signal;
      foregroundRecord.endedAtEpoch = exit.atEpoch;
    });
    const running = await waitFor(
      async () => {
        try {
          const state = readJson(path.join(live, 'session-state.json'));
          const waiting = readJson(path.join(live, 'proxy-runtime', 'proxy-waiting.json'));
          return { state, waiting, childCode: child.exitCode };
        } catch {
          return { state: null, waiting: null, childCode: child.exitCode };
        }
      },
      (value) =>
        value.state?.phase === 'running' &&
        value.state?.controllerMode === 'foreground' &&
        value.state?.initialPromptCount === 1 &&
        value.waiting?.state === 'waiting' &&
        alive(value.waiting?.pid),
      15000,
      'foreground controller running and Proxy waiting'
    );
    check('前台命令自身持有 controller，Proxy 进入等待', running.state.controllerPid === child.pid && running.state.controllerMode === 'foreground');
    check('前台运行时有凭据副本', existsSync(path.join(live, 'private', '.credentials.yaml')));
    const ended = await waitFor(
      async () => {
        try {
          return readJson(path.join(live, 'session-state.json'));
        } catch {
          return null;
        }
      },
      (state) => ['ended', 'held', 'failed'].includes(state?.phase),
      25000,
      'foreground session end'
    );
    const exited = await Promise.race([
      exitPromise,
      sleep(10000).then(() => null),
    ]);
    check('前台命令在会话结束后返回 0', exited?.code === 0, `exit=${exited?.code ?? 'still-running'}`);
    check('前台控制器到时安全停止且不是验收', ended.endReason === 'session_time_limit' && ended.sessionTimeLimitHit === true && ended.controllerPidFinal === child.pid);
    check('前台退出后无本轮进程或凭据副本', !alive(ended.controllerPid) && !alive(ended.dshPid) && !alive(ended.proxyPid) && !alive(ended.controllerPidFinal) && proxyPidsObserved(live).every((pid) => !alive(pid)) && !existsSync(path.join(live, 'private', '.credentials.yaml')));
    check('前台场景也没有决定或通过', readdirSync(path.join(base, 'decisions')).filter((item) => item.startsWith('decision-')).length === 0 && !existsSync(path.join(ctx.board, 'inbox', 'letter-RL-007-L001.json')));
    scenarioResults.push({ name, passed: true, directory: base, checks: checks.slice(checkStart) });
  } catch (error) {
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM');
      await Promise.race([exitPromise, sleep(8000).then(() => null)]);
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    }
    try {
      await cleanupIfActive(ctx?.live);
    } catch {
      // The failure and its cleanup error are recorded in commands/logs.
    }
    checks.push({ name: 'scenario c completed', ok: false, detail: String(error?.message ?? error) });
  } finally {
    const statePath = ctx ? path.join(ctx.live, 'session-state.json') : null;
    const state = statePath && existsSync(statePath) ? readJson(statePath) : null;
    writeFileSync(
      path.join(root, `${name}.json`),
      `${JSON.stringify({ name, state, checks: checks.slice(checkStart) }, null, 2)}\n`,
      'utf8'
    );
  }
}

async function scenarioForegroundCleanupStop() {
  const name = 'd-foreground-cleanup-stop';
  const base = path.join(root, name);
  const checkStart = checks.length;
  let ctx = null;
  let child = null;
  let exitPromise = null;
  try {
    ctx = initiate({ name, sessionSeconds: 60 });
    const { live } = ctx;
    check('foreground stop 场景初始化成功', ctx.init.code === 0);
    const stdoutFd = openSync(path.join(base, 'foreground.stdout.log'), 'w');
    const stderrFd = openSync(path.join(base, 'foreground.stderr.log'), 'w');
    child = spawn(
      process.execPath,
      [studyPath, 'start', '--live', live, '--foreground'],
      {
        cwd: mvpRoot,
        env: childEnv,
        stdio: ['ignore', stdoutFd, stderrFd],
      }
    );
    closeSync(stdoutFd);
    closeSync(stderrFd);
    exitPromise = new Promise((resolve) => {
      child.once('exit', (code, signal) => resolve({ code, signal, atEpoch: Date.now() }));
    });
    const foregroundRecord = {
      at: new Date().toISOString(),
      argv: ['node', studyPath, 'start', '--live', live, '--foreground'],
      pid: child.pid,
      exitCode: null,
      signal: null,
      stdoutLog: path.join(base, 'foreground.stdout.log'),
      stderrLog: path.join(base, 'foreground.stderr.log'),
    };
    commands.push(foregroundRecord);
    exitPromise.then((exit) => {
      foregroundRecord.exitCode = exit.code;
      foregroundRecord.signal = exit.signal;
      foregroundRecord.endedAtEpoch = exit.atEpoch;
    });
    const running = await waitFor(
      async () => {
        try {
          return {
            state: readJson(path.join(live, 'session-state.json')),
            waiting: readJson(path.join(live, 'proxy-runtime', 'proxy-waiting.json')),
          };
        } catch {
          return { state: null, waiting: null };
        }
      },
      (value) =>
        value.state?.phase === 'running' &&
        value.state?.controllerMode === 'foreground' &&
        value.waiting?.state === 'waiting' &&
        alive(value.waiting?.pid),
      15000,
      'foreground controller ready for cleanup stop'
    );
    check('前台 cleanup 用例已就绪', running.state.controllerPid === child.pid);
    // Must be asynchronous: the foreground study process is our direct child,
    // and a synchronous spawn would block its SIGCHLD/reaping long enough for
    // cleanup to see a zombie and (correctly) refuse to signal it.
    const stop = await runStudyAsync(['cleanup', '--live', live, '--stop-owned'], 30000);
    check('cleanup --stop-owned 能识别并停止前台 controller', stop.code === 0 && stop.json?.ok === true && stop.json?.actions?.some((line) => String(line).includes('controller') && String(line).includes('SIGTERM')), `code=${stop.code}`);
    const exited = await Promise.race([
      exitPromise,
      sleep(12000).then(() => null),
    ]);
    check('被显式停止的前台 start 命令返回 0', exited?.code === 0, `exit=${exited?.code ?? 'still-running'}`);
    const state = readJson(path.join(live, 'session-state.json'));
    check('前台 cleanup stop 是安全结束且无验收', state.phase === 'ended' && ['controller_signal', 'cleanup_stop_owned'].includes(state.endReason) && state.credentialsCopyPresent === false && state.sessionTimeLimitHit === false);
    check('前台 cleanup stop 后无本轮进程或凭据副本', !alive(state.controllerPid) && !alive(state.dshPid) && !alive(state.proxyPid) && !alive(state.controllerPidFinal) && proxyPidsObserved(live).every((pid) => !alive(pid)) && !existsSync(path.join(live, 'private', '.credentials.yaml')));
    check('前台 cleanup stop 没有生成决定', readdirSync(path.join(base, 'decisions')).filter((item) => item.startsWith('decision-')).length === 0);
    scenarioResults.push({ name, passed: true, directory: base, checks: checks.slice(checkStart) });
  } catch (error) {
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM');
      await Promise.race([exitPromise, sleep(8000).then(() => null)]);
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    }
    try {
      await cleanupIfActive(ctx?.live);
    } catch {
      // Record the scenario failure below.
    }
    checks.push({ name: 'scenario d completed', ok: false, detail: String(error?.message ?? error) });
  } finally {
    const statePath = ctx ? path.join(ctx.live, 'session-state.json') : null;
    const state = statePath && existsSync(statePath) ? readJson(statePath) : null;
    writeFileSync(
      path.join(root, `${name}.json`),
      `${JSON.stringify({ name, state, checks: checks.slice(checkStart) }, null, 2)}\n`,
      'utf8'
    );
  }
}

process.stdout.write('\n=== fake DSH controller smoke: timeout path ===\n');
await scenarioTimeout();
process.stdout.write('\n=== fake DSH controller smoke: cleanup --stop-owned ===\n');
await scenarioCleanupStop();
process.stdout.write('\n=== fake DSH controller smoke: foreground controller ===\n');
await scenarioForeground();
process.stdout.write('\n=== fake DSH controller smoke: foreground cleanup stop ===\n');
await scenarioForegroundCleanupStop();

const failed = checks.filter((item) => !item.ok);
const summary = {
  schema: 'relay-rl007-controller-fake-dsh-smoke/v1',
  generatedAt: new Date().toISOString(),
  offlineOnly: true,
  realDshStarted: false,
  realModelStarted: false,
  realCredentialsRead: false,
  usedFakeCredentialPlaceholder: true,
  fakeDshVersion: '0.0.0-offline-fake-not-deepseek-harness',
  realStudyCliAndController: true,
  decisionsCreated: 0,
  note:
    'This smoke used the real study.mjs CLI and real session-controller.mjs with an offline fake DSH executable. It started no real DSH and no model, used only a dummy credentials placeholder, and wrote no decisions. ' +
    'It verifies the controller lifecycle and safety stops, not real DeepSeek Harness behavior.',
  checks,
  allChecksPassed: failed.length === 0,
  scenarios: scenarioResults,
  commands,
};
writeFileSync(path.join(root, 'controller-smoke.json'), `${JSON.stringify(summary, null, 2)}\n`, 'utf8');
process.stdout.write(
  `\nSUMMARY: ${summary.allChecksPassed ? 'ALL PASS' : 'FAIL'} (${checks.length} checks)\n`
);
process.exitCode = summary.allChecksPassed ? 0 : 1;
