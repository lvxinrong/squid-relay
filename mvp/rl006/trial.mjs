#!/usr/bin/env node
// RL-006 single-employee real DSH trial launcher. The pilot board lives in the
// blackboard evidence directory; credentials, DSH_HOME, overlay, prompt and
// runtime state live in a separate temporary run root. One initial prompt is
// sent; all later inputs are letters consumed by the real local Proxy.

import { createHash } from 'node:crypto';
import { execFileSync, spawn } from 'node:child_process';
import { appendFileSync, createWriteStream, promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';
import { PILOT_RECIPIENT, PILOT_TASK_ID } from './config.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const sha256 = (text) => createHash('sha256').update(text).digest('hex');
function parseArgs(argv) {
  const out = {};
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (!arg.startsWith('--')) continue;
    const key = arg.slice(2);
    const next = argv[index + 1];
    if (next === undefined || next.startsWith('--')) out[key] = 'true';
    else {
      out[key] = next;
      index += 1;
    }
  }
  return out;
}
async function pathExists(filePath) {
  try {
    await fs.access(filePath);
    return true;
  } catch {
    return false;
  }
}
const args = parseArgs(process.argv.slice(2));
if (!args.pilot || !args['run-dir']) {
  console.error('--pilot and --run-dir are required');
  process.exit(2);
}
const pilotDir = path.resolve(args.pilot);
const runDir = path.resolve(args['run-dir']);
const conditionTimeoutSeconds = Number(args['condition-timeout-seconds'] ?? 180);
const clientTimeoutSeconds = Number(args['client-timeout-seconds'] ?? 240);
const maxToolCalls = Number(args['max-tool-calls'] ?? 30);
const maxReceiveCalls = Number(args['max-receive-calls'] ?? 8);
const boardProbeSeconds = Number(args['board-probe-seconds'] ?? 5);
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const clientTimeoutMs = Math.round(clientTimeoutSeconds * 1000);
const maxWaitMs = 120_000;
const supervisorId = 'supervisor-rl006';
if (
  !Number.isFinite(conditionTimeoutSeconds) ||
  conditionTimeoutSeconds <= 0 ||
  !Number.isFinite(clientTimeoutSeconds) ||
  clientTimeoutSeconds <= 0 ||
  !Number.isInteger(maxToolCalls) ||
  maxToolCalls <= 0 ||
  !Number.isInteger(maxReceiveCalls) ||
  maxReceiveCalls <= 0
) {
  console.error('timeouts and call limits must be positive');
  process.exit(2);
}
if ((await pathExists(path.join(pilotDir, 'task.md'))) === false) {
  console.error('pilot is not prepared (task.md missing)');
  process.exit(2);
}
let runEntries = [];
try {
  runEntries = await fs.readdir(runDir);
} catch (error) {
  if (error?.code !== 'ENOENT') throw error;
}
if (runEntries.length > 0) {
  console.error(`run dir is not empty: ${runDir}`);
  process.exit(2);
}
const electronExecutable = process.env.DSH_NODE_EXECUTABLE;
const installDir = process.env.DSH_INSTALL_DIR;
if (!electronExecutable || !installDir) {
  console.error('DSH_NODE_EXECUTABLE and DSH_INSTALL_DIR are required');
  process.exit(2);
}
const dshBin = path.join(installDir, 'lib', 'bin.js');
let dshVersion;
try {
  const manifest = JSON.parse(
    await fs.readFile(path.join(installDir, 'package.json'), 'utf8')
  );
  dshVersion = manifest.version;
} catch (error) {
  if (error?.code !== 'ENOTDIR' && error?.code !== 'ENOENT') throw error;
  dshVersion = execFileSync(
    electronExecutable,
    [
      '-e',
      `const fs=require('fs');const p=${JSON.stringify(
        path.join(installDir, 'package.json')
      )};process.stdout.write(JSON.parse(fs.readFileSync(p,'utf8')).version);`,
    ],
    {
      env: { ...process.env, ELECTRON_RUN_AS_NODE: '1' },
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    }
  ).trim();
}
const credentialsSource =
  args['credentials-source'] ??
  process.env.DSH_CREDENTIALS_SOURCE ??
  path.join(os.homedir(), '.dsh', '.credentials.yaml');

const runtimeDir = path.join(runDir, 'runtime');
const proxyRuntimeDir = path.join(runDir, 'proxy-runtime');
const observedDir = path.join(runDir, 'observed');
const dshHome = path.join(runDir, 'dsh-home');
const privateDir = path.join(runDir, 'private');
const credentialsCopy = path.join(privateDir, '.credentials.yaml');
const overlayPath = path.join(runDir, 'dsh-mcp-overlay.yml');
const promptPath = path.join(runDir, 'prompt.txt');
const eventsObservedPath = path.join(observedDir, 'dsh-events-observed.jsonl');
const stderrPath = path.join(observedDir, 'dsh-stderr.log');
const nonJsonPath = path.join(observedDir, 'dsh-nonjson.log');
const launchLog = path.join(runtimeDir, 'launch-events.jsonl');
for (const dir of [
  runtimeDir,
  proxyRuntimeDir,
  observedDir,
  dshHome,
  privateDir,
]) {
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
}
await fs.chmod(privateDir, 0o700);

async function launchEvent(event) {
  await fs.appendFile(
    launchLog,
    `${JSON.stringify({
      ts: new Date().toISOString(),
      epochMs: Date.now(),
      pid: process.pid,
      ...event,
    })}\n`,
    'utf8'
  );
}

const prompt = [
  `你是 squid-relay RL-006 的试用员工（会话别名 ${PILOT_RECIPIENT}）。这是一块只含虚构演练内容的独立试用区，不是正式黑板。`,
  '',
  '工作规则：',
  '1. 立即调用工具 mcp__relay__receive，参数为 {}，等信。',
  '2. 如果收到 kind="work" 的工作信：按信中的 material 引用读取当前材料；严格按材料完成，写入材料指定的报告和 `outbox/` 里的回执；写完回执后不要结束，继续调用 mcp__relay__receive {} 等下一封。',
  '3. 如果收到 kind="finish" 的收工决定：先读取它引用的材料，核对任务号、轮次、信件编号、材料与决定都和信封一致；然后按材料要求写收工确认，简短回复“收到，收工”并结束。',
  '4. 只读取或修改材料要求你写的报告、回执与收工确认。不要修改 `task.md`、`review-v1.md`、`review.md`、`evidence/`、`inbox/`、`README.md` 或 `board-note.md`。不要调用 bash，不要创建目录，不要重复处理旧信，不要编造数据、证据路径或决定。',
  '5. 如果工具报错、超时或没有返回，只如实报告，不要自行结束或假装完成。',
  '',
  '所有相对路径都以当前工作目录（本次试用区）为根。上级后续只通过信件沟通；没有人工补发提示。',
  '',
].join('\n');
await fs.writeFile(promptPath, prompt, { encoding: 'utf8', mode: 0o600 });
await fs.writeFile(
  overlayPath,
  [
    '# Temporary isolated overlay for the RL-006 pilot trial.',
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
    '    - id: relay-rl006-mvp',
    "      name: '@deepseek-ai/dsh-mcp-client'",
    '      config:',
    '        serverName: relay',
    '        transport: stdio',
    `        command: ${JSON.stringify(process.execPath)}`,
    '        args:',
    `          - ${JSON.stringify(path.join(here, '..', 'rl003', 'proxy.mjs'))}`,
    `        cwd: ${JSON.stringify(pilotDir)}`,
    '        env:',
    `          RELAY_RUN_DIR: ${JSON.stringify(pilotDir)}`,
    `          RELAY_RUNTIME_DIR: ${JSON.stringify(proxyRuntimeDir)}`,
    `          RELAY_INBOX_DIR: ${JSON.stringify(path.join(pilotDir, 'inbox'))}`,
    `          RELAY_RECIPIENT: ${JSON.stringify(PILOT_RECIPIENT)}`,
    `          RELAY_MAX_WAIT_MS: ${JSON.stringify(String(maxWaitMs))}`,
    `          RELAY_MAX_RECEIVE_CALLS: ${JSON.stringify(String(maxReceiveCalls))}`,
    '        toolCallTimeoutMs: 180000',
    '        startupTimeoutMs: 30000',
    '        failOnStartupError: true',
    '        reconnect:',
    '          enabled: false',
    '',
  ].join('\n'),
  'utf8'
);
const runConfig = {
  mode: 'real-rl006',
  taskId: PILOT_TASK_ID,
  recipient: PILOT_RECIPIENT,
  supervisorId,
  pilotDir,
  conditionTimeoutMs,
  clientTimeoutMs,
  maxToolCalls,
  maxReceiveCalls,
  maxWaitMs,
  boardProbeSeconds,
  client: {
    kind: 'DeepSeek Harness headless (single employee, isolated DSH_HOME)',
    dshVersion,
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    mcpServerName: 'relay',
    mcpTool: 'mcp__relay__receive',
    permissionMode: 'workspace-write',
    approvalPolicy: 'never',
    reconnectEnabled: false,
    initialPromptCount: 1,
  },
  startedAt: new Date().toISOString(),
  startedAtEpoch: Date.now(),
};
await fs.writeFile(
  path.join(runtimeDir, 'run-config.json'),
  `${JSON.stringify(runConfig, null, 2)}\n`
);
await launchEvent({ event: 'trial_started', taskId: PILOT_TASK_ID, pilotDir });
await fs.copyFile(credentialsSource, credentialsCopy);
await fs.chmod(credentialsCopy, 0o600);

let supervisor = null;
let supervisorExit = null;
let supervisorOut = null;
let supervisorErr = null;
let clientState = null;
let overallTimeout = null;
let cleanedCredentials = false;
try {
  supervisor = spawn(
    process.execPath,
    [
      path.join(here, 'trial-supervisor.mjs'),
      '--pilot',
      pilotDir,
      '--run-dir',
      runDir,
      '--condition-timeout-seconds',
      String(conditionTimeoutSeconds),
      '--board-probe-seconds',
      String(boardProbeSeconds),
    ],
    { cwd: pilotDir, env: { ...process.env }, stdio: ['ignore', 'pipe', 'pipe'] }
  );
  supervisorOut = createWriteStream(path.join(runtimeDir, 'supervisor.stdout.log'), {
    flags: 'a',
  });
  supervisorErr = createWriteStream(path.join(runtimeDir, 'supervisor.stderr.log'), {
    flags: 'a',
  });
  supervisor.stdout.pipe(supervisorOut);
  supervisor.stderr.pipe(supervisorErr);
  const supervisorClosed = new Promise((resolve) => {
    supervisor.once('close', (code, signal) => {
      supervisorExit = { code, signal, atEpoch: Date.now() };
      resolve(supervisorExit);
    });
  });
  await launchEvent({
    event: 'supervisor_spawned',
    childPid: supervisor.pid,
    supervisorId,
  });
  let ready = false;
  for (let count = 0; count < 200; count += 1) {
    if (await pathExists(path.join(runtimeDir, 'supervisor-ready.json'))) {
      ready = true;
      break;
    }
    await sleep(50);
  }
  if (!ready) throw new Error('supervisor did not become ready');
  await launchEvent({
    event: 'supervisor_ready_observed',
    childPid: supervisor.pid,
  });

  const cleanEnvBase = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (key.startsWith('DSH_')) continue;
    if (key === 'DEEPSEEK_API_KEY' || key === 'DEEPSEEK_BASE_URL') continue;
    cleanEnvBase[key] = value;
  }
  cleanEnvBase.ELECTRON_RUN_AS_NODE = '1';
  const launchAtEpoch = Date.now();
  const clientArgs = [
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
  ];
  const child = spawn(electronExecutable, clientArgs, {
    cwd: pilotDir,
    env: { ...cleanEnvBase, DSH_HOME: dshHome },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  clientState = {
    child,
    exit: null,
    sessionIds: new Set(),
    sessionId: null,
    toolCallCount: 0,
    toolCallLimitHit: false,
    clientTimeoutHit: false,
    closed: null,
  };
  clientState.closed = new Promise((resolve) => {
    child.once('close', (code, signal) => {
      clientState.exit = { code, signal, atEpoch: Date.now() };
      resolve(clientState.exit);
    });
  });
  child.once('error', (error) => {
    clientState.exit = {
      code: null,
      signal: null,
      error: String(error?.message ?? error),
      atEpoch: Date.now(),
    };
  });
  await launchEvent({
    event: 'client_spawned',
    employee: PILOT_RECIPIENT,
    childPid: child.pid,
    dshHome,
    supervisorId,
  });
  const stderrStream = createWriteStream(stderrPath, { flags: 'a' });
  child.stderr.on('data', (chunk) => stderrStream.write(chunk));
  const nonJsonStream = createWriteStream(nonJsonPath, { flags: 'a' });
  const rl = readline.createInterface({ input: child.stdout, crlfDelay: Infinity });
  rl.on('line', (line) => {
    if (!line.trim()) return;
    let parsed;
    try {
      parsed = JSON.parse(line);
    } catch {
      nonJsonStream.write(`${line}\n`);
      return;
    }
    const observedAtEpoch = Date.now();
    if (parsed?.type === 'session' && parsed.sessionId) {
      clientState.sessionId = String(parsed.sessionId);
      clientState.sessionIds.add(clientState.sessionId);
    }
    if (parsed?.type === 'tool_call') {
      clientState.toolCallCount += 1;
      if (clientState.toolCallCount > maxToolCalls && !clientState.toolCallLimitHit) {
        clientState.toolCallLimitHit = true;
        launchEvent({
          event: 'tool_call_limit_exceeded',
          employee: PILOT_RECIPIENT,
          toolCallCount: clientState.toolCallCount,
          maxToolCalls,
        }).catch(() => {});
        child.kill('SIGTERM');
      }
    }
    if (parsed?.type !== 'text' && parsed?.type !== 'thinking') {
      appendFileSync(
        eventsObservedPath,
        `${JSON.stringify({
          observedAtEpoch,
          observedAt: new Date(observedAtEpoch).toISOString(),
          event: parsed,
        })}\n`,
        'utf8'
      );
    }
  });
  clientState.rl = rl;
  clientState.stderrStream = stderrStream;
  clientState.nonJsonStream = nonJsonStream;
  await launchEvent({
    event: 'initial_prompt_sent',
    employee: PILOT_RECIPIENT,
    promptCount: 1,
    promptSha256: sha256(prompt),
  });
  child.stdin.end(prompt);

  overallTimeout = setTimeout(async () => {
    for (const target of [clientState]) {
      if (target.child.exitCode === null) {
        target.clientTimeoutHit = true;
        await launchEvent({
          event: 'client_timeout',
          employee: PILOT_RECIPIENT,
          elapsedMs: Date.now() - launchAtEpoch,
        });
        target.child.kill('SIGTERM');
      }
    }
    if (supervisor && supervisor.exitCode === null) {
      await launchEvent({
        event: 'supervisor_timeout_killed',
        elapsedMs: Date.now() - launchAtEpoch,
      });
      supervisor.kill('SIGTERM');
    }
  }, clientTimeoutMs);
  overallTimeout.unref?.();

  const [clientExit, supervisorResultExit] = await Promise.all([
    clientState.closed,
    supervisorClosed,
  ]);
  clearTimeout(overallTimeout);
  clientState.rl.close();
  await new Promise((resolve) => clientState.stderrStream.end(resolve));
  await new Promise((resolve) => clientState.nonJsonStream.end(resolve));
  await Promise.race([supervisorClosed, sleep(2000)]);
  supervisorOut.end();
  supervisorErr.end();
  await launchEvent({
    event: 'all_clients_closed',
    clients: [
      {
        employee: PILOT_RECIPIENT,
        exitCode: clientExit.code,
        exitSignal: clientExit.signal,
        atEpoch: clientExit.atEpoch,
        toolCallCount: clientState.toolCallCount,
        toolCallLimitHit: clientState.toolCallLimitHit,
        clientTimeoutHit: clientState.clientTimeoutHit,
      },
    ],
  });
  const supervisorResult = await (async () => {
    try {
      return JSON.parse(
        await fs.readFile(path.join(runtimeDir, 'supervisor-result.json'), 'utf8')
      );
    } catch (error) {
      if (error?.code === 'ENOENT') return null;
      throw error;
    }
  })();
  const trialResult = {
    mode: 'real-rl006',
    taskId: PILOT_TASK_ID,
    recipient: PILOT_RECIPIENT,
    supervisorId,
    dshVersion,
    conditionTimeoutMs,
    clientTimeoutMs,
    maxToolCalls,
    maxReceiveCalls,
    boardProbeSeconds,
    clientCount: 1,
    initialPromptCount: 1,
    employee: {
      employee: PILOT_RECIPIENT,
      workspace: pilotDir,
      childPid: clientState.child.pid,
      sessionHash: clientState.sessionId
        ? sha256(clientState.sessionId).slice(0, 16)
        : null,
      sessionCount: clientState.sessionIds.size,
      clientExit: clientState.exit,
      toolCallCount: clientState.toolCallCount,
      toolCallLimitHit: clientState.toolCallLimitHit,
      clientTimeoutHit: clientState.clientTimeoutHit,
    },
    supervisorExit,
    supervisorResult,
    finalizedAtEpoch: Date.now(),
    finalizedAt: new Date().toISOString(),
  };
  await fs.writeFile(
    path.join(runtimeDir, 'trial-result.json'),
    `${JSON.stringify(trialResult, null, 2)}\n`
  );
  await launchEvent({ event: 'trial_finished', result: trialResult });
  if (supervisorResult?.valid !== true) process.exitCode = 1;
} catch (error) {
  await launchEvent({
    event: 'trial_error',
    name: error?.name ?? 'Error',
    message: String(error?.message ?? error).slice(0, 500),
  }).catch(() => {});
  if (clientState?.child.exitCode === null) clientState.child.kill('SIGTERM');
  if (supervisor && supervisor.exitCode === null) supervisor.kill('SIGTERM');
  await fs
    .writeFile(
      path.join(runtimeDir, 'trial-result.json'),
      `${JSON.stringify(
        {
          mode: 'real-rl006',
          taskId: PILOT_TASK_ID,
          error: String(error?.message ?? error),
          finalizedAtEpoch: Date.now(),
        },
        null,
        2
      )}\n`
    )
    .catch(() => {});
  process.exitCode = 1;
} finally {
  if (overallTimeout) clearTimeout(overallTimeout);
  for (const stream of [supervisorOut, supervisorErr]) {
    if (stream && !stream.writableEnded) stream.end();
  }
  if (!cleanedCredentials) {
    await fs.rm(privateDir, { recursive: true, force: true });
    cleanedCredentials = true;
    await launchEvent({ event: 'credentials_copies_removed' }).catch(() => {});
  }
}
