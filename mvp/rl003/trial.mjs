#!/usr/bin/env node
// RL-003 Experiment A launcher. One real DSH headless session, one initial
// prompt, one supervisor script, strict total time and tool-call limits, no
// retry. Experiment B is run separately only after this client and its Proxy
// have exited.

import { createHash } from 'node:crypto';
import { execFileSync, spawn } from 'node:child_process';
import { appendFileSync, createWriteStream, promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';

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
    if (next === undefined || next.startsWith('--')) {
      out[key] = 'true';
    } else {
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

async function writeFile(filePath, content, mode = 0o600) {
  await fs.writeFile(filePath, content, { encoding: 'utf8', mode });
}

async function waitForFile(filePath, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await pathExists(filePath)) return true;
    await sleep(50);
  }
  return false;
}

const args = parseArgs(process.argv.slice(2));
if (!args['run-dir']) {
  console.error('--run-dir is required');
  process.exit(2);
}
const runDir = path.resolve(args['run-dir']);
const taskId = args['task-id'] ?? 'RL-003-R1';
const sessionAlias = args['session-alias'] ?? 'employee-rl003';
const roundDelaysSeconds = String(
  args['round-delays-seconds'] ?? '30,5,0'
)
  .split(',')
  .map((value) => Number(value.trim()));
const conditionTimeoutSeconds = Number(
  args['condition-timeout-seconds'] ?? 90
);
const finalAckTimeoutSeconds = Number(args['final-ack-timeout-seconds'] ?? 90);
const clientTimeoutSeconds = Number(
  args['client-timeout-seconds'] ?? 360
);
const maxToolCalls = Number(args['max-tool-calls'] ?? 40);
const maxReceiveCalls = Number(args['max-receive-calls'] ?? 12);
const roundDelaysMs = roundDelaysSeconds.map((value) => Math.round(value * 1000));
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const finalAckTimeoutMs = Math.round(finalAckTimeoutSeconds * 1000);
const clientTimeoutMs = Math.round(clientTimeoutSeconds * 1000);

if (
  roundDelaysSeconds.length !== 3 ||
  !roundDelaysSeconds.every((value) => Number.isFinite(value) && value >= 0) ||
  !roundDelaysSeconds.some((value) => value >= 30)
) {
  console.error('formal trial requires three round delays with at least one >= 30s');
  process.exit(2);
}
if (
  !Number.isFinite(conditionTimeoutSeconds) ||
  conditionTimeoutSeconds <= 0 ||
  !Number.isFinite(finalAckTimeoutSeconds) ||
  finalAckTimeoutSeconds <= 0 ||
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

let entries = [];
try {
  entries = await fs.readdir(runDir);
} catch (error) {
  if (error?.code !== 'ENOENT') throw error;
}
if (entries.length > 0) {
  console.error(`run directory is not empty: ${runDir}`);
  process.exit(2);
}

const dirs = {
  blackboard: path.join(runDir, 'blackboard'),
  inbox: path.join(runDir, 'mailbox', 'inbox'),
  outbox: path.join(runDir, 'mailbox', 'outbox'),
  reports: path.join(runDir, 'reports'),
  runtime: path.join(runDir, 'runtime'),
  dshHome: path.join(runDir, 'dsh-home'),
  private: path.join(runDir, 'private'),
};
for (const dir of Object.values(dirs)) {
  await fs.mkdir(dir, { recursive: true, mode: 0o700 });
}
await fs.chmod(dirs.private, 0o700);

const launchLog = path.join(dirs.runtime, 'launch-events.jsonl');
async function launchEvent(event) {
  const record = {
    ts: new Date().toISOString(),
    epochMs: Date.now(),
    pid: process.pid,
    ...event,
  };
  await fs.appendFile(launchLog, `${JSON.stringify(record)}\n`, 'utf8');
}

const credentialsCopy = path.join(dirs.private, '.credentials.yaml');
const overlayPath = path.join(runDir, 'dsh-mcp-overlay.yml');
const promptPath = path.join(runDir, 'prompt.txt');
const observedEventsPath = path.join(dirs.runtime, 'dsh-events-observed.jsonl');
const dshStderrPath = path.join(dirs.runtime, 'dsh-stderr.log');
const dshStdoutNonJsonPath = path.join(dirs.runtime, 'dsh-nonjson.log');
const messengerStdoutPath = path.join(dirs.runtime, 'messenger.stdout.log');
const messengerStderrPath = path.join(dirs.runtime, 'messenger.stderr.log');
const trialResultPath = path.join(dirs.runtime, 'trial-result.json');
const letter1ReadyPath = path.join(dirs.runtime, 'messenger-letter1-saved.json');
const messengerResultPath = path.join(dirs.runtime, 'messenger-result.json');

const prompt = [
  `你是 squid-relay RL-003 的试验员工（会话别名 ${sessionAlias}）。这是一块只含虚构任务的临时试验板。`,
  '',
  '工作规则：',
  '1. 立即调用工具 mcp__relay__receive，参数为 {}，等信。你会持续收到信件。',
  '2. 如果收到 kind="work" 的工作信：按信中的 material 引用读取当前任务材料；严格按材料完成本轮小任务，写入当轮报告和当轮回执；写完回执后不要结束，继续调用 mcp__relay__receive {} 等下一封。',
  '3. 如果收到 kind="finish" 的收工决定：先读取它引用的收工决定材料，核对任务号、轮次、信件编号、材料以及材料中的决定内容都与信封一致；然后按材料要求写入收工确认，简短回复“收到，收工”并结束。只有这种匹配的收工决定才能正常结束。',
  '4. 不要调用 bash，不要创建目录，使用原生 read 和 write 工具。不要修改任务单或信封，不要重复处理旧信，不要编造标记、答案或结果。',
  '5. 如果工具报错、超时或没有返回，只如实报告，不要自行结束或假装完成。',
  '',
  '所有相对路径都以当前工作目录（本次试验目录）为根。',
  '',
].join('\n');
await writeFile(promptPath, prompt);

const maxWaitMs = 120_000;
const toolCallTimeoutMs = maxWaitMs + 60_000;
const overlay = [
  '# Temporary isolated overlay for RL-003 Round 1 Experiment A.',
  '# It lives in the trial directory and is not a profile/global config edit.',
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
  '    - id: relay-rl003-mvp',
  "      name: '@deepseek-ai/dsh-mcp-client'",
  '      config:',
  '        serverName: relay',
  '        transport: stdio',
  `        command: ${JSON.stringify(process.execPath)}`,
  '        args:',
  `          - ${JSON.stringify(path.join(here, 'proxy.mjs'))}`,
  `        cwd: ${JSON.stringify(runDir)}`,
  '        env:',
  `          RELAY_RUN_DIR: ${JSON.stringify(runDir)}`,
  `          RELAY_RECIPIENT: ${JSON.stringify(sessionAlias)}`,
  `          RELAY_MAX_WAIT_MS: ${JSON.stringify(String(maxWaitMs))}`,
  `          RELAY_MAX_RECEIVE_CALLS: ${JSON.stringify(String(maxReceiveCalls))}`,
  `        toolCallTimeoutMs: ${toolCallTimeoutMs}`,
  '        startupTimeoutMs: 30000',
  '        failOnStartupError: true',
  '        reconnect:',
  '          enabled: false',
  '',
].join('\n');
await writeFile(overlayPath, overlay);

const runConfig = {
  mode: 'real-A',
  taskId,
  sessionAlias,
  roundDelaysSeconds,
  roundDelaysMs,
  conditionTimeoutSeconds,
  conditionTimeoutMs,
  finalAckTimeoutSeconds,
  finalAckTimeoutMs,
  clientTimeoutSeconds,
  clientTimeoutMs,
  maxToolCalls,
  maxReceiveCalls,
  maxWaitMs,
  client: {
    kind: 'DeepSeek Harness headless (isolated DSH_HOME)',
    dshVersion,
    executable: process.execPath,
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    mcpServerName: 'relay',
    mcpTool: 'mcp__relay__receive',
    permissionMode: 'workspace-write',
    approvalPolicy: 'never',
    reconnectEnabled: false,
    isolatedDshHome: true,
    initialPromptCount: 1,
  },
  startedAt: new Date().toISOString(),
  startedAtEpoch: Date.now(),
};
await writeFile(
  path.join(dirs.runtime, 'run-config.json'),
  `${JSON.stringify(runConfig, null, 2)}\n`
);
await launchEvent({
  event: 'trial_started',
  taskId,
  roundDelaysMs,
  conditionTimeoutMs,
  finalAckTimeoutMs,
  clientTimeoutMs,
  maxToolCalls,
  maxReceiveCalls,
});

let messenger = null;
let dsh = null;
let cleanedCredentials = false;
let hardTimeout = null;
let clientTimeoutHit = false;
let toolCallLimitHit = false;
let toolCallCount = 0;
let dshSessionId = null;
const dshSessionIds = new Set();
let dshExit = null;
let messengerExit = null;
let messengerClosed = null;

async function removeSecretCopy() {
  if (!cleanedCredentials) {
    await fs.rm(dirs.private, { recursive: true, force: true });
    cleanedCredentials = true;
    await launchEvent({ event: 'credentials_copy_removed' });
  }
}

async function killChild(child, name) {
  if (!child || child.exitCode !== null || child.killed) return;
  await launchEvent({ event: 'terminating_child', name, childPid: child.pid });
  child.kill('SIGTERM');
  const deadline = Date.now() + 5000;
  while (child.exitCode === null && Date.now() < deadline) await sleep(100);
  if (child.exitCode === null) {
    await launchEvent({ event: 'killing_child', name, childPid: child.pid });
    child.kill('SIGKILL');
  }
}

try {
  await fs.copyFile(credentialsSource, credentialsCopy);
  await fs.chmod(credentialsCopy, 0o600);

  messenger = spawn(
    process.execPath,
    [
      path.join(here, 'messenger.mjs'),
      '--run-dir',
      runDir,
      '--task-id',
      taskId,
      '--session-alias',
      sessionAlias,
      '--round-delays-seconds',
      roundDelaysSeconds.join(','),
      '--condition-timeout-seconds',
      String(conditionTimeoutSeconds),
      '--final-ack-timeout-seconds',
      String(finalAckTimeoutSeconds),
    ],
    {
      cwd: runDir,
      env: { ...process.env, RELAY_RUN_DIR: runDir },
      stdio: ['ignore', 'pipe', 'pipe'],
    }
  );
  const messengerOut = createWriteStream(messengerStdoutPath, { flags: 'a' });
  const messengerErr = createWriteStream(messengerStderrPath, { flags: 'a' });
  messenger.stdout.pipe(messengerOut);
  messenger.stderr.pipe(messengerErr);
  messengerClosed = new Promise((resolve) => {
    messenger.once('close', (code, signal) => {
      messengerExit = { code, signal, atEpoch: Date.now() };
      resolve();
    });
  });
  messenger.once('error', (error) => {
    messengerExit = {
      code: null,
      signal: null,
      error: String(error?.message ?? error),
      atEpoch: Date.now(),
    };
  });
  await launchEvent({ event: 'messenger_spawned', childPid: messenger.pid });
  const ready = await waitForFile(letter1ReadyPath, 10_000);
  if (!ready) throw new Error('messenger did not save the first work letter');
  await launchEvent({
    event: 'letter1_saved_observed',
    childPid: messenger.pid,
  });

  const cleanEnv = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (key.startsWith('DSH_')) continue;
    if (key === 'DEEPSEEK_API_KEY' || key === 'DEEPSEEK_BASE_URL') continue;
    cleanEnv[key] = value;
  }
  cleanEnv.DSH_HOME = dirs.dshHome;
  cleanEnv.ELECTRON_RUN_AS_NODE = '1';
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
  const launchedAtEpoch = Date.now();
  await launchEvent({
    event: 'client_launching',
    executable: electronExecutable,
    dshVersion,
    profile: 'headless',
    isolatedHome: dirs.dshHome,
    mcpServer: 'relay',
    mcpTool: 'mcp__relay__receive',
    permissionMode: 'workspace-write',
    approvalPolicy: 'never',
    initialPromptCount: 1,
    launchEpoch: launchedAtEpoch,
  });
  dsh = spawn(electronExecutable, clientArgs, {
    cwd: runDir,
    env: cleanEnv,
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  const dshClosed = new Promise((resolve) => {
    dsh.once('close', (code, signal) => {
      dshExit = { code, signal, atEpoch: Date.now() };
      resolve();
    });
  });
  dsh.once('error', (error) => {
    dshExit = {
      code: null,
      signal: null,
      error: String(error?.message ?? error),
      atEpoch: Date.now(),
    };
  });
  await launchEvent({ event: 'client_spawned', childPid: dsh.pid });
  await launchEvent({
    event: 'client_hard_deadline_set',
    deadlineEpoch: launchedAtEpoch + clientTimeoutMs,
    clientTimeoutMs,
    maxToolCalls,
    maxReceiveCalls,
  });

  const dshStderrStream = createWriteStream(dshStderrPath, { flags: 'a' });
  dsh.stderr.on('data', (chunk) => dshStderrStream.write(chunk));
  const nonJsonStream = createWriteStream(dshStdoutNonJsonPath, { flags: 'a' });
  const rl = readline.createInterface({ input: dsh.stdout, crlfDelay: Infinity });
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
    const observedIso = new Date(observedAtEpoch).toISOString();
    if (parsed?.type === 'session' && parsed.sessionId) {
      dshSessionId = String(parsed.sessionId);
      dshSessionIds.add(dshSessionId);
    }
    if (parsed?.type === 'tool_call') {
      toolCallCount += 1;
      if (toolCallCount > maxToolCalls && !toolCallLimitHit) {
        toolCallLimitHit = true;
        launchEvent({
          event: 'tool_call_limit_exceeded',
          toolCallCount,
          maxToolCalls,
          atEpoch: Date.now(),
        }).catch(() => {});
        dsh.kill('SIGTERM');
      }
    }
    if (parsed?.type !== 'text' && parsed?.type !== 'thinking') {
      appendFileSync(
        observedEventsPath,
        `${JSON.stringify({
          observedAtEpoch,
          observedAt: observedIso,
          event: parsed,
        })}\n`,
        'utf8'
      );
    }
  });
  dsh.stdin.end(prompt);

  hardTimeout = setTimeout(async () => {
    clientTimeoutHit = true;
    await launchEvent({
      event: 'client_timeout',
      waitedMs: Date.now() - launchedAtEpoch,
    });
    await killChild(dsh, 'dsh');
  }, clientTimeoutMs);
  hardTimeout.unref?.();

  await dshClosed;
  clearTimeout(hardTimeout);
  rl.close();
  await new Promise((resolve) => dshStderrStream.end(resolve));
  await new Promise((resolve) => nonJsonStream.end(resolve));
  await launchEvent({
    event: 'client_closed',
    exitCode: dshExit?.code ?? null,
    exitSignal: dshExit?.signal ?? null,
    atEpoch: dshExit?.atEpoch ?? Date.now(),
    observedToolCallCount: toolCallCount,
    toolCallLimitHit,
    clientTimeoutHit,
  });

  if (messenger.exitCode === null) {
    const resultReady = await waitForFile(messengerResultPath, 10_000);
    if (!resultReady && messenger.exitCode === null) {
      await launchEvent({
        event: 'client_exited_before_messenger_result',
        graceMs: 10000,
      });
      await killChild(messenger, 'messenger');
    }
  }
  await Promise.race([
    messengerClosed,
    sleep(10_000).then(() => {
      if (messenger.exitCode === null) messenger.kill('SIGTERM');
    }),
  ]);
  messengerOut.end();
  messengerErr.end();

  let messengerResult = null;
  try {
    messengerResult = JSON.parse(await fs.readFile(messengerResultPath, 'utf8'));
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  let proxyState = null;
  try {
    proxyState = JSON.parse(
      await fs.readFile(path.join(dirs.runtime, 'proxy-state.json'), 'utf8')
    );
  } catch {}
  let proxyWaitingState = null;
  try {
    proxyWaitingState = JSON.parse(
      await fs.readFile(path.join(dirs.runtime, 'proxy-waiting.json'), 'utf8')
    );
  } catch {}

  const trialResult = {
    mode: 'real-A',
    taskId,
    sessionAlias,
    roundDelaysSeconds,
    roundDelaysMs,
    conditionTimeoutSeconds,
    finalAckTimeoutSeconds,
    clientTimeoutSeconds,
    maxToolCalls,
    maxReceiveCalls,
    dshVersion,
    dshSessionHash: dshSessionId ? sha256(dshSessionId).slice(0, 16) : null,
    sessionCount: dshSessionIds.size,
    clientExit: dshExit,
    clientTimeoutHit,
    toolCallLimitHit,
    observedToolCallCount: toolCallCount,
    initialPromptCount: 1,
    permissionMode: 'workspace-write',
    approvalPolicy: 'never',
    messengerExit,
    messengerResult,
    proxyState,
    proxyWaitingState,
    finishedAtEpoch: Date.now(),
    finishedAt: new Date().toISOString(),
  };
  await writeFile(trialResultPath, `${JSON.stringify(trialResult, null, 2)}\n`);
  await launchEvent({ event: 'trial_finished', result: trialResult });
} catch (error) {
  await launchEvent({
    event: 'trial_error',
    name: error?.name ?? 'Error',
    message: String(error?.message ?? error).slice(0, 500),
  });
  const failure = {
    mode: 'real-A',
    taskId,
    error: String(error?.message ?? error),
    finishedAtEpoch: Date.now(),
    finishedAt: new Date().toISOString(),
  };
  try {
    await writeFile(trialResultPath, `${JSON.stringify(failure, null, 2)}\n`);
  } catch {}
  await killChild(dsh, 'dsh');
  await killChild(messenger, 'messenger');
  process.exitCode = 1;
} finally {
  if (hardTimeout) clearTimeout(hardTimeout);
  await removeSecretCopy();
}
