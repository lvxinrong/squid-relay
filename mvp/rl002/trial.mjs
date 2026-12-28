#!/usr/bin/env node
// RL-002 real-session trial launcher. It creates one fresh temporary
// environment, starts the pure-program messenger first (letter 1 is saved
// before the client), then launches exactly one real DSH headless session with
// one initial prompt. It does not write a task sheet, letter, or receipt.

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
const taskId = args['task-id'] ?? 'RL-002-R1';
const sessionAlias = args['session-alias'] ?? 'employee-rl001';
const minDelaySeconds = Number(args['min-delay-seconds'] ?? 30);
const conditionTimeoutSeconds = Number(
  args['condition-timeout-seconds'] ?? 120
);
const receiptTimeoutSeconds = Number(args['receipt-timeout-seconds'] ?? 120);
const clientTimeoutSeconds = Number(
  args['client-timeout-seconds'] ??
    conditionTimeoutSeconds + receiptTimeoutSeconds + minDelaySeconds + 60
);
const minDelayMs = Math.round(minDelaySeconds * 1000);
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const receiptTimeoutMs = Math.round(receiptTimeoutSeconds * 1000);
const clientTimeoutMs = Math.round(clientTimeoutSeconds * 1000);

if (!Number.isFinite(minDelaySeconds) || minDelaySeconds < 30) {
  console.error('real trial requires --min-delay-seconds >= 30');
  process.exit(2);
}
if (
  !Number.isFinite(conditionTimeoutSeconds) ||
  conditionTimeoutSeconds <= 0 ||
  !Number.isFinite(receiptTimeoutSeconds) ||
  receiptTimeoutSeconds <= 0 ||
  !Number.isFinite(clientTimeoutSeconds) ||
  clientTimeoutSeconds <= 0
) {
  console.error('timeouts must be positive finite numbers');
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
const observedEventsPath = path.join(
  dirs.runtime,
  'dsh-events-observed.jsonl'
);
const dshStderrPath = path.join(dirs.runtime, 'dsh-stderr.log');
const dshStdoutNonJsonPath = path.join(dirs.runtime, 'dsh-nonjson.log');
const messengerStdoutPath = path.join(dirs.runtime, 'messenger.stdout.log');
const messengerStderrPath = path.join(dirs.runtime, 'messenger.stderr.log');
const trialResultPath = path.join(dirs.runtime, 'trial-result.json');
const letter1ReadyPath = path.join(
  dirs.runtime,
  'messenger-letter1-saved.json'
);
const messengerResultPath = path.join(
  dirs.runtime,
  'messenger-result.json'
);

const prompt = [
  `你是 squid-relay RL-002 第 1 轮的试验员工（会话别名 ${sessionAlias}）。`,
  '本轮有两封信：第一封已经保存在信箱中；第二封会在你交回第一份回执并再次等信后到达。',
  '',
  '只执行下面的流程：',
  '1. 立即调用工具 mcp__relay__receive，参数为 {}，收取第一封信。',
  '2. 按信中的 material 引用，用原生 read 工具读取当前试验目录里的第一版任务单；按任务单要求，用原生 write 工具写第一份回执。',
  '3. 写完第一份回执后不要结束；再次调用 mcp__relay__receive，参数为 {}，等第二封信。',
  '4. 收到第二封后，按信中的 material 引用读取第二版任务单，并按任务单要求写第二份回执。',
  '5. 两封都写完后，简短回复“两封已回传”并结束。',
  '',
  '所有相对路径都以当前工作目录（本次试验目录）为根。',
  '不要调用 bash，不要创建目录，不要修改任务单或信封，不要重复消费旧信，不要编造标记。',
  '如果 receive 报错、超时或没有返回，只如实报告，不要假装完成。',
  '',
].join('\n');
await writeFile(promptPath, prompt);

const maxWaitMs = conditionTimeoutMs + minDelayMs + 30_000;
const toolCallTimeoutMs = maxWaitMs + 60_000;
const overlay = [
  '# Temporary isolated overlay for RL-002 Round 1.',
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
  '    - id: relay-rl002-mvp',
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
  `          RELAY_MAX_WAIT_MS: ${JSON.stringify(String(maxWaitMs))}`,
  '          RELAY_EXPECTED_LETTERS: "2"',
  `        toolCallTimeoutMs: ${toolCallTimeoutMs}`,
  '        startupTimeoutMs: 30000',
  '        failOnStartupError: true',
  '        reconnect:',
  '          enabled: false',
  '',
].join('\n');
await writeFile(overlayPath, overlay);

const runConfig = {
  mode: 'real',
  taskId,
  sessionAlias,
  rounds: [1, 2],
  lettersExpected: 2,
  minDelaySeconds,
  minDelayMs,
  conditionTimeoutSeconds,
  conditionTimeoutMs,
  receiptTimeoutSeconds,
  receiptTimeoutMs,
  clientTimeoutSeconds,
  clientTimeoutMs,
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
  minDelayMs,
  conditionTimeoutMs,
  receiptTimeoutMs,
  clientTimeoutMs,
});

let messenger = null;
let dsh = null;
let cleanedCredentials = false;
let hardTimeout = null;
let clientTimeoutHit = false;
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

  // 1) Messenger first. It must save marker A / task.v1 / letter-001 before we
  // launch the client, which is confirmed by this explicit ready file.
  messenger = spawn(
    process.execPath,
    [
      path.join(here, 'messenger.mjs'),
      '--run-dir',
      runDir,
      '--task-id',
      taskId,
      '--min-delay-seconds',
      String(minDelaySeconds),
      '--condition-timeout-seconds',
      String(conditionTimeoutSeconds),
      '--receipt-timeout-seconds',
      String(receiptTimeoutSeconds),
      '--session-alias',
      sessionAlias,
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
  if (!ready) throw new Error('messenger did not save letter 1 before timeout');
  await launchEvent({
    event: 'letter1_saved_observed',
    childPid: messenger.pid,
    readyPath: 'runtime/messenger-letter1-saved.json',
  });

  // 2) Exactly one real client session, one initial prompt on stdin, no retry.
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
  });

  const dshStderrStream = createWriteStream(dshStderrPath, { flags: 'a' });
  dsh.stderr.on('data', (chunk) => dshStderrStream.write(chunk));
  const nonJsonStream = createWriteStream(dshStdoutNonJsonPath, {
    flags: 'a',
  });
  const rl = readline.createInterface({
    input: dsh.stdout,
    crlfDelay: Infinity,
  });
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
    // The whole assistant text/thinking stream is deliberately not kept.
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
  } catch {
    // Absent means no completed receive() occurred.
  }
  let proxyWaitingState = null;
  try {
    proxyWaitingState = JSON.parse(
      await fs.readFile(path.join(dirs.runtime, 'proxy-waiting.json'), 'utf8')
    );
  } catch {
    // Absent means no receive() state was written.
  }

  const trialResult = {
    mode: 'real',
    taskId,
    sessionAlias,
    rounds: [1, 2],
    lettersExpected: 2,
    minDelaySeconds,
    minDelayMs,
    conditionTimeoutSeconds,
    receiptTimeoutSeconds,
    clientTimeoutSeconds,
    dshVersion,
    dshSessionHash: dshSessionId ? sha256(dshSessionId).slice(0, 16) : null,
    sessionCount: dshSessionIds.size,
    clientExit: dshExit,
    clientTimeoutHit,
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
  await writeFile(
    trialResultPath,
    `${JSON.stringify(trialResult, null, 2)}\n`
  );
  await launchEvent({ event: 'trial_finished', result: trialResult });
} catch (error) {
  await launchEvent({
    event: 'trial_error',
    name: error?.name ?? 'Error',
    message: String(error?.message ?? error).slice(0, 500),
  });
  const failure = {
    mode: 'real',
    taskId,
    error: String(error?.message ?? error),
    finishedAtEpoch: Date.now(),
    finishedAt: new Date().toISOString(),
  };
  try {
    await writeFile(
      trialResultPath,
      `${JSON.stringify(failure, null, 2)}\n`
    );
  } catch {
    // Best effort.
  }
  await killChild(dsh, 'dsh');
  await killChild(messenger, 'messenger');
  process.exitCode = 1;
} finally {
  if (hardTimeout) clearTimeout(hardTimeout);
  await removeSecretCopy();
}
