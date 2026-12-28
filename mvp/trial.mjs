#!/usr/bin/env node
// RL-001 Round 1 trial launcher.
// It creates one isolated run directory, starts the independent messenger
// before the client, launches one real DSH headless session with an MCP stdio
// server, and records the run. It does not answer for the employee and never
// writes the receipt.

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
const mode = args.mode ?? 'simulation';
if (!['real', 'simulation'].includes(mode)) {
  console.error('--mode must be real or simulation');
  process.exit(2);
}
if (!args['run-dir']) {
  console.error('--run-dir is required');
  process.exit(2);
}

const runDir = path.resolve(args['run-dir']);
const taskId = args['task-id'] ?? 'RL-001-R1';
const round = Number(args.round ?? 1);
const sessionAlias =
  args['session-alias'] ?? process.env.RELAY_SESSION_ALIAS ?? 'employee-rl001';
const waitSeconds = Number(
  args['wait-seconds'] ?? (mode === 'real' ? 600 : 15)
);
const warmupSeconds = Number(args['warmup-seconds'] ?? 15);
if (!Number.isInteger(round)) {
  console.error('--round must be an integer');
  process.exit(2);
}
if (!Number.isFinite(waitSeconds) || waitSeconds < 0) {
  console.error('--wait-seconds must be a non-negative number');
  process.exit(2);
}
if (mode === 'real' && waitSeconds < 600) {
  console.error('real mode requires --wait-seconds >= 600');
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
  // Desktop ships DSH inside app.asar. A system Node cannot read through the
  // archive, but the installed Electron executable can in Node mode.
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

// A run directory must be fresh. This keeps the experiment state free of an
// older task.v2, envelope, receipt, or waiting record.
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
const taskV1Path = path.join(dirs.blackboard, 'task.v1.md');
const observedEventsPath = path.join(
  dirs.runtime,
  'dsh-events-observed.jsonl'
);
const dshStderrPath = path.join(dirs.runtime, 'dsh-stderr.log');
const dshStdoutNonJsonPath = path.join(dirs.runtime, 'dsh-nonjson.log');
const messengerStdoutPath = path.join(dirs.runtime, 'messenger.stdout.log');
const messengerStderrPath = path.join(dirs.runtime, 'messenger.stderr.log');
const trialResultPath = path.join(dirs.runtime, 'trial-result.json');

const prompt = [
  `你是 squid-relay RL-001 第 1 轮的试验员工（会话别名 ${sessionAlias}）。`,
  '本轮只验证“等信后回到原会话”的最小原型，不执行其他任务。',
  '',
  '步骤：',
  '1. 立即调用工具 mcp__relay__receive，参数为 {}，进入等待。等待期间不要轮询、不要调用其他工具、不要结束对话；如果工具没有出现或调用失败，就如实报告失败，不要假装等待。',
  '2. 该工具返回一封信，信中只有任务号、轮次和材料引用。收到后，按材料引用读取当前试验目录中对应版本的任务单。',
  '3. 严格按任务单要求，把任务单上的新标记原值写入任务单指定的回执文件；不要修改任务单或信封。完成后简短回复“已回传”。',
  '4. 如果等待超时、被取消或没有返回，只如实报告，不要编造标记或回执。',
  '',
  '所有相对路径都相对于当前工作目录（本次试验目录）。',
  '',
].join('\n');

const taskV1 = [
  '# RL-001 第 1 轮 · 临时试验板',
  '',
  `任务号：${taskId}`,
  `轮次：${round}`,
  '当前版本：v1（等待信使出题）',
  '状态：尚未收到通知。本版本不含标记，不可提前回执。',
  '',
  '新版任务单只会由信使在等待开始达到规定时长后写入黑板的下一版本。',
  '',
].join('\n');

await writeFile(promptPath, prompt);
await writeFile(taskV1Path, taskV1);

const maxWaitMs = Math.round((waitSeconds + 300) * 1000);
const toolCallTimeoutMs = maxWaitMs + 60_000;
const overlay = [
  '# Temporary isolated overlay for RL-001 Round 1.',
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
  '    - id: relay-mvp',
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
  `        toolCallTimeoutMs: ${toolCallTimeoutMs}`,
  '        startupTimeoutMs: 30000',
  '        failOnStartupError: true',
  '        reconnect:',
  '          enabled: false',
  '',
].join('\n');
await writeFile(overlayPath, overlay);

const runConfig = {
  mode,
  taskId,
  round,
  sessionAlias,
  requiredWaitSeconds: waitSeconds,
  requiredWaitMs: Math.round(waitSeconds * 1000),
  warmupSeconds,
  client: {
    kind: 'DeepSeek Harness headless (isolated DSH_HOME)',
    dshVersion,
    executable: process.execPath,
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    mcpServerName: 'relay',
    mcpTool: 'mcp__relay__receive',
    reconnectEnabled: false,
  },
  startedAt: new Date().toISOString(),
  startedAtEpoch: Date.now(),
};
await writeFile(
  path.join(dirs.runtime, 'run-config.json'),
  `${JSON.stringify(runConfig, null, 2)}\n`
);
await launchEvent({ event: 'trial_started', mode, waitSeconds, round, taskId });

let messenger = null;
let dsh = null;
let cleanedCredentials = false;
let trialResult = null;
let hardTimeout = null;
let dshSessionId = null;
const dshSessionIds = new Set();
const dshToolCalls = [];
const dshToolResults = [];
let dshExit = null;
let messengerExit = null;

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

  // 1) Start the independent messenger first and wait until it is armed.
  messenger = spawn(
    process.execPath,
    [
      path.join(here, 'messenger.mjs'),
      '--run-dir',
      runDir,
      '--task-id',
      taskId,
      '--round',
      String(round),
      '--wait-seconds',
      String(waitSeconds),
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
  const messengerClosed = new Promise((resolve) => {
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
  await launchEvent({
    event: 'messenger_spawned',
    childPid: messenger.pid,
  });
  const armed = await waitForFile(
    path.join(dirs.runtime, 'messenger-armed.json'),
    10_000
  );
  if (!armed) throw new Error('messenger did not become armed');
  await launchEvent({
    event: 'messenger_armed_observed',
    childPid: messenger.pid,
  });

  // 2) Launch exactly one real DSH client session. The prompt is supplied once
  // on stdin; there are no later prompts, switches, or reconnects in this run.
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
  const dshLaunchedEpoch = Date.now();
  await launchEvent({
    event: 'client_launching',
    executable: electronExecutable,
    dshVersion,
    profile: 'headless',
    isolatedHome: dirs.dshHome,
    mcpServer: 'relay',
    mcpTool: 'mcp__relay__receive',
    launchEpoch: dshLaunchedEpoch,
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
    if (parsed?.type === 'tool_call') dshToolCalls.push(parsed);
    if (parsed?.type === 'tool_result') dshToolResults.push(parsed);
    // The whole assistant text/thinking stream is deliberately not kept.
    // Only lifecycle and tool events are needed for the audit trail.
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

  // Warm the session with an ordinary model turn? No: RL-001's wait must be
  // started by the real session itself. The prompt above is the only task.
  dsh.stdin.end(prompt);

  const hardTimeoutMs = Math.round((waitSeconds + 300) * 1000);
  hardTimeout = setTimeout(async () => {
    await launchEvent({
      event: 'hard_timeout',
      waitedMs: Date.now() - dshLaunchedEpoch,
    });
    await killChild(dsh, 'dsh');
  }, hardTimeoutMs);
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

  // Give the messenger a moment to observe the receipt written before the
  // client exited. Never generate a receipt here. If the client died early,
  // stop the leftover local messenger rather than leaving a process running.
  if (messenger.exitCode === null) {
    const resultReady = await waitForFile(
      path.join(dirs.runtime, 'messenger-result.json'),
      15_000
    );
    if (!resultReady && messenger.exitCode === null) {
      await launchEvent({
        event: 'client_exited_before_messenger_result',
        graceMs: 15000,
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
    messengerResult = JSON.parse(
      await fs.readFile(path.join(dirs.runtime, 'messenger-result.json'), 'utf8')
    );
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  let proxyWaitingState = null;
  try {
    proxyWaitingState = JSON.parse(
      await fs.readFile(path.join(dirs.runtime, 'proxy-waiting.json'), 'utf8')
    );
  } catch {
    // Absent means receive() was never confirmed as waiting.
  }

  trialResult = {
    mode,
    taskId,
    round,
    sessionAlias,
    requiredWaitSeconds: waitSeconds,
    requiredWaitMs: Math.round(waitSeconds * 1000),
    dshVersion,
    dshSessionHash: dshSessionId ? sha256(dshSessionId).slice(0, 16) : null,
    sessionCount: dshSessionIds.size,
    clientExit: dshExit,
    messengerExit,
    messengerResult,
    proxyWaitingState,
    observedToolCallCount: dshToolCalls.length,
    observedToolResultCount: dshToolResults.length,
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
  trialResult = {
    mode,
    taskId,
    round,
    error: String(error?.message ?? error),
    finishedAtEpoch: Date.now(),
    finishedAt: new Date().toISOString(),
  };
  try {
    await writeFile(
      trialResultPath,
      `${JSON.stringify(trialResult, null, 2)}\n`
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
