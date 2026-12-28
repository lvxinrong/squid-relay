#!/usr/bin/env node
// RL-004 real two-employee trial launcher. It prepares two isolated employee
// workspaces, starts the pure program supervisor first, then launches two DSH
// headless sessions concurrently. Each employee has its own DSH_HOME, Proxy,
// blackboard, mailbox and session. No automatic retry or global serial start.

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
async function waitForFile(filePath, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await pathExists(filePath)) return true;
    await sleep(50);
  }
  return false;
}

const args = parseArgs(process.argv.slice(2));
if (!args.root) {
  console.error('--root is required');
  process.exit(2);
}
const root = path.resolve(args.root);
const taskId = args['task-id'] ?? 'RL-004-R1';
const conditionTimeoutSeconds = Number(
  args['condition-timeout-seconds'] ?? 90
);
const clientTimeoutSeconds = Number(args['client-timeout-seconds'] ?? 300);
const maxToolCalls = Number(args['max-tool-calls'] ?? 30);
const maxReceiveCalls = Number(args['max-receive-calls'] ?? 12);
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const clientTimeoutMs = Math.round(clientTimeoutSeconds * 1000);
const maxWaitMs = 120_000;
const supervisorId = 'supervisor-rl004';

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
  entries = await fs.readdir(root);
} catch (error) {
  if (error?.code !== 'ENOENT') throw error;
}
if (entries.length > 0) {
  console.error(`run root is not empty: ${root}`);
  process.exit(2);
}

const rootRuntimeDir = path.join(root, 'runtime');
await fs.mkdir(rootRuntimeDir, { recursive: true, mode: 0o700 });
const launchLog = path.join(rootRuntimeDir, 'launch-events.jsonl');
async function launchEvent(event) {
  const record = {
    ts: new Date().toISOString(),
    epochMs: Date.now(),
    pid: process.pid,
    ...event,
  };
  await fs.appendFile(launchLog, `${JSON.stringify(record)}\n`, 'utf8');
}

const employees = [
  {
    key: 'a',
    alias: 'employee-rl004-a',
    prefix: 'RL-004-A',
    dir: path.join(root, 'employees', 'a'),
  },
  {
    key: 'b',
    alias: 'employee-rl004-b',
    prefix: 'RL-004-B',
    dir: path.join(root, 'employees', 'b'),
  },
];
for (const employee of employees) {
  employee.runtimeDir = path.join(employee.dir, 'runtime');
  employee.blackboardDir = path.join(employee.dir, 'blackboard');
  employee.inboxDir = path.join(employee.dir, 'mailbox', 'inbox');
  employee.outboxDir = path.join(employee.dir, 'mailbox', 'outbox');
  employee.reportsDir = path.join(employee.dir, 'reports');
  employee.dshHome = path.join(employee.dir, 'dsh-home');
  employee.privateDir = path.join(employee.dir, 'private');
  employee.credentialsCopy = path.join(employee.privateDir, '.credentials.yaml');
  employee.overlayPath = path.join(employee.dir, 'dsh-mcp-overlay.yml');
  employee.promptPath = path.join(employee.dir, 'prompt.txt');
  employee.eventsPath = path.join(employee.runtimeDir, 'dsh-events-observed.jsonl');
  employee.stderrPath = path.join(employee.runtimeDir, 'dsh-stderr.log');
  employee.nonJsonPath = path.join(employee.runtimeDir, 'dsh-nonjson.log');
  for (const dir of [
    employee.runtimeDir,
    employee.blackboardDir,
    employee.inboxDir,
    employee.outboxDir,
    employee.reportsDir,
    employee.dshHome,
    employee.privateDir,
  ]) {
    await fs.mkdir(dir, { recursive: true, mode: 0o700 });
  }
  await fs.chmod(employee.privateDir, 0o700);
}

const promptFor = (alias) =>
  [
    `你是 squid-relay RL-004 的试验员工（会话别名 ${alias}）。这是一块只含虚构任务的临时试验板。`,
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

for (const employee of employees) {
  await fs.writeFile(employee.promptPath, promptFor(employee.alias), {
    encoding: 'utf8',
    mode: 0o600,
  });
  const overlay = [
    '# Temporary isolated overlay for RL-004 two-employee trial.',
    '- id: credentials',
    '  disabled: false',
    '  config:',
    `    path: ${JSON.stringify(employee.credentialsCopy)}`,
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
    '    - id: relay-rl004-mvp',
    "      name: '@deepseek-ai/dsh-mcp-client'",
    '      config:',
    '        serverName: relay',
    '        transport: stdio',
    `        command: ${JSON.stringify(process.execPath)}`,
    '        args:',
    `          - ${JSON.stringify(path.join(here, '..', 'rl003', 'proxy.mjs'))}`,
    `        cwd: ${JSON.stringify(employee.dir)}`,
    '        env:',
    `          RELAY_RUN_DIR: ${JSON.stringify(employee.dir)}`,
    `          RELAY_RECIPIENT: ${JSON.stringify(employee.alias)}`,
    `          RELAY_MAX_WAIT_MS: ${JSON.stringify(String(maxWaitMs))}`,
    `          RELAY_MAX_RECEIVE_CALLS: ${JSON.stringify(String(maxReceiveCalls))}`,
    '        toolCallTimeoutMs: 180000',
    '        startupTimeoutMs: 30000',
    '        failOnStartupError: true',
    '        reconnect:',
    '          enabled: false',
    '',
  ].join('\n');
  await fs.writeFile(employee.overlayPath, overlay, 'utf8');
}

const runConfig = {
  mode: 'real-rl004',
  taskId,
  supervisorId,
  employees: employees.map((employee) => ({
    employee: employee.alias,
    employeeKey: employee.key,
    letterPrefix: employee.prefix,
    workspace: path.relative(root, employee.dir),
    supervisor: supervisorId,
  })),
  conditionTimeoutSeconds,
  conditionTimeoutMs,
  clientTimeoutSeconds,
  clientTimeoutMs,
  maxToolCalls,
  maxReceiveCalls,
  maxWaitMs,
  client: {
    kind: 'DeepSeek Harness headless (isolated DSH_HOME per employee)',
    dshVersion,
    provider: 'deepseek-account',
    model: 'deepseek-flash',
    mcpServerName: 'relay',
    mcpTool: 'mcp__relay__receive',
    permissionMode: 'workspace-write',
    approvalPolicy: 'never',
    reconnectEnabled: false,
    initialPromptCountPerEmployee: 1,
    parallelEmployees: 2,
  },
  startedAt: new Date().toISOString(),
  startedAtEpoch: Date.now(),
};
await fs.writeFile(
  path.join(rootRuntimeDir, 'run-config.json'),
  `${JSON.stringify(runConfig, null, 2)}\n`
);
await launchEvent({ event: 'trial_started', taskId, ...runConfig.employees });

let supervisor = null;
let supervisorExit = null;
let cleanedCredentials = false;
const clients = [];
let overallTimeout = null;
try {
  for (const employee of employees) {
    await fs.copyFile(credentialsSource, employee.credentialsCopy);
    await fs.chmod(employee.credentialsCopy, 0o600);
  }

  supervisor = spawn(
    process.execPath,
    [
      path.join(here, 'supervisor.mjs'),
      '--root',
      root,
      '--task-id',
      taskId,
      '--condition-timeout-seconds',
      String(conditionTimeoutSeconds),
    ],
    {
      cwd: root,
      env: { ...process.env },
      stdio: ['ignore', 'pipe', 'pipe'],
    }
  );
  const supervisorOut = createWriteStream(
    path.join(rootRuntimeDir, 'supervisor.stdout.log'),
    { flags: 'a' }
  );
  const supervisorErr = createWriteStream(
    path.join(rootRuntimeDir, 'supervisor.stderr.log'),
    { flags: 'a' }
  );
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
  const ready = await waitForFile(
    path.join(rootRuntimeDir, 'supervisor-ready.json'),
    10_000
  );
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
  await launchEvent({
    event: 'parallel_clients_launching',
    launchEpoch: launchAtEpoch,
    employees: employees.map((employee) => employee.alias),
    maxConcurrentSessions: 2,
  });
  for (const employee of employees) {
    const clientArgs = [
      dshBin,
      '--profile',
      'headless',
      '--patch',
      employee.overlayPath,
      '--json',
      '--permission-mode',
      'workspace-write',
      '--approval-policy',
      'never',
      '-',
    ];
    const env = {
      ...cleanEnvBase,
      DSH_HOME: employee.dshHome,
    };
    const child = spawn(electronExecutable, clientArgs, {
      cwd: employee.dir,
      env,
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    const state = {
      employee,
      child,
      exit: null,
      sessionIds: new Set(),
      sessionId: null,
      toolCallCount: 0,
      toolCallLimitHit: false,
      clientTimeoutHit: false,
      closed: null,
    };
    state.closed = new Promise((resolve) => {
      child.once('close', (code, signal) => {
        state.exit = { code, signal, atEpoch: Date.now() };
        resolve(state.exit);
      });
    });
    child.once('error', (error) => {
      state.exit = {
        code: null,
        signal: null,
        error: String(error?.message ?? error),
        atEpoch: Date.now(),
      };
    });
    clients.push(state);
    await launchEvent({
      event: 'client_spawned',
      employee: employee.alias,
      employeeKey: employee.key,
      childPid: child.pid,
      dshHome: path.relative(root, employee.dshHome),
      supervisorId,
    });
    const stderrStream = createWriteStream(employee.stderrPath, { flags: 'a' });
    child.stderr.on('data', (chunk) => stderrStream.write(chunk));
    const nonJsonStream = createWriteStream(employee.nonJsonPath, { flags: 'a' });
    const rl = readline.createInterface({ input: child.stdout, crlfDelay: Infinity });
    const observedWrite = (line) => {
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
        state.sessionId = String(parsed.sessionId);
        state.sessionIds.add(state.sessionId);
      }
      if (parsed?.type === 'tool_call') {
        state.toolCallCount += 1;
        if (state.toolCallCount > maxToolCalls && !state.toolCallLimitHit) {
          state.toolCallLimitHit = true;
          launchEvent({
            event: 'tool_call_limit_exceeded',
            employee: employee.alias,
            employeeKey: employee.key,
            toolCallCount: state.toolCallCount,
            maxToolCalls,
            atEpoch: observedAtEpoch,
          }).catch(() => {});
          child.kill('SIGTERM');
        }
      }
      if (parsed?.type !== 'text' && parsed?.type !== 'thinking') {
        appendFileSync(
          employee.eventsPath,
          `${JSON.stringify({
            observedAtEpoch,
            observedAt: new Date(observedAtEpoch).toISOString(),
            event: parsed,
          })}\n`,
          'utf8'
        );
      }
    };
    rl.on('line', observedWrite);
    state.rl = rl;
    state.stderrStream = stderrStream;
    state.nonJsonStream = nonJsonStream;
  }
  // Both sessions are now launched concurrently before either is awaited.
  await launchEvent({
    event: 'parallel_clients_spawned',
    childPids: clients.map((item) => ({
      employee: item.employee.alias,
      childPid: item.child.pid,
    })),
  });
  for (const state of clients) {
    state.child.stdin.end(promptFor(state.employee.alias));
  }

  overallTimeout = setTimeout(async () => {
    for (const state of clients) {
      if (state.child.exitCode === null && !state.clientTimeoutHit) {
        state.clientTimeoutHit = true;
        await launchEvent({
          event: 'client_timeout',
          employee: state.employee.alias,
          elapsedMs: Date.now() - launchAtEpoch,
        });
        state.child.kill('SIGTERM');
      }
    }
  }, clientTimeoutMs);
  overallTimeout.unref?.();

  const supervisionFailed = supervisorClosed.then(async (result) => {
    if (result.code !== 0) {
      await launchEvent({
        event: 'supervisor_exited_nonzero',
        exitCode: result.code,
        atEpoch: result.atEpoch,
      });
      for (const state of clients) {
        if (state.child.exitCode === null) {
          await launchEvent({
            event: 'terminating_client_after_supervisor_failure',
            employee: state.employee.alias,
            childPid: state.child.pid,
          });
          state.child.kill('SIGTERM');
        }
      }
    }
    return result;
  });

  await Promise.all(clients.map((state) => state.closed));
  clearTimeout(overallTimeout);
  for (const state of clients) {
    state.rl.close();
    await new Promise((resolve) => state.stderrStream.end(resolve));
    await new Promise((resolve) => state.nonJsonStream.end(resolve));
  }
  await launchEvent({
    event: 'all_clients_closed',
    clients: clients.map((state) => ({
      employee: state.employee.alias,
      exitCode: state.exit?.code ?? null,
      exitSignal: state.exit?.signal ?? null,
      atEpoch: state.exit?.atEpoch ?? null,
      toolCallCount: state.toolCallCount,
      toolCallLimitHit: state.toolCallLimitHit,
      clientTimeoutHit: state.clientTimeoutHit,
    })),
  });

  if (supervisor.exitCode === null) {
    const resultReady = await waitForFile(
      path.join(rootRuntimeDir, 'supervisor-result.json'),
      10_000
    );
    if (!resultReady && supervisor.exitCode === null) {
      await launchEvent({
        event: 'clients_exited_before_supervisor_result',
        graceMs: 10000,
      });
      supervisor.kill('SIGTERM');
    }
  }
  await Promise.race([
    supervisorClosed,
    sleep(10_000).then(() => {
      if (supervisor.exitCode === null) supervisor.kill('SIGTERM');
    }),
  ]);
  await supervisionFailed;
  supervisorOut.end();
  supervisorErr.end();

  const supervisorResult = await (async () => {
    try {
      return JSON.parse(
        await fs.readFile(
          path.join(rootRuntimeDir, 'supervisor-result.json'),
          'utf8'
        )
      );
    } catch (error) {
      if (error?.code === 'ENOENT') return null;
      throw error;
    }
  })();
  const trialResult = {
    mode: 'real-rl004',
    taskId,
    supervisorId,
    dshVersion,
    conditionTimeoutMs,
    clientTimeoutMs,
    maxToolCalls,
    maxReceiveCalls,
    clientCount: clients.length,
    initialPromptCountPerEmployee: 1,
    employees: clients.map((state) => ({
      employee: state.employee.alias,
      employeeKey: state.employee.key,
      workspace: path.relative(root, state.employee.dir),
      childPid: state.child.pid,
      sessionHash: state.sessionId
        ? sha256(state.sessionId).slice(0, 16)
        : null,
      sessionCount: state.sessionIds.size,
      clientExit: state.exit,
      toolCallCount: state.toolCallCount,
      toolCallLimitHit: state.toolCallLimitHit,
      clientTimeoutHit: state.clientTimeoutHit,
    })),
    supervisorExit,
    supervisorResult,
    finishedAtEpoch: Date.now(),
    finishedAt: new Date().toISOString(),
  };
  await fs.writeFile(
    path.join(rootRuntimeDir, 'trial-result.json'),
    `${JSON.stringify(trialResult, null, 2)}\n`
  );
  await launchEvent({ event: 'trial_finished', result: trialResult });
} catch (error) {
  await launchEvent({
    event: 'trial_error',
    name: error?.name ?? 'Error',
    message: String(error?.message ?? error).slice(0, 500),
  }).catch(() => {});
  for (const state of clients) {
    if (state.child.exitCode === null) state.child.kill('SIGTERM');
  }
  if (supervisor && supervisor.exitCode === null) supervisor.kill('SIGTERM');
  await fs
    .writeFile(
      path.join(rootRuntimeDir, 'trial-result.json'),
      `${JSON.stringify(
        {
          mode: 'real-rl004',
          taskId,
          error: String(error?.message ?? error),
          finishedAtEpoch: Date.now(),
        },
        null,
        2
      )}\n`
    )
    .catch(() => {});
  process.exitCode = 1;
} finally {
  if (overallTimeout) clearTimeout(overallTimeout);
  if (!cleanedCredentials) {
    for (const employee of employees) {
      await fs.rm(employee.privateDir, { recursive: true, force: true });
    }
    cleanedCredentials = true;
    await launchEvent({ event: 'credentials_copies_removed' }).catch(() => {});
  }
}
