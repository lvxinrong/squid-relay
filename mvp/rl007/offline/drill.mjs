#!/usr/bin/env node
// RL-007 offline drills: real local Proxy + a deterministic simulated MCP
// employee + the real study.mjs CLI. No DSH, no model, no credentials.
//
// Every session is created with simulation:true, in an offline directory.
// The harness never starts the real controller and never touches the real
// trial board.

import { existsSync, readdirSync, readFileSync, writeFileSync, mkdirSync, openSync, closeSync } from 'node:fs';
import { promises as fs } from 'node:fs';
import { spawn, spawnSync, execFileSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { initSession, readSession, readJsonIf, readProxyState, sha256, writeJson } from '../store.mjs';
import { STUDY_RECIPIENT } from '../config.mjs';
import { savePilotLetter } from '../../rl006/messenger.mjs';
import { readDecisionRecords, deriveLedger } from '../decisions.mjs';
import { initialPrompt, initialPromptMeta } from '../protocol.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const mvpRoot = path.resolve(here, '..', '..');
const repoRoot = path.resolve(mvpRoot, '..');
const studyPath = path.resolve(here, '..', 'study.mjs');
const fakePath = path.join(here, 'fake-employee.mjs');
const proxyPath = path.resolve(mvpRoot, 'rl003', 'proxy.mjs');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const iso = (ms = Date.now()) => new Date(ms).toISOString();
const proxyCommandNeedle = proxyPath;

const rootArgIndex = process.argv.indexOf('--root');
if (rootArgIndex < 0 || !process.argv[rootArgIndex + 1]) {
  console.error('usage: node rl007/offline/drill.mjs --root <NEW_OFFLINE_DIR>');
  process.exit(2);
}
const root = path.resolve(process.argv[rootArgIndex + 1]);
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

function readJsonSync(file) {
  return JSON.parse(readFileSync(file, 'utf8'));
}
function readJsonlSync(file) {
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
function writeText(file, text) {
  mkdirSync(path.dirname(file), { recursive: true });
  writeFileSync(file, text, 'utf8');
}
function commandOf(pid) {
  try {
    return execFileSync('ps', ['-ww', '-p', String(pid), '-o', 'command='], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
    }).trim();
  } catch {
    return null;
  }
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
function check(checks, name, condition, detail = null) {
  const ok = Boolean(condition);
  checks.push({ name, ok, detail });
  if (!ok) {
    throw new Error(`check failed: ${name}${detail ? ` :: ${detail}` : ''}`);
  }
  process.stdout.write(`  ok  ${name}\n`);
}
async function waitFor(read, predicate, timeoutMs, label) {
  const until = Date.now() + timeoutMs;
  let last = null;
  while (Date.now() < until) {
    last = await read();
    if (predicate(last)) return last;
    await sleep(50);
  }
  throw new Error(`timeout waiting for ${label}; last=${JSON.stringify(last)?.slice(0, 500)}`);
}

const scenarioRoot = (name) => path.join(root, name);
function makePaths(name) {
  const dir = scenarioRoot(name);
  const board = path.join(dir, 'board');
  const live = path.join(dir, 'live');
  return {
    name,
    dir,
    board,
    live,
    decisions: path.join(dir, 'decisions'),
    runtime: path.join(dir, 'runtime'),
    proxyRuntime: path.join(live, 'proxy-runtime'),
    fakeLog: path.join(dir, 'fake-employee.jsonl'),
    fakeStderr: path.join(dir, 'fake-employee.stderr.log'),
    commandsFile: path.join(dir, 'commands.jsonl'),
    resultFile: path.join(dir, 'result.json'),
    stateFile: path.join(live, 'session-state.json'),
    configFile: path.join(live, 'session-config.json'),
    waitingFile: path.join(live, 'proxy-runtime', 'proxy-waiting.json'),
    proxyStateFile: path.join(live, 'proxy-runtime', 'proxy-state.json'),
    proxyEventsFile: path.join(live, 'proxy-runtime', 'proxy-events.jsonl'),
    bindingFile: path.join(live, 'proxy-runtime', 'task-bindings.json'),
  };
}

async function initOfflineSession(ctx, limits) {
  for (const rel of ['materials', 'reports', 'reviews', 'evidence', 'inbox', 'outbox']) {
    await fs.mkdir(path.join(ctx.paths.board, rel), { recursive: true });
  }
  writeText(
    path.join(ctx.paths.board, 'OFFLINE-SIMULATION.md'),
    '# 离线演练区（不是真实试用板）\n\n' +
      '本目录由 `rl007/offline/drill.mjs` 创建，员工是确定性模拟 MCP 客户端，' +
      '没有真实 DSH 或模型参与。这里的各级“上级”判断均由离线模拟脚本发出，标记为“离线模拟上级（非老墨）”。\n'
  );
  const { config } = await initSession({
    simulate: true,
    simulation: true,
    liveDir: ctx.paths.live,
    board: ctx.paths.board,
    decisionsDir: ctx.paths.decisions,
    runtimeEvidenceDir: ctx.paths.runtime,
    taskId: ctx.taskId,
    limits,
    credentialsSource: path.join(ctx.paths.dir, 'offline-no-credentials'),
  });
  if (config.simulation !== true) throw new Error('offline session was not marked simulation');
  if (config.dsh?.executable !== null) {
    throw new Error('offline session unexpectedly resolved a real DSH executable');
  }
  const state = readJsonSync(ctx.paths.stateFile);
  state.phase = 'running';
  state.offlineHarness = true;
  state.offlineOnly = true;
  state.offlineNote =
    '离线演练由 harness 置为 running；没有控制器、没有 DSH、没有倒计时。结束阶段由 harness 记录，不用于真实入口。';
  writeFileSync(ctx.paths.stateFile, `${JSON.stringify(state, null, 2)}\n`, 'utf8');
  ctx.started = true;
}

function writeMaterial(ctx, relative, title, body, extra = '') {
  writeText(
    path.join(ctx.paths.board, relative),
    [
      `# ${title}`,
      '',
      '> 离线演练材料，不是 RL-007 工程任务单，也不是真实 DSH 员工的任务来源。',
      '',
      body,
      '',
      extra,
      '',
    ].join('\n')
  );
}

function waitForWaiting(ctx, predicate = () => true, timeoutMs = 8000) {
  return waitFor(
    async () => {
      if (ctx.fake && ctx.fake.child.exitCode !== null) {
        throw new Error(
          `fake employee exited early code=${ctx.fake.child.exitCode}; ` +
            `stderr=${readFileSyncSafe(ctx.paths.fakeStderr)}`
        );
      }
      try {
        return readJsonSync(ctx.paths.waitingFile);
      } catch {
        return null;
      }
    },
    (waiting) => waiting && waiting.state === 'waiting' && waiting.receiveIndex >= 1 && predicate(waiting),
    timeoutMs,
    'Proxy receive waiting'
  );
}
function readFileSyncSafe(file, limit = 2000) {
  try {
    return readFileSync(file, 'utf8').slice(-limit);
  } catch {
    return '';
  }
}

async function startFake(ctx, options = {}) {
  const mode = options.mode ?? 'normal';
  const args = [
    fakePath,
    '--live',
    ctx.paths.live,
    '--board',
    ctx.paths.board,
    '--runtime',
    ctx.paths.proxyRuntime,
    '--recipient',
    STUDY_RECIPIENT,
    '--task-id',
    ctx.taskId,
    '--mode',
    mode,
    '--log',
    ctx.paths.fakeLog,
    '--max-wait-ms',
    String(ctx.limits.receiveWaitSeconds * 1000),
    '--max-receive-calls',
    String(ctx.limits.maxReceiveCalls),
  ];
  if (options.delayMs) args.push('--delay-ms', String(options.delayMs));
  const stderrFd = openSync(ctx.paths.fakeStderr, 'a');
  let child;
  try {
    child = spawn(process.execPath, args, {
      cwd: repoRoot,
      env: childEnv,
      stdio: ['ignore', 'ignore', stderrFd],
    });
  } finally {
    closeSync(stderrFd);
  }
  const exitPromise = new Promise((resolve) => {
    child.once('exit', (code, signal) => resolve({ code, signal, atEpoch: Date.now() }));
  });
  // Attach a no-op rejection handler in case cleanup never awaits the promise.
  ctx.fake = { child, exitPromise, args };
  return waitForWaiting(ctx, () => true, 10000);
}

async function stopFake(ctx) {
  const fake = ctx.fake;
  let proxyPid = null;
  try {
    proxyPid = readJsonSync(ctx.paths.waitingFile).pid ?? null;
  } catch {
    proxyPid = null;
  }
  let fakeExit = null;
  if (fake && fake.child.exitCode === null && fake.child.signalCode === null) {
    fake.child.kill('SIGTERM');
    fakeExit = await Promise.race([fake.exitPromise, sleep(2000).then(() => null)]);
    if (fake.child.exitCode === null && fake.child.signalCode === null) {
      fake.child.kill('SIGKILL');
      fakeExit = await Promise.race([fake.exitPromise, sleep(1500).then(() => null)]);
    }
  } else if (fake) {
    fakeExit = { code: fake.child.exitCode, signal: fake.child.signalCode, alreadyExited: true };
  }
  let proxyCleaned = null;
  if (proxyPid && alive(proxyPid)) {
    const command = commandOf(proxyPid);
    if (command && command.includes(proxyCommandNeedle)) {
      try {
        process.kill(proxyPid, 'SIGTERM');
      } catch {
        // It may have exited.
      }
      const until = Date.now() + 3000;
      while (alive(proxyPid) && Date.now() < until) await sleep(50);
      if (alive(proxyPid)) {
        try {
          process.kill(proxyPid, 'SIGKILL');
        } catch {
          // Ignore.
        }
      }
      proxyCleaned = { pid: proxyPid, verifiedCommand: true, aliveAfter: alive(proxyPid) };
    } else {
      proxyCleaned = { pid: proxyPid, verifiedCommand: false, aliveAfter: alive(proxyPid) };
    }
  }
  ctx.cleanup = { fakeExit, proxyCleaned };
  return ctx.cleanup;
}

async function finishOffline(ctx, phase, reason) {
  const state = readJsonSync(ctx.paths.stateFile);
  state.phase = phase;
  state.endReason = reason;
  state.endedAtEpoch = Date.now();
  state.offlineHarnessEnd = true;
  state.offlineHarness = true;
  state.statusNote =
    '离线演练结束标记由 harness 写入；没有真实控制器、DSH 或验收。正式结论不在此。';
  writeFileSync(ctx.paths.stateFile, `${JSON.stringify(state, null, 2)}\n`, 'utf8');
}

async function runStudy(ctx, args, timeoutMs = 45000) {
  const fullArgs = [...args, '--live', ctx.paths.live];
  const result = spawnSync(process.execPath, [studyPath, ...fullArgs], {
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
  const record = {
    at: iso(),
    argv: ['node', studyPath, ...fullArgs],
    exitCode: result.status,
    signal: result.signal,
    stdout: result.stdout,
    stderr: result.stderr,
    timedOut: result.error?.code === 'ETIMEDOUT',
  };
  ctx.commands.push(record);
  if (result.error) {
    throw new Error(`study command failed to run: ${result.error.message}`);
  }
  return { code: result.status, stdout: result.stdout, stderr: result.stderr, json, record };
}

function saveCommands(ctx) {
  writeFileSync(
    ctx.paths.commandsFile,
    `${ctx.commands.map((item) => JSON.stringify(item)).join('\n')}\n`,
    'utf8'
  );
}
async function decisions(ctx) {
  const session = await readSession(ctx.paths.live);
  return readDecisionRecords(session);
}
async function proxyState(ctx) {
  return readJsonIf(ctx.paths.proxyStateFile, { consumedLetterIds: [], receiveCount: 0 });
}
function saveResult(ctx, checks, failure) {
  const result = {
    name: ctx.paths.name,
    taskId: ctx.taskId,
    offlineOnly: true,
    realDshStarted: false,
    checks,
    passed: checks.every((item) => item.ok) && !failure,
    failure: failure ? String(failure.message ?? failure) : null,
    cleanup: ctx.cleanup ?? null,
    paths: {
      board: ctx.paths.board,
      live: ctx.paths.live,
      decisions: ctx.paths.decisions,
      runtime: ctx.paths.runtime,
      fakeLog: ctx.paths.fakeLog,
      commands: ctx.paths.commandsFile,
    },
    decisions: ctx.finalDecisions ?? null,
    proxy: ctx.finalProxy ?? null,
  };
  writeFileSync(ctx.paths.resultFile, `${JSON.stringify(result, null, 2)}\n`, 'utf8');
  return result;
}

function createContext(name, limits) {
  return {
    paths: makePaths(name),
    taskId: `RL-007-OFFLINE-${name.slice(0, 2)}`,
    limits,
    checks: [],
    commands: [],
    fake: null,
    cleanup: null,
    finalDecisions: null,
    finalProxy: null,
    started: false,
  };
}

const commonLimits = {
  sessionSeconds: 600,
  receiveWaitSeconds: 600,
  maxToolCalls: 60,
  maxReceiveCalls: 15,
  waitReceiptSeconds: 3,
};

async function waitForFakeExit(ctx, timeoutMs = 8000) {
  const exit = await Promise.race([
    ctx.fake.exitPromise,
    sleep(timeoutMs).then(() => null),
  ]);
  if (!exit) throw new Error('fake employee did not exit after finish');
  return exit;
}
function finalDecisionFacts(ctx, records) {
  return {
    actions: records.map((record) => ({
      sequence: record.sequence,
      signalId: record.signalId,
      action: record.action,
      acceptance: record.acceptance,
      decider: record.decider?.label,
    })),
  };
}
async function snapshotEnd(ctx, records) {
  const ledger = deriveLedger(records);
  ctx.finalDecisions = {
    ...finalDecisionFacts(ctx, records),
    ledger: {
      accepted: ledger.accepted,
      held: ledger.held,
      terminal: ledger.terminal?.action ?? null,
    },
    simulation: records.every((record) => record.simulation === true),
  };
  ctx.finalProxy = await proxyState(ctx);
}

// --------------------------------------------------------------------------
// Scenario 1: initial draft directly passes; then replay/conflict/old decision
// --------------------------------------------------------------------------
async function scenarioDirectPass() {
  const ctx = createContext('01-direct-finish', commonLimits);
  let failure = null;
  try {
    await initOfflineSession(ctx, commonLimits);
    const f = ctx.paths.board;
    writeMaterial(
      ctx,
      'materials/offline-task.md',
      '离线模拟任务 · 初稿直接通过分支',
      '请模拟员工写一份两段式说明：一段写“离线通道验证”，一段引用下面这条本地证据。不要自行验收或进入下一轮。\n\n' +
        '本地证据：`OFFLINE-E-1`。',
      '> 模拟上级只在本场景末才会写下是否需要返工；本材料不预告轮数。'
    );
    writeMaterial(
      ctx,
      'reviews/final-r1.md',
      '离线模拟上级收工材料 · 第 1 轮',
      '本模拟上级在看过 report-001.md、receipt-001.json 与引用后，记录本轮收工。请核对 finish 信后按协议写 close-ack。',
      '> 这是离线演练决定；不是老墨的真实验收。'
    );
    const initialWaiting = await startFake(ctx);
    check(ctx.checks, '开始时 Proxy 已进入 receive 等待', initialWaiting.state === 'waiting');
    const status0 = await runStudy(ctx, ['status', '--json']);
    check(ctx.checks, '初始 status 只读可读', status0.code === 0 && status0.json?.readOnly !== false);
    check(ctx.checks, '离线会话不含真实 DSH', status0.json?.simulation === true && status0.json?.dshVersion === null);

    const dispatch = await runStudy(ctx, [
      'dispatch',
      '--material',
      'materials/offline-task.md',
      '--reason',
      '离线模拟上级：初始派工',
      '--evidence',
      'materials/offline-task.md',
    ]);
    check(ctx.checks, 'dispatch 退出码 0', dispatch.code === 0, `code=${dispatch.code}`);
    check(ctx.checks, 'dispatch 已保存工作信', dispatch.json?.applied === true && dispatch.json?.letterId === 'RL-007-L001');
    check(ctx.checks, 'dispatch 决定人是离线模拟上级', dispatch.json?.decider?.label === '离线模拟上级（非老墨）');
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) =>
        events.some(
          (entry) =>
            entry.event === 'bindings_reloaded' &&
            entry.callId === initialWaiting.callId &&
            entry.tasks?.[0]?.workRounds?.includes(1)
        ),
      3000,
      'bindings_reloaded for in-flight initial receive'
    );
    check(ctx.checks, '员工已在长等时，新增第 1 轮绑定被 Proxy 在途重读', true);

    const wait1 = await runStudy(ctx, ['wait', '--round', '1', '--timeout-seconds', '15']);
    check(ctx.checks, 'wait 第 1 轮退出码 0', wait1.code === 0, `code=${wait1.code}`);
    check(ctx.checks, 'wait 返回报告+回执完整一致', wait1.json?.status === 'delivery_complete' && wait1.json?.delivery?.valid === true);
    check(ctx.checks, '等待不替老墨/上级作决定', wait1.json?.decisionMade === false);
    const afterReceiptWaiting = await waitForWaiting(ctx, () => true);
    check(ctx.checks, '交付后员工继续调用 receive', afterReceiptWaiting.receiveIndex > initialWaiting.receiveIndex);

    const report1 = readFileSync(path.join(f, 'reports', 'report-001.md'), 'utf8');
    check(ctx.checks, '第 1 版报告包含离线标记', report1.includes('离线模拟员工报告') && report1.includes('OFFLINE-SIMULATION'));
    check(ctx.checks, '第 1 版回执字段对应本轮', readJsonSync(path.join(f, 'outbox', 'receipt-001.json')).letterId === 'RL-007-L001');

    const show = await runStudy(ctx, ['show', '--path', 'reports/report-001.md']);
    check(ctx.checks, 'show 可读原文', show.code === 0 && show.stdout.includes('离线模拟员工报告'));
    const decisionsBefore = (await decisions(ctx)).length;

    const badEvidence = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：初稿直接收工',
      '--reason',
      '离线模拟：证据引用测试',
      '--evidence',
      'evidence/does-not-exist.md',
    ]);
    check(ctx.checks, '错误引用被拒绝', badEvidence.code === 1 && badEvidence.json?.error?.code === 'evidence_not_found', `code=${badEvidence.json?.error?.code}`);
    check(ctx.checks, '错误引用未生成新决定或新信', (await decisions(ctx)).length === decisionsBefore);
    const missingMaterial = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/does-not-exist.md',
      '--decision',
      '离线模拟：错误材料路径的收工尝试',
      '--reason',
      '离线模拟：检查缺失材料也拒绝并留痕',
      '--evidence',
      'reports/report-001.md',
    ]);
    check(
      ctx.checks,
      '缺失的审阅材料被拒绝并返回值',
      missingMaterial.code === 1 && missingMaterial.json?.error?.code === 'material_not_found',
      `code=${missingMaterial.json?.error?.code}`
    );
    check(ctx.checks, '缺失材料尝试没有生成新决定或新信', (await decisions(ctx)).length === decisionsBefore);

    const finish = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：初稿直接收工',
      '--reason',
      '离线模拟：核对报告、回执与引用后明确收工',
      '--evidence',
      'reports/report-001.md',
      '--evidence',
      'outbox/receipt-001.json',
    ]);
    check(ctx.checks, 'finish 显式收工成功', finish.code === 0 && finish.json?.acceptance === 'accepted');
    check(ctx.checks, 'finish 记录被审轮次和版本', finish.json?.round === 1 && finish.json?.reviewedVersion?.complete === true);
    check(ctx.checks, 'finish 决定人为离线模拟上级', finish.json?.decider?.label === '离线模拟上级（非老墨）');
    const finishSignal = finish.json.signalId;
    await waitFor(
      async () => existsSync(ctx.paths.waitingFile) && readJsonSync(ctx.paths.waitingFile),
      (waiting) => waiting?.state === 'returned' && waiting?.kind === 'finish',
      3000,
      'finish returned to fake employee'
    );
    await waitFor(
      async () => {
        try {
          return readJsonSync(path.join(f, 'outbox', 'close-ack.json'));
        } catch {
          return null;
        }
      },
      (ack) => Boolean(ack),
      4000,
      'close-ack'
    );
    const fakeExit = await waitForFakeExit(ctx);
    check(ctx.checks, '模拟员工收到 finish 后退出', fakeExit.code === 0);
    const closeAck = readJsonSync(path.join(f, 'outbox', 'close-ack.json'));
    check(
      ctx.checks,
      '收工确认字段与 finish 信一致',
      closeAck.taskId === ctx.taskId &&
        closeAck.round === 1 &&
        closeAck.letterId === 'RL-007-L002' &&
        closeAck.decision === '离线模拟：初稿直接收工' &&
        closeAck.sessionAlias === STUDY_RECIPIENT
    );
    const proxyFinished = await waitFor(
      async () => proxyState(ctx),
      (state) => state.finished === true && state.consumedLetterIds?.length === 2,
      3000,
      'proxy finished'
    );
    check(ctx.checks, 'Proxy 只消费两封信（工作+收工）', proxyFinished.consumedLetterIds.length === 2);
    const records = await decisions(ctx);
    const ledger = deriveLedger(records);
    check(ctx.checks, '只有一次收工决定', ledger.accepted === true && ledger.revisionCount === 0);
    check(ctx.checks, 'finish 信只被消费一次', proxyEventsConsumed(ctx, 'RL-007-L002') === 1);
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) =>
        events.some(
          (entry) =>
            entry.event === 'bindings_reloaded' &&
            entry.callId === afterReceiptWaiting.callId &&
            entry.tasks?.[0]?.finishRound === 1
        ),
      3000,
      'finish binding reload in the waiting receive'
    );
    check(ctx.checks, '员工长时间等信时，收工绑定也被 Proxy 在途重读', true);

    const replay = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：初稿直接收工',
      '--reason',
      '离线模拟：核对报告、回执与引用后明确收工',
      '--evidence',
      'reports/report-001.md',
      '--evidence',
      'outbox/receipt-001.json',
      '--signal-id',
      finishSignal,
    ]);
    check(ctx.checks, '旧决定的同参重放被识别为重复', replay.code === 0 && replay.json?.duplicate === true && replay.json?.applied === false);
    check(ctx.checks, '重放没有新增决定记录', (await decisions(ctx)).length === records.length);
    check(ctx.checks, '重放没有新增投信', proxyEventsConsumed(ctx, 'RL-007-L002') === 1);
    const conflict = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：与前次不同的决定',
      '--reason',
      '离线模拟：检查同一信号不同内容',
      '--evidence',
      'reports/report-001.md',
      '--signal-id',
      finishSignal,
    ]);
    check(ctx.checks, '同一信号不同内容被拒绝', conflict.code === 1 && conflict.json?.error?.code === 'signal_conflict');
    const oldRoundAfterFinish = await runStudy(ctx, [
      'revise',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--reason',
      '离线模拟：检查收工后的相反决定',
      '--evidence',
      'reports/report-001.md',
    ]);
    check(
      ctx.checks,
      '同轮相反决定（收工后修订）被拒绝并留痕',
      oldRoundAfterFinish.code === 1 && oldRoundAfterFinish.json?.error?.code === 'session_terminal'
    );
    const rejections = readJsonlSync(path.join(ctx.paths.decisions, 'rejections.jsonl'));
    check(ctx.checks, '拒绝与重放均写入 rejections 日志', rejections.some((item) => item.code === 'evidence_not_found') && rejections.some((item) => item.code === 'material_not_found') && rejections.some((item) => item.code === 'signal_conflict') && rejections.some((item) => item.code === 'session_terminal'));
    await snapshotEnd(ctx, records);
    check(ctx.checks, '决定和 Messenger 发送者均为离线模拟上级', (await decisions(ctx)).every((record) => record.decider?.label === '离线模拟上级（非老墨）') && readJsonlSync(path.join(f, 'messenger-log.jsonl')).every((entry) => entry.sender === '离线模拟上级（非老墨）'));
    ctx.endPhase = 'ended';
    ctx.endReason = 'offline-simulation-direct-finish';
  } catch (error) {
    failure = error;
  } finally {
    await stopFake(ctx);
    if (ctx.endPhase) await finishOffline(ctx, ctx.endPhase, ctx.endReason);
    saveCommands(ctx);
    ctx.result = saveResult(ctx, ctx.checks, failure);
  }
  return ctx.result;
}

function proxyEventsConsumed(ctx, letterId) {
  return readJsonlSync(ctx.paths.proxyEventsFile).filter(
    (entry) => entry.event === 'letter_consumed' && entry.envelope?.letterId === letterId
  ).length;
}

// --------------------------------------------------------------------------
// Scenario 2: specific revision then acceptance
// --------------------------------------------------------------------------
async function scenarioRevisePass() {
  const ctx = createContext('02-revise-then-finish', commonLimits);
  let failure = null;
  try {
    await initOfflineSession(ctx, commonLimits);
    const f = ctx.paths.board;
    writeMaterial(
      ctx,
      'materials/offline-task.md',
      '离线模拟任务 · 具体返工后通过分支',
      '请模拟员工写一份短说明，其中必须包含本材料给出的“离线证据 E-2”。不要自行进入下一轮。\n\n' +
        '离线证据 E-2：本地演练素材中记录了两条事实：①一位模拟员工保持一次等信；②信使、Proxy 与决定日志可分别重开。',
      '> 本材料不告诉员工要改几轮。'
    );
    writeMaterial(
      ctx,
      'reviews/review-r1.md',
      '离线模拟上级的具体返工评语 · 第 1 轮',
      '第 1 版只写了通道概述，缺少“离线证据 E-2”的具体引用。\n\n' +
        '请只做这一处具体修订：保留第 1 版，另写第 2 版，并在第 2 版新增小节 `## 具体修订 E-2`，' +
        '在该小节引用 materials/offline-task.md 中的“离线证据 E-2”。',
      '> 这是离线演练中的具体返工要求；不是老墨的真实判断。写完并核验第 2 版后才决定是否收工。'
    );
    writeMaterial(
      ctx,
      'reviews/final-r2.md',
      '离线模拟上级收工材料 · 第 2 轮',
      '离线模拟上级收到第 2 版并核对具体修订后，记录本次离线收工。请按协议写 close-ack。',
      '> 离线演练决定；不是老墨的真实验收。'
    );
    const initialWaiting = await startFake(ctx);
    check(ctx.checks, '开始时 Proxy 已进入 receive 等待', initialWaiting.receiveIndex === 1);
    const dispatch = await runStudy(ctx, [
      'dispatch',
      '--material',
      'materials/offline-task.md',
      '--reason',
      '离线模拟上级：初始派工',
      '--evidence',
      'materials/offline-task.md',
    ]);
    check(ctx.checks, '第 1 轮派工成功', dispatch.code === 0 && dispatch.json?.applied === true);
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) => events.some((entry) => entry.event === 'bindings_reloaded' && entry.callId === initialWaiting.callId),
      3000,
      'first dispatch in-flight binding reload'
    );
    const wait1 = await runStudy(ctx, ['wait', '--round', '1', '--timeout-seconds', '15']);
    check(ctx.checks, '第 1 轮报告与回执完整', wait1.code === 0 && wait1.json?.delivery?.valid === true);
    const waitingAfterRound1 = await waitForWaiting(ctx, () => true);
    check(ctx.checks, '第 1 轮交付后员工继续等信', waitingAfterRound1.receiveIndex > initialWaiting.receiveIndex);
    const report1 = readFileSync(path.join(f, 'reports', 'report-001.md'), 'utf8');
    check(ctx.checks, '第 1 版未含具体返工后的新小节', !report1.includes('## 具体修订 E-2'));

    // Board-only edit probe: no inbox change, no new binding, no new work.
    writeText(
      path.join(f, 'board-note.md'),
      '# 只改板面探针\n\n离线演练：在员工已进入 receive 等待后，仅修改这个非信件、非绑定文件。\n'
    );
    const inboxBefore = readdirSync(path.join(f, 'inbox')).sort();
    const reportsBefore = readdirSync(path.join(f, 'reports')).sort();
    const recordsBeforeProbe = (await decisions(ctx)).length;
    await sleep(2500);
    const waitingAfterProbe = readJsonSync(ctx.paths.waitingFile);
    check(
      ctx.checks,
      '只改板面没有触发新信或新工作',
      waitingAfterProbe.state === 'waiting' &&
        waitingAfterProbe.callId === waitingAfterRound1.callId &&
        waitingAfterProbe.receiveIndex === waitingAfterRound1.receiveIndex &&
        JSON.stringify(readdirSync(path.join(f, 'inbox')).sort()) === JSON.stringify(inboxBefore) &&
        JSON.stringify(readdirSync(path.join(f, 'reports')).sort()) === JSON.stringify(reportsBefore) &&
        (await decisions(ctx)).length === recordsBeforeProbe
    );
    check(ctx.checks, '探针修改只在板面留下文件', existsSync(path.join(f, 'board-note.md')));

    const revise = await runStudy(ctx, [
      'revise',
      '--round',
      '1',
      '--material',
      'reviews/review-r1.md',
      '--reason',
      '离线模拟：第 1 版缺少具体证据 E-2 的引用，发下一轮修订',
      '--evidence',
      'reports/report-001.md',
      '--evidence',
      'outbox/receipt-001.json',
    ]);
    check(ctx.checks, 'revise 成功开启第 2 轮', revise.code === 0 && revise.json?.applied === true && revise.json?.nextRound === 2 && revise.json?.outgoingRound === 2);
    check(ctx.checks, 'revise 评审的是第 1 轮版本', revise.json?.round === 1);
    const reviseSignal = revise.json.signalId;
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) =>
        events.some(
          (entry) =>
            entry.event === 'bindings_reloaded' &&
            entry.callId === waitingAfterProbe.callId &&
            entry.tasks?.[0]?.workRounds?.includes(2)
        ),
      3000,
      'revision binding reload in the waiting call'
    );
    await waitFor(
      async () => {
        try {
          return readJsonSync(ctx.paths.waitingFile);
        } catch {
          return null;
        }
      },
      (waiting) => waiting?.state === 'waiting' && waiting?.receiveIndex > waitingAfterProbe.receiveIndex,
      4000,
      'employee re-entered receive after revision'
    );
    const wait2 = await runStudy(ctx, ['wait', '--round', '2', '--timeout-seconds', '15']);
    check(ctx.checks, '第 2 轮报告与回执完整', wait2.code === 0 && wait2.json?.delivery?.valid === true);
    const waitingAfterRound2 = await waitForWaiting(ctx, () => true);
    check(ctx.checks, '第 2 轮交付后员工继续等信', waitingAfterRound2.receiveIndex > waitingAfterProbe.receiveIndex);
    const report2 = readFileSync(path.join(f, 'reports', 'report-002.md'), 'utf8');
    check(ctx.checks, '第 2 版含评语要求的特定新小节', report2.includes('## 具体修订 E-2') && report2.includes('离线证据 E-2'));
    check(ctx.checks, '第 1 版报告原文保留', report1 === readFileSync(path.join(f, 'reports', 'report-001.md'), 'utf8'));
    check(ctx.checks, '第 2 轮回执指向 review-r1.md', readJsonSync(path.join(f, 'outbox', 'receipt-002.json')).material === 'reviews/review-r1.md');

    const staleFinish = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r2.md',
      '--decision',
      '离线模拟：对旧轮的收工尝试',
      '--reason',
      '离线模拟：检查返工后旧轮决定',
      '--evidence',
      'reports/report-001.md',
    ]);
    check(
      ctx.checks,
      '已发修订后对同一旧轮收工被拒绝',
      staleFinish.code === 1 && staleFinish.json?.error?.code === 'round_is_not_current'
    );
    check(
      ctx.checks,
      '旧轮收工被拒后没有新增第三封信或验收',
      readdirSync(path.join(f, 'inbox')).length === 2 &&
        (await decisions(ctx)).length === 2 &&
        !existsSync(path.join(f, 'inbox', 'letter-RL-007-L003.json'))
    );

    const replayRevise = await runStudy(ctx, [
      'revise',
      '--round',
      '1',
      '--material',
      'reviews/review-r1.md',
      '--reason',
      '离线模拟：第 1 版缺少具体证据 E-2 的引用，发下一轮修订',
      '--evidence',
      'reports/report-001.md',
      '--evidence',
      'outbox/receipt-001.json',
      '--signal-id',
      reviseSignal,
    ]);
    check(ctx.checks, '旧修订决定重放不重复生效', replayRevise.code === 0 && replayRevise.json?.duplicate === true && replayRevise.json?.applied === false);
    check(ctx.checks, '重放修订没有发出第三轮', (await decisions(ctx)).filter((record) => record.action === 'revise').length === 1);

    const finish = await runStudy(ctx, [
      'finish',
      '--round',
      '2',
      '--material',
      'reviews/final-r2.md',
      '--decision',
      '离线模拟：具体返工后的第 2 版收工',
      '--reason',
      '离线模拟：第 2 版已引用证据 E-2，核对报告与回执后收工',
      '--evidence',
      'reports/report-002.md',
      '--evidence',
      'outbox/receipt-002.json',
    ]);
    check(ctx.checks, '第 2 轮明确收工', finish.code === 0 && finish.json?.acceptance === 'accepted' && finish.json?.round === 2);
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) =>
        events.some(
          (entry) =>
            entry.event === 'bindings_reloaded' &&
            entry.callId === waitingAfterRound2.callId &&
            entry.tasks?.[0]?.finishRound === 2
        ),
      3000,
      'finish binding reload after revision'
    );
    check(ctx.checks, '修订后的收工绑定同样在等待调用内被重读', true);
    await waitFor(
      async () => existsSync(ctx.paths.waitingFile) && readJsonSync(ctx.paths.waitingFile),
      (waiting) => waiting?.state === 'returned' && waiting?.kind === 'finish',
      3000,
      'finish returned after revision'
    );
    await waitFor(
      async () => {
        try {
          return readJsonSync(path.join(f, 'outbox', 'close-ack.json'));
        } catch {
          return null;
        }
      },
      Boolean,
      4000,
      'close-ack after revision'
    );
    const fakeExit = await waitForFakeExit(ctx);
    check(ctx.checks, '模拟员工在修订+收工后退出', fakeExit.code === 0);
    const records = await decisions(ctx);
    const ledger = deriveLedger(records);
    check(ctx.checks, '恰有一次修订与一次收工', ledger.revisionCount === 1 && ledger.accepted === true);
    check(ctx.checks, '三封信各消费一次', proxyEventsConsumed(ctx, 'RL-007-L001') === 1 && proxyEventsConsumed(ctx, 'RL-007-L002') === 1 && proxyEventsConsumed(ctx, 'RL-007-L003') === 1);
    await snapshotEnd(ctx, records);
    const rejections = readJsonlSync(path.join(ctx.paths.decisions, 'rejections.jsonl'));
    check(ctx.checks, '旧轮收工拒绝已留痕', rejections.some((item) => item.code === 'round_is_not_current'));
    check(ctx.checks, '没有自动推进到第 3 轮', records.filter((record) => record.action === 'dispatch' || record.action === 'revise').length === 2);
    ctx.endPhase = 'ended';
    ctx.endReason = 'offline-simulation-revise-then-finish';
  } catch (error) {
    failure = error;
  } finally {
    await stopFake(ctx);
    if (ctx.endPhase) await finishOffline(ctx, ctx.endPhase, ctx.endReason);
    saveCommands(ctx);
    ctx.result = saveResult(ctx, ctx.checks, failure);
  }
  return ctx.result;
}

// --------------------------------------------------------------------------
// Scenario 3: hold with missing receipt; wait timeout and rejection first
// --------------------------------------------------------------------------
async function scenarioHold() {
  const ctx = createContext('03-hold-missing-receipt', commonLimits);
  let failure = null;
  try {
    await initOfflineSession(ctx, commonLimits);
    const f = ctx.paths.board;
    writeMaterial(
      ctx,
      'materials/offline-task.md',
      '离线模拟任务 · 挂起分支',
      '请模拟员工写报告并回执。本分支的模拟员工不会写回执，用于检验“报告+回执齐全才可验收”和挂起路径。',
      '> 模拟员工故意缺回执；不是真实员工。'
    );
    writeMaterial(
      ctx,
      'reviews/final-r1.md',
      '离线模拟上级收工材料 · 第 1 轮',
      '只有报告与回执完整一致时才可使用本收工决定；缺回执时应拒绝并改走挂起。'
    );
    const initialWaiting = await startFake(ctx, { mode: 'missing-receipt' });
    check(ctx.checks, '缺回执模拟员工正在等信', initialWaiting.receiveIndex === 1);
    const dispatch = await runStudy(ctx, [
      'dispatch',
      '--material',
      'materials/offline-task.md',
      '--reason',
      '离线模拟上级：初始派工',
      '--evidence',
      'materials/offline-task.md',
    ]);
    check(ctx.checks, '挂起分支派工成功', dispatch.code === 0 && dispatch.json?.applied === true);
    await waitFor(
      async () => {
        try {
          const report = path.join(f, 'reports', 'report-001.md');
          return existsSync(report) ? readFileSync(report, 'utf8') : null;
        } catch {
          return null;
        }
      },
      Boolean,
      4000,
      'report without receipt'
    );
    check(ctx.checks, '报告已出现但没有对应回执', existsSync(path.join(f, 'reports', 'report-001.md')) && !existsSync(path.join(f, 'outbox', 'receipt-001.json')));
    const wait = await runStudy(ctx, ['wait', '--round', '1', '--timeout-seconds', '1']);
    check(ctx.checks, '等待回执超时退出码 2', wait.code === 2 && wait.json?.status === 'timeout' && wait.json?.timedOut === true, `code=${wait.code}`);
    check(ctx.checks, '等待超时没有决定、没有投信', wait.json?.decisionMade === false && (await decisions(ctx)).length === 1);
    const finish = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：不应在缺回执时通过',
      '--reason',
      '离线模拟：检查不完整交付不能验收',
      '--evidence',
      'reports/report-001.md',
    ]);
    check(ctx.checks, '缺回执时收工被拒绝', finish.code === 1 && finish.json?.error?.code === 'receipt_missing', `code=${finish.json?.error?.code}`);
    check(ctx.checks, '缺回执拒绝没有生成 finish 信', (await decisions(ctx)).length === 1 && readdirSync(path.join(f, 'inbox')).length === 1 && !existsSync(path.join(f, 'inbox', 'letter-RL-007-L002.json')));
    const hold = await runStudy(ctx, [
      'hold',
      '--round',
      '1',
      '--reason',
      '离线模拟：员工只有报告没有回执，证据不完整，按协议挂起',
      '--evidence',
      'reports/report-001.md',
    ]);
    check(ctx.checks, '缺回执时挂起成功', hold.code === 0 && hold.json?.acceptance === 'held');
    check(ctx.checks, '挂起没有 finish 投信、没有收工确认', !existsSync(path.join(f, 'inbox', 'letter-RL-007-L002.json')) && !existsSync(path.join(f, 'outbox', 'close-ack.json')));
    const stop = readJsonSync(path.join(ctx.paths.live, 'control', 'stop.json'));
    check(ctx.checks, '挂起写入显式停止请求', stop.reason === 'hold' && stop.signalId === hold.json.signalId);
    const binding = readJsonSync(ctx.paths.bindingFile);
    check(ctx.checks, '挂起清空可投递轮次并保持没有 finish 绑定', binding.version === 2 && binding.tasks?.[0]?.workRounds?.length === 0 && binding.tasks?.[0]?.finish === undefined);
    const afterHold = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：挂起后不应再收工',
      '--reason',
      '离线模拟：终端状态保护',
      '--evidence',
      'reports/report-001.md',
    ]);
    check(ctx.checks, '挂起后再收工被拒绝', afterHold.code === 1 && afterHold.json?.error?.code === 'session_terminal');
    const records = await decisions(ctx);
    const ledger = deriveLedger(records);
    check(ctx.checks, '挂起分支没有验收通过', ledger.held === true && ledger.accepted === false && ledger.terminal?.action === 'hold');
    await snapshotEnd(ctx, records);
    ctx.endPhase = 'held';
    ctx.endReason = 'offline-simulation-hold';
  } catch (error) {
    failure = error;
  } finally {
    await stopFake(ctx);
    if (ctx.endPhase) await finishOffline(ctx, ctx.endPhase, ctx.endReason);
    saveCommands(ctx);
    ctx.result = saveResult(ctx, ctx.checks, failure);
  }
  return ctx.result;
}

// --------------------------------------------------------------------------
// Scenario 4: wrong receipt (deliberately wrong letterId)
// --------------------------------------------------------------------------
async function scenarioWrongReceipt() {
  const ctx = createContext('04-wrong-receipt', commonLimits);
  let failure = null;
  try {
    await initOfflineSession(ctx, commonLimits);
    const f = ctx.paths.board;
    writeMaterial(
      ctx,
      'materials/offline-task.md',
      '离线模拟任务 · 错回执分支',
      '模拟员工会写出字段错误、与工作信不一致的回执。用于验证错回执不能被当成验收依据。'
    );
    writeMaterial(
      ctx,
      'reviews/final-r1.md',
      '离线模拟上级收工材料 · 第 1 轮',
      '错回执不能作为验收依据；本材料只在回执与工作信一致时有效。'
    );
    await startFake(ctx, { mode: 'wrong-receipt' });
    const dispatch = await runStudy(ctx, [
      'dispatch',
      '--material',
      'materials/offline-task.md',
      '--reason',
      '离线模拟上级：初始派工',
      '--evidence',
      'materials/offline-task.md',
    ]);
    check(ctx.checks, '错回执分支派工成功', dispatch.code === 0);
    const receipt = await waitFor(
      async () => {
        try {
          return readJsonSync(path.join(f, 'outbox', 'receipt-001.json'));
        } catch {
          return null;
        }
      },
      (value) => Boolean(value),
      4000,
      'wrong receipt file'
    );
    check(ctx.checks, '模拟员工写出的是错误回执', receipt.letterId === 'RL-007-L001-WRONG');
    const finish = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：错回执不得收工',
      '--reason',
      '离线模拟：检查错回执拒绝',
      '--evidence',
      'reports/report-001.md',
    ]);
    check(ctx.checks, '错回执被拒绝', finish.code === 1 && finish.json?.error?.code === 'receipt_mismatch', `code=${finish.json?.error?.code}`);
    check(ctx.checks, '错回执拒绝后仍无 finish 信', (await decisions(ctx)).length === 1);
    const hold = await runStudy(ctx, [
      'hold',
      '--round',
      '1',
      '--reason',
      '离线模拟：回执与工作信不一致，按离线协议挂起',
      '--evidence',
      'reports/report-001.md',
      '--evidence',
      'outbox/receipt-001.json',
    ]);
    check(ctx.checks, '错回执后挂起成功', hold.code === 0 && hold.json?.acceptance === 'held');
    const records = await decisions(ctx);
    const ledger = deriveLedger(records);
    check(ctx.checks, '错回执分支安全挂起而非验收', ledger.held === true && ledger.accepted === false);
    await snapshotEnd(ctx, records);
    ctx.endPhase = 'held';
    ctx.endReason = 'offline-simulation-wrong-receipt-hold';
  } catch (error) {
    failure = error;
  } finally {
    await stopFake(ctx);
    if (ctx.endPhase) await finishOffline(ctx, ctx.endPhase, ctx.endReason);
    saveCommands(ctx);
    ctx.result = saveResult(ctx, ctx.checks, failure);
  }
  return ctx.result;
}

// --------------------------------------------------------------------------
// Scenario 5: wrong material injected at the Proxy gate, then normal pass
// --------------------------------------------------------------------------
async function scenarioWrongMaterial() {
  const ctx = createContext('05-wrong-material-proxy', commonLimits);
  let failure = null;
  try {
    await initOfflineSession(ctx, commonLimits);
    const f = ctx.paths.board;
    writeMaterial(
      ctx,
      'materials/correct.md',
      '离线模拟任务 · 错材料守卫分支',
      '这份是正确的第 1 轮材料（正确材料）。模拟上级将用显式决定授权本材料。'
    );
    writeMaterial(
      ctx,
      'materials/wrong.md',
      '离线模拟任务 · 错材料',
      '这份材料故意不是授权给第 1 轮的材料；它只用于证明 Proxy 会拒绝材料版本不符的工作信。'
    );
    writeMaterial(
      ctx,
      'reviews/final-r1.md',
      '离线模拟上级收工材料 · 第 1 轮',
      '正信材料修正后，模拟员工交付有效；模拟上级记录离线收工。'
    );
    const initialWaiting = await startFake(ctx);
    // Direct fixture: the Proxy binding is the contract that a simulated
    // superior would have written. The wrong letter below is intentionally
    // not authorized by any decision record.
    const fixtureBinding = {
      version: 2,
      recipient: STUDY_RECIPIENT,
      tasks: [
        {
          taskId: ctx.taskId,
          workRounds: [{ round: 1, material: 'materials/correct.md' }],
        },
      ],
    };
    writeFileSync(ctx.paths.bindingFile, `${JSON.stringify(fixtureBinding, null, 2)}\n`, 'utf8');
    await savePilotLetter({
      pilotDir: f,
      sender: '离线模拟上级（非老墨）',
      tempDir: ctx.paths.proxyRuntime,
      letter: {
        kind: 'work',
        taskId: ctx.taskId,
        round: 1,
        letterId: 'OFFLINE-WRONG-MATERIAL',
        material: 'materials/wrong.md',
        recipient: STUDY_RECIPIENT,
      },
    });
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) =>
        events.some(
          (entry) =>
            entry.event === 'letter_rejected' &&
            entry.letterId === 'OFFLINE-WRONG-MATERIAL' &&
            entry.reason === 'material_version_mismatch'
        ),
      4000,
      'Proxy rejects wrong-material letter'
    );
    check(ctx.checks, '实际 Proxy 拒绝材料版本不符的工作信', true);
    await sleep(500);
    const stateAfterWrong = await proxyState(ctx);
    check(ctx.checks, '错材料信没有被消费或投递', !stateAfterWrong.consumedLetterIds.includes('OFFLINE-WRONG-MATERIAL'));
    check(ctx.checks, '错材料拒绝后正确材料的工作信尚未授权', (await decisions(ctx)).length === 0);
    check(ctx.checks, '错材料拒绝没有令模拟员工脱离等待', readJsonSync(ctx.paths.waitingFile).state === 'waiting' && readJsonSync(ctx.paths.waitingFile).callId === initialWaiting.callId);

    const dispatch = await runStudy(ctx, [
      'dispatch',
      '--material',
      'materials/correct.md',
      '--reason',
      '离线模拟上级：用正确材料显式派工',
      '--evidence',
      'materials/correct.md',
    ]);
    check(ctx.checks, '正确材料随后可显式派工', dispatch.code === 0 && dispatch.json?.applied === true);
    const wait = await runStudy(ctx, ['wait', '--round', '1', '--timeout-seconds', '15']);
    check(ctx.checks, '正确材料工作信被投递并交付完整', wait.code === 0 && wait.json?.delivery?.valid === true);
    const receipt = readJsonSync(path.join(f, 'outbox', 'receipt-001.json'));
    check(ctx.checks, '收到的回执指向正确材料与工作信', receipt.material === 'materials/correct.md' && receipt.letterId === 'RL-007-L001');
    const finish = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：正确材料路径后收工',
      '--reason',
      '离线模拟：错材料已被拒绝，正确交付完整',
      '--evidence',
      'reports/report-001.md',
      '--evidence',
      'outbox/receipt-001.json',
    ]);
    check(ctx.checks, '错材料分支最后可正常收工', finish.code === 0 && finish.json?.acceptance === 'accepted');
    await waitForFakeExit(ctx);
    await waitFor(
      async () => proxyState(ctx),
      (state) => state.finished === true,
      3000,
      'proxy finished in wrong-material scenario'
    );
    const records = await decisions(ctx);
    await snapshotEnd(ctx, records);
    check(ctx.checks, '错误材料信始终保持未消费、未被补成决定', !(await proxyState(ctx)).consumedLetterIds.includes('OFFLINE-WRONG-MATERIAL'));
    ctx.endPhase = 'ended';
    ctx.endReason = 'offline-simulation-wrong-material-then-finish';
  } catch (error) {
    failure = error;
  } finally {
    await stopFake(ctx);
    if (ctx.endPhase) await finishOffline(ctx, ctx.endPhase, ctx.endReason);
    saveCommands(ctx);
    ctx.result = saveResult(ctx, ctx.checks, failure);
  }
  return ctx.result;
}

// --------------------------------------------------------------------------
// Scenario 6: receive timeout then re-enter and finish
// --------------------------------------------------------------------------
async function scenarioReceiveTimeout() {
  const limits = { ...commonLimits, receiveWaitSeconds: 1, maxReceiveCalls: 15 };
  const ctx = createContext('06-receive-timeout-reenter', limits);
  let failure = null;
  try {
    await initOfflineSession(ctx, limits);
    const f = ctx.paths.board;
    writeMaterial(
      ctx,
      'materials/offline-task.md',
      '离线模拟任务 · 等信超时后再次等信分支',
      '员工先在没有信的情况下等信超时；模拟员工按协议重新调用 receive，之后才收到工作信。'
    );
    writeMaterial(
      ctx,
      'reviews/final-r1.md',
      '离线模拟上级收工材料 · 第 1 轮',
      '等待超时后重新等信、再收到工作信并交付完整；模拟上级记录离线收工。'
    );
    const firstWaiting = await startFake(ctx);
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) => events.some((entry) => entry.event === 'receive_timeout'),
      4000,
      'Proxy receive timeout'
    );
    const reentered = await waitFor(
      async () => {
        try {
          return readJsonSync(ctx.paths.waitingFile);
        } catch {
          return null;
        }
      },
      (waiting) => waiting?.state === 'waiting' && waiting?.receiveIndex > firstWaiting.receiveIndex,
      5000,
      'fake employee re-entered receive after timeout'
    );
    check(ctx.checks, '员工等信超时后重新进入 receive', reentered.receiveIndex > firstWaiting.receiveIndex);
    const fakeLog = readJsonlSync(ctx.paths.fakeLog);
    check(ctx.checks, '等信超时没有被当作工作或验收', (await decisions(ctx)).length === 0 && fakeLog.some((entry) => entry.type === 'receive_error'));
    const dispatch = await runStudy(ctx, [
      'dispatch',
      '--material',
      'materials/offline-task.md',
      '--reason',
      '离线模拟上级：等信超时后重新等信再派工',
      '--evidence',
      'materials/offline-task.md',
    ]);
    check(ctx.checks, '超时后的新 receive 可正常收到派工', dispatch.code === 0 && dispatch.json?.applied === true);
    await waitFor(
      async () => readJsonlSync(ctx.paths.proxyEventsFile),
      (events) =>
        events.some(
          (entry) =>
            entry.event === 'bindings_reloaded' &&
            entry.callId === reentered.callId &&
            entry.tasks?.[0]?.workRounds?.includes(1)
        ),
      3000,
      'dispatch binding reload after re-entering receive'
    );
    check(ctx.checks, '超时后重新进入的 receive 也能在途读到新绑定', true);
    const wait = await runStudy(ctx, ['wait', '--round', '1', '--timeout-seconds', '15']);
    check(ctx.checks, '重新等信后的交付完整', wait.code === 0 && wait.json?.delivery?.valid === true);
    const finish = await runStudy(ctx, [
      'finish',
      '--round',
      '1',
      '--material',
      'reviews/final-r1.md',
      '--decision',
      '离线模拟：超时后重新等信并收工',
      '--reason',
      '离线模拟：超时不改变决定，之后由显式收工结束',
      '--evidence',
      'reports/report-001.md',
      '--evidence',
      'outbox/receipt-001.json',
    ]);
    check(ctx.checks, '等信超时分支最后由显式决定收工', finish.code === 0 && finish.json?.acceptance === 'accepted');
    await waitForFakeExit(ctx);
    const records = await decisions(ctx);
    const ledger = deriveLedger(records);
    check(ctx.checks, '超时分支没有自动进展', ledger.accepted === true && ledger.revisionCount === 0);
    await snapshotEnd(ctx, records);
    ctx.endPhase = 'ended';
    ctx.endReason = 'offline-simulation-receive-timeout-reenter';
  } catch (error) {
    failure = error;
  } finally {
    await stopFake(ctx);
    if (ctx.endPhase) await finishOffline(ctx, ctx.endPhase, ctx.endReason);
    saveCommands(ctx);
    ctx.result = saveResult(ctx, ctx.checks, failure);
  }
  return ctx.result;
}

const scenarios = [
  ['direct pass', scenarioDirectPass],
  ['specific revise then pass', scenarioRevisePass],
  ['hold with missing receipt', scenarioHold],
  ['wrong receipt', scenarioWrongReceipt],
  ['wrong material at real Proxy', scenarioWrongMaterial],
  ['receive timeout then re-enter', scenarioReceiveTimeout],
];

writeText(path.join(root, 'protocol-prompt.txt'), initialPrompt({ recipient: STUDY_RECIPIENT }));
writeText(
  path.join(root, 'protocol-meta.json'),
  `${JSON.stringify(initialPromptMeta(), null, 2)}\n`
);

const results = [];
for (const [label, fn] of scenarios) {
  process.stdout.write(`\n=== ${label} ===\n`);
  const result = await fn();
  results.push(result);
  process.stdout.write(`result ${result.name}: ${result.passed ? 'PASS' : 'FAIL'}\n`);
  if (!result.passed) {
    process.stdout.write(`first failure: ${result.failure}\n`);
  }
}

const summary = {
  schema: 'relay-rl007-offline-drills/v1',
  generatedAt: iso(),
  offlineOnly: true,
  realDshStarted: false,
  realModelStarted: false,
  credentialsRead: false,
  realTrialBoardTouched: false,
  note:
    'Each session was created with simulation:true and a deliberately nonexistent credentialsSource. ' +
    'The real Proxy (rl003/proxy.mjs) was used through a local fake MCP client. The study.mjs CLI performed every dispatch/revise/finish/hold explicitly. ' +
    'The controller was not started. This is offline evidence, not a real DSH trial and not 老墨 acceptance.',
  scenarios: results.map((item) => ({
    name: item.name,
    passed: item.passed,
    failure: item.failure,
    checkCount: item.checks.length,
    checks: item.checks,
    decisions: item.decisions,
    proxy: item.proxy,
    cleanup: item.cleanup,
  })),
  allChecksPassed: results.every((item) => item.passed),
  checkCount: results.reduce((total, item) => total + item.checks.length, 0),
  failures: results.filter((item) => !item.passed).map((item) => ({ name: item.name, failure: item.failure })),
};
writeFileSync(path.join(root, 'drills.json'), `${JSON.stringify(summary, null, 2)}\n`, 'utf8');

process.stdout.write(
  `\nSUMMARY: ${summary.allChecksPassed ? 'ALL PASS' : 'FAIL'} (${summary.checkCount} checks, ${results.length} scenarios)\n`
);
process.exitCode = summary.allChecksPassed ? 0 : 1;
