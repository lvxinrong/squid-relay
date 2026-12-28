#!/usr/bin/env node
// RL-007 single entry point for 老墨 (the Codex session).
//
// Commands only prepare, start explicitly, observe, transmit an explicit
// decision, wait, audit or clean up. Nothing here decides when a report is
// good, auto-issues a next round, or turns a timeout into acceptance.

import { execFileSync, spawn } from 'node:child_process';
import { constants as fsConstants, promises as fs } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  DEFAULT_LIMITS,
  DEFAULT_TASK_ID,
  HARD_LIMITS,
  MAX_WORK_ROUNDS,
  PROMPT_VERSION,
  STUDY_RECIPIENT,
  receiptPath,
  reportPath,
} from './config.mjs';
import {
  CONFIG_FILE,
  STATE_FILE,
  boardIsFreshForTrial,
  controllerLogPath,
  credentialsCopyPath,
  deciderFor,
  initSession,
  listNames,
  normalizeLimits,
  pathExists,
  processAlive,
  readIf,
  readJsonIf,
  readProxyState,
  readSession,
  resolveDsh,
  sha256,
  writeJson,
} from './store.mjs';
import {
  DecisionError,
  checkDelivery,
  decideTask,
  deriveLedger,
  dispatchTask,
  holdTask,
  readDecisionRecords,
} from './decisions.mjs';
import { initialPrompt, initialPromptMeta } from './protocol.mjs';
import { collectEvidence } from './collect.mjs';
import {
  dependencyPresent,
  runController,
} from './session-controller.mjs';
import {
  dedupeLettersByLetterId,
  normalizeEnvelope,
  validateCandidate,
} from '../rl003/relay-core.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const mvpRoot = path.resolve(here, '..');
const repoRoot = path.resolve(mvpRoot, '..');
const proxyPath = path.resolve(here, '..', 'rl003', 'proxy.mjs');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const iso = (ms = Date.now()) => new Date(ms).toISOString();

class CliError extends Error {
  constructor(code, message) {
    super(message);
    this.name = 'CliError';
    this.code = code;
  }
}

const USAGE = `RL-007 老墨入口

用法：
  node mvp/rl007/study.mjs preflight --board <真实试用板> [--live <计划中的临时运行目录>] [--credentials-source <凭据源路径>] [--dsh-executable <DSH 可执行文件>] [--dsh-install-dir <DSH 安装目录>]
  node mvp/rl007/study.mjs init-session --board <真实试用板> --live <全新临时运行目录> [--task-id RL-007-TRIAL] [--session-seconds 1800] [--receive-wait-seconds 600] [--max-receive-calls 30] [--max-tool-calls 100] [--wait-receipt-seconds 300]
  node mvp/rl007/study.mjs prompt --live <LIVE>
  node mvp/rl007/study.mjs start --live <LIVE> [--foreground] [--ready-timeout-seconds 120]
  node mvp/rl007/study.mjs status --live <LIVE> [--json]
  node mvp/rl007/study.mjs list --live <LIVE> [--json]
  node mvp/rl007/study.mjs show --live <LIVE> --path <板内相对路径或 r1 内绝对路径> [--max-bytes 200000]
  node mvp/rl007/study.mjs dispatch --live <LIVE> --material materials/任务.md [--evidence 文件]... [--reason "初始派工"] [--signal-id <SIG>]
  node mvp/rl007/study.mjs wait --live <LIVE> --round <N> [--timeout-seconds 300]
  node mvp/rl007/study.mjs decisions --live <LIVE> [--json]
  node mvp/rl007/study.mjs revise --live <LIVE> --round <N> --material reviews/评语.md --reason "具体理由" --evidence 报告路径 [--evidence 文件]... [--signal-id <SIG>]
  node mvp/rl007/study.mjs finish --live <LIVE> --round <N> --material reviews/收工.md --decision "老墨的决定" --reason "理由" --evidence 报告路径 [--evidence 文件]... [--signal-id <SIG>]
  node mvp/rl007/study.mjs hold --live <LIVE> [--round <N>] --reason "挂起原因" --evidence 文件 [--evidence 文件]... [--signal-id <SIG>]
  node mvp/rl007/study.mjs log --live <LIVE> [--lines 80]
  node mvp/rl007/study.mjs collect --live <LIVE> [--replace]
  node mvp/rl007/study.mjs cleanup --live <LIVE> [--stop-owned] [--purge-live]

说明：
  - 真实入口不提供 --by/--sender/--simulation；真实会话的决定人固定记录为“老墨（Codex 会话）”。
  - dispatch 只在真实员工已处于 receive 等待时允许；revise/finish 只在当前轮交付完整、回执与报告一致时允许。
  - wait 只等待和读；超时退出码 2，不会发信、不会改变决定、不会验收。
  - hold 写入显式挂起记录和停止请求；它不会生成 finish 信，也不会伪装成通过。
  - 完整接班说明见 mvp/rl007/README.md。
`;

const COMMAND_SPECS = {
  preflight: [
    'board',
    'live',
    'credentials-source',
    'dsh-executable',
    'dsh-install-dir',
    'json',
  ],
  'init-session': [
    'board',
    'live',
    'task-id',
    'credentials-source',
    'dsh-executable',
    'dsh-install-dir',
    'session-seconds',
    'receive-wait-seconds',
    'max-tool-calls',
    'max-receive-calls',
    'wait-receipt-seconds',
    'json',
  ],
  prompt: ['live', 'json'],
  start: ['live', 'foreground', 'ready-timeout-seconds', 'json'],
  status: ['live', 'json'],
  dispatch: ['live', 'material', 'reason', 'evidence', 'signal-id', 'json'],
  wait: ['live', 'round', 'timeout-seconds', 'json'],
  show: ['live', 'path', 'max-bytes', 'json'],
  list: ['live', 'json'],
  revise: [
    'live',
    'round',
    'material',
    'reason',
    'evidence',
    'signal-id',
    'json',
  ],
  finish: [
    'live',
    'round',
    'material',
    'decision',
    'reason',
    'evidence',
    'signal-id',
    'json',
  ],
  hold: ['live', 'round', 'reason', 'evidence', 'signal-id', 'json'],
  decisions: ['live', 'json'],
  log: ['live', 'lines', 'json'],
  collect: ['live', 'replace', 'json'],
  cleanup: ['live', 'stop-owned', 'purge-live', 'json'],
};
const COMMAND_ALIASES = { init: 'init-session' };
const BOOLEAN_OPTIONS = new Set([
  'json',
  'foreground',
  'replace',
  'stop-owned',
  'purge-live',
  'help',
]);

function parseArgv(argv) {
  if (argv.length === 0) throw new CliError('usage', 'missing command; run with --help');
  if (argv[0] === '--help' || argv[0] === '-h' || argv[0] === 'help') {
    return { command: 'help', flags: {}, evidence: [] };
  }
  const command = COMMAND_ALIASES[argv[0]] ?? argv[0];
  if (!COMMAND_SPECS[command]) {
    throw new CliError('usage', `unknown command: ${argv[0]}`);
  }
  const allowed = new Set(COMMAND_SPECS[command]);
  const flags = {};
  const evidence = [];
  for (let i = 1; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === '--help' || token === '-h') return { command: 'help', flags: {}, evidence: [] };
    if (!token.startsWith('--')) {
      throw new CliError('usage', `unexpected positional argument: ${token}`);
    }
    let name;
    let inlineValue;
    const equals = token.indexOf('=');
    if (equals >= 0) {
      name = token.slice(2, equals);
      inlineValue = token.slice(equals + 1);
    } else {
      name = token.slice(2);
    }
    let specName = name;
    if (!allowed.has(specName)) {
      if (!BOOLEAN_OPTIONS.has(specName)) {
        throw new CliError('usage', `option not allowed for ${command}: --${name}`);
      }
      // json/help are accepted as harmless common switches on every command.
      if (specName !== 'json') {
        throw new CliError('usage', `option not allowed for ${command}: --${name}`);
      }
    }
    if (BOOLEAN_OPTIONS.has(specName)) {
      if (inlineValue !== undefined) {
        throw new CliError('usage', `--${specName} does not take a value`);
      }
      flags[specName] = true;
      continue;
    }
    if (specName === 'evidence') {
      let value = inlineValue;
      if (value === undefined) {
        value = argv[i + 1];
        if (value === undefined) {
          throw new CliError('usage', '--evidence requires a value');
        }
        i += 1;
      }
      evidence.push(value);
      continue;
    }
    let value = inlineValue;
    if (value === undefined) {
      value = argv[i + 1];
      if (value === undefined) {
        throw new CliError('usage', `--${specName} requires a value`);
      }
      i += 1;
    }
    flags[specName] = value;
  }
  return { command, flags, evidence };
}

function need(flags, name) {
  const value = flags[name];
  if (typeof value !== 'string' || value === '') {
    throw new CliError('usage', `missing required --${name}`);
  }
  return value;
}

function positiveInt(value, name) {
  const number = Number(value);
  if (!Number.isInteger(number) || number <= 0) {
    throw new CliError('usage', `--${name} must be a positive integer`);
  }
  return number;
}

function nonNegativeInt(value, name) {
  const number = Number(value);
  if (!Number.isInteger(number) || number < 0) {
    throw new CliError('usage', `--${name} must be a non-negative integer`);
  }
  return number;
}

function printJson(value) {
  process.stdout.write(`${JSON.stringify(value, null, 2)}\n`);
}

function isInside(child, parent) {
  const resolvedChild = path.resolve(child);
  const resolvedParent = path.resolve(parent);
  return (
    resolvedChild === resolvedParent ||
    resolvedChild.startsWith(`${resolvedParent}${path.sep}`)
  );
}

function assertSafeLivePath(live, board) {
  const resolvedLive = path.resolve(live);
  const resolvedBoard = path.resolve(board);
  if (isInside(resolvedLive, resolvedBoard)) {
    throw new CliError(
      'unsafe_live_path',
      'live 目录不能放在试用板内；请使用 /tmp 下的全新目录'
    );
  }
  if (isInside(resolvedBoard, resolvedLive)) {
    throw new CliError(
      'unsafe_live_path',
      'live 目录不能包含试用板；请使用与试用板分开的专用目录'
    );
  }
  if (isInside(resolvedLive, repoRoot)) {
    throw new CliError(
      'unsafe_live_path',
      'live 目录不能放在 Relay 工程内（凭据副本不得写入工作树）'
    );
  }
  if (
    isInside(resolvedLive, path.join(path.dirname(resolvedBoard), 'decisions')) ||
    isInside(resolvedLive, path.join(path.dirname(resolvedBoard), 'runtime'))
  ) {
    throw new CliError('unsafe_live_path', 'live 目录不能放在 decisions/runtime 证据区内');
  }
  return resolvedLive;
}

function readPidCommand(pid) {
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
function commandHas(pid, needle) {
  const command = readPidCommand(pid);
  return typeof command === 'string' && command.includes(needle);
}

async function readRejectionLog(session) {
  const raw = await readIf(path.join(session.decisions, 'rejections.jsonl'), '');
  const items = [];
  for (const line of raw.split('\n')) {
    if (!line.trim()) continue;
    try {
      items.push(JSON.parse(line));
    } catch {
      items.push({ unparsedLine: true });
    }
  }
  return items;
}

function decisionSummaryLine(record) {
  return {
    sequence: record.sequence,
    signalId: record.signalId,
    action: record.action,
    taskId: record.taskId,
    decider: record.decider?.label ?? null,
    deciderKind: record.decider?.kind ?? null,
    simulation: record.simulation === true,
    createdAt: record.createdAt,
    reason: record.reason,
    evidence: record.evidence,
    acceptance: record.acceptance,
    nextRound: record.nextRound ?? null,
    decision: record.decision ?? null,
    reviewedRound: record.reviewedVersion?.round ?? null,
    reviewedComplete: record.reviewedVersion?.complete ?? null,
    reviewedStatus: record.reviewedVersion?.status ?? null,
    reviewedReport: record.reviewedVersion?.report ?? null,
    reviewedReceipt: record.reviewedVersion?.receipt ?? null,
    outgoing: record.outgoing
      ? {
          kind: record.outgoing.kind,
          letterId: record.outgoing.letterId,
          round: record.outgoing.round,
          material: record.outgoing.material,
          decision: record.outgoing.decision ?? null,
          fileName: record.outgoing.fileName,
          sha256: record.outgoing.sha256,
        }
      : null,
  };
}

function summarizeLedger(ledger) {
  if (!ledger) return null;
  return {
    accept: ledger.accepted === true,
    held: ledger.held === true,
    terminal: ledger.terminal
      ? {
          sequence: ledger.terminal.sequence,
          signalId: ledger.terminal.signalId,
          action: ledger.terminal.action,
          acceptance: ledger.terminal.acceptance,
        }
      : null,
    latestWork: ledger.latestWork
      ? {
          sequence: ledger.latestWork.sequence,
          signalId: ledger.latestWork.signalId,
          action: ledger.latestWork.action,
          round: ledger.latestWork.outgoing.round,
          letterId: ledger.latestWork.outgoing.letterId,
          material: ledger.latestWork.outgoing.material,
        }
      : null,
    dispatchCount: ledger.dispatchCount,
    revisionCount: ledger.revisionCount,
  };
}

async function readInboxView(session, proxyState) {
  const inboxDir = path.join(session.board, 'inbox');
  const names = (await listNames(inboxDir)).filter((name) => name.endsWith('.json'));
  const entries = [];
  for (const name of names) {
    const absolute = path.join(inboxDir, name);
    let envelope = null;
    let error = null;
    try {
      envelope = normalizeEnvelope(JSON.parse(await fs.readFile(absolute, 'utf8')));
    } catch (parseError) {
      error = String(parseError?.message ?? parseError);
    }
    let validation = null;
    if (envelope) {
      try {
        validation = validateCandidate(envelope, proxyState, session.recipient);
      } catch (validationError) {
        error = String(validationError?.message ?? validationError);
      }
    }
    entries.push({
      file: name,
      letterId: envelope?.letterId ?? null,
      kind: envelope?.kind ?? null,
      round: envelope?.round ?? null,
      material: envelope?.material ?? null,
      recipient: envelope?.recipient ?? null,
      taskId: envelope?.taskId ?? null,
      consumed: envelope
        ? (proxyState.consumedLetterIds ?? []).includes(envelope.letterId)
        : null,
      deliverable: validation?.deliverable ?? null,
      reason: validation?.reason ?? error,
    });
  }
  return {
    entries,
    unconsumedCount: entries.filter((entry) => entry.consumed === false).length,
    pendingDeliverableCount: entries.filter((entry) => entry.deliverable === true).length,
  };
}

async function readCloseAck(session) {
  const raw = await readIf(path.join(session.board, 'outbox', 'close-ack.json'), null);
  if (raw === null) return { present: false };
  try {
    return { present: true, parsed: JSON.parse(raw), sha256: sha256(raw) };
  } catch {
    return { present: true, parsed: null, sha256: sha256(raw), invalidJson: true };
  }
}

async function buildStatus(live) {
  const session = await readSession(live);
  const state = session.state;
  const now = Date.now();
  const proxyWaiting = await readJsonIf(
    path.join(live, 'proxy-runtime', 'proxy-waiting.json'),
    null
  );
  const proxyState = await readProxyState(live);
  const binding = await readJsonIf(
    path.join(live, 'proxy-runtime', 'task-bindings.json'),
    null
  );
  let records = [];
  let ledger = null;
  let ledgerError = null;
  try {
    records = await readDecisionRecords(session);
    ledger = deriveLedger(records);
  } catch (error) {
    ledgerError = String(error?.message ?? error);
  }
  const rejections = await readRejectionLog(session);
  const inspection =
    ledger?.latestWork
      ? await checkDelivery(session, proxyState, ledger.latestWork)
      : null;
  const inbox = await readInboxView(session, proxyState);
  const closeAck = await readCloseAck(session);
  const controllerAlive = state.controllerPid
    ? processAlive(state.controllerPid) === true
    : false;
  const dshAlive = state.dshPid ? processAlive(state.dshPid) === true : false;
  const proxyPid = state.proxyPid ?? proxyWaiting?.pid ?? null;
  const proxyAlive = proxyPid ? processAlive(proxyPid) === true : false;
  const employeeWaiting =
    proxyWaiting?.state === 'waiting' && !!(proxyWaiting.pid && processAlive(proxyWaiting.pid));
  const remainingSeconds = state.deadlineEpoch
    ? Math.max(0, Math.ceil((state.deadlineEpoch - now) / 1000))
    : null;
  return {
    schema: 'relay-rl007-status/v1',
    readOnly: true,
    generatedAt: iso(now),
    taskId: session.taskId,
    recipient: session.recipient,
    sessionId: session.sessionId,
    simulation: session.simulation === true,
    liveDir: live,
    board: session.board,
    decisions: session.decisions,
    runtimeEvidence: session.runtimeEvidence,
    dshVersion: session.dsh?.version ?? null,
    phase: state.phase,
    endReason: state.endReason ?? null,
    error: state.error ?? null,
    started: Boolean(state.startedAtEpoch),
    startedAt: state.startedAtEpoch ? iso(state.startedAtEpoch) : null,
    deadline:
      state.deadlineEpoch === null || state.deadlineEpoch === undefined
        ? null
        : iso(state.deadlineEpoch),
    endedAt: state.endedAtEpoch ? iso(state.endedAtEpoch) : null,
    remainingSeconds,
    elapsedSeconds: state.startedAtEpoch
      ? Math.max(
          0,
          Math.floor(
            ((state.endedAtEpoch ?? now) - state.startedAtEpoch) / 1000
          )
        )
      : null,
    ready: {
      controllerAlive,
      dshAlive,
      proxyAlive,
      employeeWaitingNow: employeeWaiting,
      forDispatch:
        state.phase === 'running' &&
        (session.simulation === true || dshAlive) &&
        employeeWaiting,
    },
    processes: {
      controllerPid: state.controllerPid ?? null,
      dshPid: state.dshPid ?? null,
      proxyPid,
      controllerPidFinal: state.controllerPidFinal ?? null,
    },
    limits: session.limits,
    usage: {
      toolCalls: state.toolCallCount ?? 0,
      maxToolCalls: session.limits.maxToolCalls,
      receiveCalls: state.receiveCallCount ?? 0,
      maxReceiveCalls: session.limits.maxReceiveCalls,
      limitHits: {
        toolCalls: state.toolCallLimitHit === true,
        receiveCalls: state.receiveCallLimitHit === true,
        sessionTime: state.sessionTimeLimitHit === true,
      },
    },
    proxy: {
      waiting: proxyWaiting
        ? {
            state: proxyWaiting.state ?? null,
            receiveIndex: proxyWaiting.receiveIndex ?? null,
            letterId: proxyWaiting.letterId ?? null,
            kind: proxyWaiting.kind ?? null,
            waitedMs: proxyWaiting.waitedMs ?? null,
            pid: proxyWaiting.pid ?? null,
          }
        : null,
      receiveCount: proxyState.receiveCount ?? 0,
      finished: proxyState.finished === true,
      consumedLetterIds: proxyState.consumedLetterIds ?? [],
      tasks: proxyState.tasks ?? {},
      bindings: binding
        ? {
            version: binding.version,
            tasks: binding.tasks?.map((task) => ({
              taskId: task.taskId,
              workRounds: task.workRounds,
              finish: task.finish ?? null,
            })),
          }
        : null,
    },
    ledger: {
      ...summarizeLedger(ledger),
      error: ledgerError,
      rejections: rejections.length,
    },
    decisions: records.map(decisionSummaryLine),
    latestDelivery: inspection
      ? {
          valid: inspection.valid,
          code: inspection.code,
          message: inspection.message,
          reviewedVersion: inspection.reviewedVersion,
        }
      : null,
    inbox,
    closeAck,
    credentialsCopyPresent: await pathExists(credentialsCopyPath(live)),
    initialPromptCount: state.initialPromptCount ?? null,
    initialPromptSha256: state.initialPromptSha256 ?? null,
    promptMeta: initialPromptMeta(),
    promptVersion: PROMPT_VERSION,
    nextRoundMaximum: MAX_WORK_ROUNDS,
  };
}

function statusHuman(status) {
  const lines = [];
  lines.push(`任务 ${status.taskId} · 会话 ${status.sessionId}`);
  lines.push(
    `阶段 ${status.phase}${status.endReason ? `（${status.endReason}）` : ''} · ` +
      (status.remainingSeconds === null
        ? '尚未开始（未启动倒计时）'
        : `剩余 ${status.remainingSeconds} 秒`)
  );
  if (status.startedAt) {
    lines.push(`开始 ${status.startedAt} · 截止 ${status.deadline}`);
  }
  lines.push(
    `就绪：controller=${status.ready.controllerAlive ? '存活' : '未运行'} ` +
      `DSH=${status.ready.dshAlive ? '存活' : '未运行'} ` +
      `Proxy=${status.ready.proxyAlive ? '存活' : '未运行'} ` +
      `员工当前等信=${status.ready.employeeWaitingNow ? '是' : '否'}`
  );
  lines.push(
    `调用计数：工具 ${status.usage.toolCalls}/${status.usage.maxToolCalls} · ` +
      `取信 ${status.usage.receiveCalls}/${status.usage.maxReceiveCalls}`
  );
  lines.push(
    `决定：收工信封=${status.ledger?.accept ? '已记录' : '无'} · 挂起=${status.ledger?.held ? '已记录' : '无'} · ` +
      `当前工作轮=${status.ledger?.latestWork?.round ?? '无'} · 修订次数=${status.ledger?.revisionCount ?? 0} · ` +
      `拒绝记录=${status.ledger?.rejections ?? 0}`
  );
  if (status.latestDelivery) {
    lines.push(
      `当前轮交付：${status.latestDelivery.valid ? '完整一致' : `尚不可验收（${status.latestDelivery.code}）`}`
    );
  }
  lines.push(
    `信箱：未消费 ${status.inbox.unconsumedCount} 封 · close-ack=${
      status.closeAck.present ? '存在' : '未写'
    } · 凭据副本=${status.credentialsCopyPresent ? '仍在（需清理）' : '不存在'}`
  );
  if (status.error) lines.push(`错误：${status.error}`);
  lines.push('只读查询：未写文件、未发信、未改变任何决定。');
  return `${lines.join('\n')}\n`;
}

async function waitForReady(live, timeoutSeconds) {
  const started = Date.now();
  const deadline = started + timeoutSeconds * 1000;
  let lastStatus = null;
  let controllerMissingSeen = 0;
  while (Date.now() < deadline) {
    lastStatus = await buildStatus(live);
    if (lastStatus.phase === 'failed') {
      return { ready: false, status: lastStatus, reason: 'controller_failed' };
    }
    if (lastStatus.phase === 'running' && lastStatus.ready.employeeWaitingNow) {
      return { ready: true, status: lastStatus };
    }
    if (!lastStatus.ready.controllerAlive) {
      controllerMissingSeen += 1;
      if (controllerMissingSeen >= 4 && lastStatus.phase === 'running') {
        return {
          ready: false,
          status: lastStatus,
          reason: 'controller_exited_without_ready',
        };
      }
    } else {
      controllerMissingSeen = 0;
    }
    if (['ended', 'held'].includes(lastStatus.phase)) {
      return { ready: false, status: lastStatus, reason: 'session_ended_before_ready' };
    }
    await sleep(250);
  }
  return { ready: false, status: lastStatus, reason: 'ready_timeout' };
}

function outputAction(result, extra = {}) {
  const reviewedRound = result.record?.reviewedVersion?.round ?? null;
  const outgoingRound = result.record?.outgoing?.round ?? null;
  return {
    ok: true,
    ...extra,
    applied: result.applied,
    duplicate: result.duplicate === true,
    replayIgnored: result.replayIgnored === true,
    signalId: result.signalId ?? result.record?.signalId ?? null,
    letterId: result.letterId ?? result.record?.outgoing?.letterId ?? null,
    action: result.record?.action ?? extra.action ?? null,
    acceptance: result.record?.acceptance ?? null,
    round: reviewedRound ?? outgoingRound,
    outgoingRound,
    nextRound: result.record?.nextRound ?? null,
    material: result.record?.outgoing?.material ?? null,
    decision: result.record?.decision ?? null,
    decider: result.record?.decider ?? null,
    reviewedVersion: result.record?.reviewedVersion ?? null,
    recordFile: result.record?.sequence
      ? `decision-${String(result.record.sequence).padStart(4, '0')}.json`
      : null,
  };
}

const handlers = {
  async help() {
    process.stdout.write(USAGE);
    return 0;
  },

  async preflight(flags) {
    const board = path.resolve(need(flags, 'board'));
    const blockers = [];
    const warnings = [];
    const checks = {};
    const required = ['materials', 'reports', 'reviews', 'evidence', 'inbox', 'outbox'];
    const dirChecks = {};
    for (const relative of required) {
      dirChecks[relative] = await pathExists(path.join(board, relative));
      if (!dirChecks[relative]) blockers.push(`试用板缺少目录：${relative}`);
    }
    const freshness = (await pathExists(board))
      ? await boardIsFreshForTrial(board)
      : null;
    if (freshness) {
      for (const [name, ok] of Object.entries(freshness)) {
        if (!ok) blockers.push(`试用板初始状态不干净：${name}`);
      }
    }
    const decisionsDir = path.join(path.dirname(board), 'decisions');
    const runtimeDir = path.join(path.dirname(board), 'runtime');
    const decisionFiles = (await listNames(decisionsDir)).filter((name) =>
      /^decision-\d+\.json$/.test(name)
    );
    if (decisionFiles.length > 0) {
      blockers.push('decisions 目录已有决定文件；不得沿用旧试验');
    }
    if (await pathExists(path.join(runtimeDir, 'run-summary.json'))) {
      blockers.push('runtime 目录已有真实运行汇总；本阶段还没有真实运行');
    }
    let livePlanned = null;
    if (flags.live && typeof flags.live === 'string') {
      livePlanned = path.resolve(flags.live);
      try {
        assertSafeLivePath(livePlanned, board);
      } catch (error) {
        blockers.push(error.message);
      }
      if (await pathExists(livePlanned)) {
        const existing = await listNames(livePlanned);
        if (existing.length > 0) blockers.push('计划中的 live 目录已存在且非空；请用全新目录');
      }
    }
    const dshOptions = {
      executable: flags['dsh-executable'] ?? null,
      installDir: flags['dsh-install-dir'] ?? null,
    };
    let dsh = null;
    try {
      dsh = await resolveDsh(dshOptions);
      checks.dsh = true;
    } catch (error) {
      checks.dsh = false;
      blockers.push(`DSH 不可用：${error.message}`);
    }
    const credentialSource =
      flags['credentials-source'] ??
      process.env.DSH_CREDENTIALS_SOURCE ??
      path.join(os.homedir(), '.dsh', '.credentials.yaml');
    let credentials = { path: path.resolve(credentialSource), contentRead: false };
    try {
      const stat = await fs.stat(credentials.path);
      await fs.access(credentials.path, fsConstants.R_OK);
      credentials = {
        ...credentials,
        exists: true,
        readable: true,
        isFile: stat.isFile(),
        size: stat.size,
        mode: `0${(stat.mode & 0o777).toString(8)}`,
      };
      if (!stat.isFile() || stat.size === 0) {
        blockers.push('凭据源不是非空文件（只检查了元数据，未读取内容）');
      }
    } catch (error) {
      credentials = { ...credentials, exists: false, readable: false };
      blockers.push('凭据源不存在或不可读（需使用本机已有授权）');
    }
    const serverDep = dependencyPresent();
    const clientDep = await pathExists(
      path.join(mvpRoot, 'node_modules', '@modelcontextprotocol', 'client', 'package.json')
    );
    checks.dependencies = { server: serverDep, client: clientDep };
    if (!serverDep) blockers.push('缺少 mvp/node_modules；请先在 mvp 运行 npm ci');
    const proxyExists = await pathExists(proxyPath);
    if (!proxyExists) blockers.push('缺少 rl003/proxy.mjs');
    let limits = null;
    try {
      limits = normalizeLimits({});
    } catch (error) {
      blockers.push(error.message);
    }
    const ready = blockers.length === 0;
    printJson({
      ok: ready,
      schema: 'relay-rl007-preflight/v1',
      generatedAt: iso(),
      readOnly: true,
      credentialsContentRead: false,
      credentialsCopied: false,
      dshStarted: false,
      node: process.version,
      platform: `${process.platform}/${process.arch}`,
      board: { path: board, exists: await pathExists(board), dirs: dirChecks, freshness },
      decisionsDir,
      runtimeDir,
      livePlanned,
      dsh: dsh
        ? {
            executable: dsh.executable,
            installDir: dsh.installDir,
            version: dsh.version,
            versionSource: dsh.versionSource,
          }
        : null,
      dshEnvironment: {
        DSH_NODE_EXECUTABLE: Boolean(process.env.DSH_NODE_EXECUTABLE),
        DSH_INSTALL_DIR: Boolean(process.env.DSH_INSTALL_DIR),
        standardAppFallbackAvailable: await pathExists(
          '/Applications/DeepSeek Harness.app/Contents/MacOS/DeepSeek Harness'
        ),
      },
      credentials,
      credentialsSource: credentials.path,
      dependencies: checks.dependencies,
      protocol: initialPromptMeta(),
      promptVersion: PROMPT_VERSION,
      defaultLimits: limits,
      hardLimits: HARD_LIMITS,
      checks,
      warnings,
      blockers,
      readyForInit: ready,
      note: 'preflight 只读：不创建 live、不启动 DSH、不读取/复制凭据内容、不开始倒计时。',
    });
    return ready ? 0 : 2;
  },

  async 'init-session'(flags) {
    const board = path.resolve(need(flags, 'board'));
    const live = assertSafeLivePath(need(flags, 'live'), board);
    const credentialSource =
      flags['credentials-source'] ??
      process.env.DSH_CREDENTIALS_SOURCE ??
      path.join(os.homedir(), '.dsh', '.credentials.yaml');
    try {
      const stat = await fs.stat(credentialSource);
      if (!stat.isFile() || stat.size === 0) {
        throw new CliError('credentials_unavailable', '凭据源不是非空文件');
      }
      await fs.access(credentialSource, fsConstants.R_OK);
    } catch (error) {
      if (error instanceof CliError) throw error;
      throw new CliError(
        'credentials_unavailable',
        `凭据源不可读（仅检查元数据）：${credentialSource}`
      );
    }
    const limitArgs = {};
    if (flags['session-seconds'] !== undefined) {
      limitArgs.sessionSeconds = positiveInt(flags['session-seconds'], 'session-seconds');
    }
    if (flags['receive-wait-seconds'] !== undefined) {
      limitArgs.receiveWaitSeconds = positiveInt(
        flags['receive-wait-seconds'],
        'receive-wait-seconds'
      );
    }
    if (flags['max-tool-calls'] !== undefined) {
      limitArgs.maxToolCalls = positiveInt(flags['max-tool-calls'], 'max-tool-calls');
    }
    if (flags['max-receive-calls'] !== undefined) {
      limitArgs.maxReceiveCalls = positiveInt(
        flags['max-receive-calls'],
        'max-receive-calls'
      );
    }
    if (flags['wait-receipt-seconds'] !== undefined) {
      limitArgs.waitReceiptSeconds = positiveInt(
        flags['wait-receipt-seconds'],
        'wait-receipt-seconds'
      );
    }
    const { config, state } = await initSession({
      liveDir: live,
      board,
      taskId: flags['task-id'] ?? DEFAULT_TASK_ID,
      limits: limitArgs,
      credentialsSource: credentialSource,
      dshExecutable: flags['dsh-executable'] ?? null,
      dshInstallDir: flags['dsh-install-dir'] ?? null,
      simulation: false,
    });
    printJson({
      ok: true,
      mode: 'real-single-dsh',
      taskId: config.taskId,
      recipient: config.recipient,
      board: config.board,
      liveDir: config.liveDir,
      decisionsDir: config.decisions,
      runtimeEvidenceDir: config.runtimeEvidence,
      limits: config.limits,
      phase: state.phase,
      dsh: {
        executable: config.dsh.executable,
        installDir: config.dsh.installDir,
        version: config.dsh.version,
        versionSource: config.dsh.versionSource,
      },
      credentialsSource: config.credentialsSource,
      credentialsCopied: false,
      dshStarted: false,
      countdownStarted: false,
      note:
        '已准备会话配置但未启动 DSH、未复制凭据、未开始倒计时。下一步由老墨本人运行 start。',
    });
    return 0;
  },

  async prompt(flags) {
    const session = await readSession(need(flags, 'live'));
    const prompt = initialPrompt({ recipient: session.recipient });
    if (flags.json) {
      printJson({
        ok: true,
        version: PROMPT_VERSION,
        sha256: sha256(prompt),
        meta: initialPromptMeta(),
        prompt,
      });
    } else {
      process.stdout.write(prompt);
      process.stderr.write(
        `\n[protocol-only; version=${PROMPT_VERSION}; sha256=${sha256(prompt)}]\n`
      );
    }
    return 0;
  },

  async start(flags) {
    const live = path.resolve(need(flags, 'live'));
    const session = await readSession(live);
    if (session.simulation === true) {
      throw new CliError(
        'simulation_not_startable',
        '该会话标记为离线模拟；真实入口不能启动演练会话'
      );
    }
    if (session.state.phase !== 'prepared') {
      throw new CliError(
        'not_startable',
        `会话阶段是 ${session.state.phase}，只能从 prepared 启动；新试验必须使用全新 live 目录`
      );
    }
    const freshness = await boardIsFreshForTrial(session.board);
    for (const [name, ok] of Object.entries(freshness)) {
      if (!ok) {
        throw new CliError(
          'board_not_fresh',
          `试用板在初始化后出现未预期的使用痕迹：${name}; 请勿把旧试验当作新试验`
        );
      }
    }
    const decisions = await readDecisionRecords(session);
    if (decisions.length > 0) {
      throw new CliError('start_refused', 'decisions 目录已有记录，拒绝启动');
    }
    try {
      const credentialStat = await fs.stat(session.credentialsSource);
      if (!credentialStat.isFile() || credentialStat.size === 0) {
        throw new Error('not a non-empty file');
      }
      await fs.access(session.credentialsSource, fsConstants.R_OK);
    } catch {
      throw new CliError(
        'credentials_unavailable',
        '启动前发现凭据源不可读（仅检查元数据）；未复制、未启动 DSH'
      );
    }
    if (!dependencyPresent()) {
      throw new CliError(
        'dependencies_missing',
        '缺少 mvp/node_modules 的 @modelcontextprotocol/server；先执行 npm ci'
      );
    }
    const readyTimeoutSeconds =
      flags['ready-timeout-seconds'] === undefined
        ? 120
        : positiveInt(flags['ready-timeout-seconds'], 'ready-timeout-seconds');
    if (readyTimeoutSeconds > 600) {
      throw new CliError('usage', '--ready-timeout-seconds 不能超过 600');
    }
    if (flags.foreground) {
      process.stderr.write(
        `[RL-007] 前台控制器将占用此终端，直到员工退出或被停止（最多 ${session.limits.sessionSeconds} 秒）。\n` +
          `[RL-007] 请保持该终端/持久后台任务不关闭；另开一个终端或工具调用运行 status / dispatch / wait / revise / finish / hold。\n` +
          `[RL-007] 状态目录：${live}\n`
      );
      const finalState = await runController(live, {
        logToConsole: true,
        mode: 'foreground',
      });
      process.stderr.write(
        `[RL-007] 前台控制器已退出：phase=${finalState.phase} endReason=${finalState.endReason}\n`
      );
      return finalState.phase === 'failed' ? 1 : 0;
    }
    const logFd = await fs.open(controllerLogPath(live), 'a', 0o600);
    let child;
    try {
      child = spawn(
        process.execPath,
        [path.join(here, 'session-controller.mjs'), '--live', live],
        {
          cwd: repoRoot,
          detached: true,
          stdio: ['ignore', logFd.fd, logFd.fd],
          env: { ...process.env },
        }
      );
    } finally {
      await logFd.close();
    }
    child.on('error', () => {});
    child.unref();
    if (!child.pid) {
      throw new CliError('controller_spawn_failed', '控制器进程未能创建');
    }
    const wait = await waitForReady(live, readyTimeoutSeconds);
    if (!wait.ready) {
      printJson({
        ok: false,
        controllerStarted: true,
        controllerPid: child.pid,
        ready: false,
        reason: wait.reason,
        status: wait.status,
        note:
          '控制器可能仍在运行。可运行 status 再查；未能确认员工等信前不要 dispatch。停止请用 hold 或 cleanup --stop-owned。',
      });
      return wait.status?.phase === 'failed' ? 1 : 4;
    }
    printJson({
      ok: true,
      controllerStarted: true,
      controllerPid: child.pid,
      controllerDetached: true,
      ready: true,
      prompt: initialPromptMeta(),
      status: wait.status,
      note:
        '单个 DSH 已启动，Proxy 已进入 receive 等待；未发送任何任务内容。接下来由老墨写任务材料并显式 dispatch。',
    });
    return 0;
  },

  async status(flags) {
    const status = await buildStatus(path.resolve(need(flags, 'live')));
    if (flags.json) printJson(status);
    else process.stdout.write(statusHuman(status));
    return 0;
  },

  async list(flags) {
    const session = await readSession(need(flags, 'live'));
    const root = path.resolve(session.board);
    const files = [];
    async function walk(relative) {
      const absolute = path.join(root, relative);
      const entries = await fs.readdir(absolute, { withFileTypes: true }).catch(() => []);
      for (const entry of entries) {
        const rel = relative ? `${relative}/${entry.name}` : entry.name;
        if (entry.name === '.DS_Store') continue;
        if (entry.isDirectory()) await walk(rel);
        else if (entry.isFile()) {
          const stat = await fs.stat(path.join(root, rel));
          files.push({ path: rel, bytes: stat.size });
        }
      }
    }
    await walk('');
    files.sort((left, right) => left.path.localeCompare(right.path));
    if (flags.json) {
      printJson({ ok: true, board: root, files });
    } else {
      for (const file of files) process.stdout.write(`${String(file.bytes).padStart(8)}  ${file.path}\n`);
    }
    return 0;
  },

  async show(flags) {
    const live = path.resolve(need(flags, 'live'));
    const session = await readSession(live);
    const requested = need(flags, 'path');
    const allowedRoots = [session.board, session.decisions, session.runtimeEvidence].map((root) =>
      path.resolve(root)
    );
    let candidate;
    if (path.isAbsolute(requested)) {
      candidate = path.resolve(requested);
      if (!allowedRoots.some((root) => isInside(candidate, root))) {
        throw new CliError(
          'path_not_allowed',
          'show 只允许试用板、decisions、runtime 内的文件；live 原始区与凭据不在其中'
        );
      }
    } else {
      const inside = path.resolve(session.board, requested);
      if (!isInside(inside, session.board)) {
        throw new CliError('path_not_allowed', '相对路径不能离开试用板');
      }
      candidate = inside;
    }
    let realCandidate;
    try {
      realCandidate = await fs.realpath(candidate);
    } catch {
      throw new CliError('file_not_found', `文件不存在：${requested}`);
    }
    const realRoots = await Promise.all(
      allowedRoots.map(async (root) => {
        try {
          return await fs.realpath(root);
        } catch {
          return root;
        }
      })
    );
    if (!realRoots.some((root) => isInside(realCandidate, root))) {
      throw new CliError('path_not_allowed', '路径经符号链接越出了允许的根目录');
    }
    const stat = await fs.stat(realCandidate);
    if (!stat.isFile()) throw new CliError('not_a_file', 'show 只读取普通文件');
    const maxBytes =
      flags['max-bytes'] === undefined
        ? 200000
        : nonNegativeInt(flags['max-bytes'], 'max-bytes');
    const raw = await fs.readFile(realCandidate);
    const shown = maxBytes === 0 ? raw.length : Math.min(raw.length, maxBytes);
    const body = raw.subarray(0, shown).toString('utf8');
    const meta = {
      path: path.relative(session.board, realCandidate).split(path.sep).join('/'),
      absolutePath: realCandidate,
      bytes: raw.length,
      shownBytes: shown,
      sha256: sha256(raw),
      truncated: shown < raw.length,
    };
    if (flags.json) {
      printJson({ ok: true, ...meta, content: body });
    } else {
      process.stdout.write(body);
      if (shown < raw.length) {
        process.stderr.write(`\n[truncated: showing ${shown} of ${raw.length} bytes]\n`);
      }
      process.stderr.write(
        `\n[${meta.path}; ${meta.bytes} bytes; sha256=${meta.sha256}]\n`
      );
    }
    return 0;
  },

  async dispatch(flags) {
    const live = path.resolve(need(flags, 'live'));
    const session = await readSession(live);
    const waiting = await readJsonIf(
      path.join(live, 'proxy-runtime', 'proxy-waiting.json'),
      null
    );
    if (
      session.state.phase !== 'running' ||
      waiting?.state !== 'waiting' ||
      !(waiting.receiveIndex >= 1) ||
      !(waiting.pid && processAlive(waiting.pid))
    ) {
      throw new CliError(
        'employee_not_waiting',
        '真实员工当前没有处于 receive 等待；请先 status 确认，或等待员工重新进入 receive。未发信。'
      );
    }
    const result = await dispatchTask({
      liveDir: live,
      material: need(flags, 'material'),
      reason: flags.reason ?? '初始派工（老墨显式发送）',
      evidence: flags.evidence ?? [],
      signalId: flags['signal-id'] ?? null,
    });
    printJson(
      outputAction(result, {
        action: 'dispatch',
        reason: flags.reason ?? '初始派工（老墨显式发送）',
        materialArgument: flags.material,
        note:
          '信已保存，未自动决定/验收。请用 wait 等该轮回执；看稿后由老墨另行显式 revise/finish/hold。',
      })
    );
    return 0;
  },

  async wait(flags) {
    const live = path.resolve(need(flags, 'live'));
    const round = positiveInt(need(flags, 'round'), 'round');
    let session = await readSession(live);
    const waitStartedAt = Date.now();
    const timeoutSeconds =
      flags['timeout-seconds'] === undefined
        ? session.limits.waitReceiptSeconds
        : positiveInt(flags['timeout-seconds'], 'timeout-seconds');
    let deadline = Date.now() + timeoutSeconds * 1000;
    if (session.state.deadlineEpoch) {
      deadline = Math.min(deadline, session.state.deadlineEpoch);
    }
    for (;;) {
      session = await readSession(live);
      const proxyState = await readProxyState(live);
      let records;
      let ledger;
      try {
        records = await readDecisionRecords(session);
        ledger = deriveLedger(records);
      } catch (error) {
        throw new CliError(
          'ledger_unreadable',
          `决定记录无法读取：${String(error?.message ?? error)}`
        );
      }
      const work = ledger.latestWork;
      if (!work) {
        throw new CliError('no_work_authorized', '尚未派工；没有可等待的当前轮');
      }
      if (work.outgoing.round !== round) {
        printJson({
          ok: false,
          status: 'round_is_not_current',
          requestedRound: round,
          currentRound: work.outgoing.round,
          waited: false,
          decisionMade: false,
          note: '只等待当前已授权轮次；未发信、未改变决定。',
        });
        return 3;
      }
      const delivery = await checkDelivery(session, proxyState, work);
      if (delivery.valid) {
        printJson({
          ok: true,
          status: 'delivery_complete',
          round,
          waitedMs: Date.now() - waitStartedAt,
          timedOut: false,
          decisionMade: false,
          note: '报告与回执已齐全且一致；这只是等待结果，不是验收。请老墨看原文后亲自决定。',
          delivery: {
            valid: true,
            code: null,
            checks: delivery.checks,
            reviewedVersion: delivery.reviewedVersion,
          },
        });
        return 0;
      }
      if (ledger.terminal) {
        printJson({
          ok: false,
          status: 'session_terminal',
          round,
          currentRound: work.outgoing.round,
          terminal: summarizeLedger(ledger).terminal,
          delivery: {
            valid: false,
            code: delivery.code,
            message: delivery.message,
          },
          decisionMade: false,
          note: '会话已有收工/挂起记录，等待结束；没有把未完整交付当作通过。',
        });
        return 3;
      }
      if (['ended', 'held', 'failed'].includes(session.state.phase)) {
        printJson({
          ok: false,
          status: 'session_stopped',
          round,
          currentRound: work.outgoing.round,
          phase: session.state.phase,
          endReason: session.state.endReason ?? null,
          delivery: {
            valid: false,
            code: delivery.code,
            message: delivery.message,
          },
          decisionMade: false,
          note: '会话已停止而报告/回执仍不完整；未自动验收。可收集证据并挂起。',
        });
        return 3;
      }
      if (Date.now() >= deadline) {
        printJson({
          ok: false,
          status: 'timeout',
          round,
          currentRound: work.outgoing.round,
          timedOut: true,
          decisionMade: false,
          delivery: {
            valid: false,
            code: delivery.code,
            message: delivery.message,
          },
          note: '等待超时；没有发信、没有改变任何决定、没有把超时当作通过。会话可能仍在运行。',
        });
        return 2;
      }
      await sleep(250);
    }
  },

  async revise(flags) {
    const result = await decideTask({
      liveDir: path.resolve(need(flags, 'live')),
      action: 'revise',
      round: positiveInt(need(flags, 'round'), 'round'),
      material: need(flags, 'material'),
      reason: need(flags, 'reason'),
      evidence: flags.evidence ?? [],
      signalId: flags['signal-id'] ?? null,
    });
    printJson(
      outputAction(result, {
        action: 'revise',
        reason: flags.reason,
        note:
          '已发下一轮工作信；未自动继续。请在员工交付新一轮后再次由老墨看稿决定。',
      })
    );
    return 0;
  },

  async finish(flags) {
    const result = await decideTask({
      liveDir: path.resolve(need(flags, 'live')),
      action: 'finish',
      round: positiveInt(need(flags, 'round'), 'round'),
      material: need(flags, 'material'),
      decision: need(flags, 'decision'),
      reason: need(flags, 'reason'),
      evidence: flags.evidence ?? [],
      signalId: flags['signal-id'] ?? null,
    });
    printJson(
      outputAction(result, {
        action: 'finish',
        reason: flags.reason,
        note:
          '已记录收工决定并发送 finish 信；决定仅对已交付轮次生效。请继续查看员工是否写 close-ack 并退出；脚本不代签、不自动宣布全案通过。',
      })
    );
    return 0;
  },

  async hold(flags) {
    const result = await holdTask({
      liveDir: path.resolve(need(flags, 'live')),
      round: flags.round === undefined ? null : positiveInt(flags.round, 'round'),
      reason: need(flags, 'reason'),
      evidence: flags.evidence ?? [],
      signalId: flags['signal-id'] ?? null,
    });
    printJson(
      outputAction(result, {
        action: 'hold',
        reason: flags.reason,
        note:
          '已记录挂起并写入停止请求；没有 finish 信、没有通过决定。控制器会停止本轮员工；随后请 collect，再决定是否 cleanup --purge-live。',
      })
    );
    return 0;
  },

  async decisions(flags) {
    const session = await readSession(need(flags, 'live'));
    const records = await readDecisionRecords(session);
    let ledger;
    let ledgerError = null;
    try {
      ledger = deriveLedger(records);
    } catch (error) {
      ledger = null;
      ledgerError = String(error?.message ?? error);
    }
    const rejections = await readRejectionLog(session);
    if (flags.json) {
      printJson({
        ok: true,
        ledger: summarizeLedger(ledger),
        ledgerError,
        records: records.map(decisionSummaryLine),
        rejectionCount: rejections.length,
        rejections: rejections.slice(-20),
      });
    } else {
      if (records.length === 0) {
        process.stdout.write('尚无决定记录。\n');
      } else {
        for (const record of records) {
          process.stdout.write(
            `${record.sequence}\t${record.action}\t${record.signalId}\t` +
              `${record.acceptance ?? ''}\t${record.decider?.label ?? ''}\t` +
              `${record.outgoing?.letterId ?? '-'}\t${record.createdAt}\n`
          );
        }
        if (ledger) {
          process.stdout.write(
            `当前：收工=${ledger.accepted} 挂起=${ledger.held} 最新工作轮=${ledger.latestWork?.outgoing?.round ?? '无'} 拒绝记录=${rejections.length}\n`
          );
        }
      }
    }
    return 0;
  },

  async log(flags) {
    const live = path.resolve(need(flags, 'live'));
    await readSession(live);
    const lines =
      flags.lines === undefined ? 80 : positiveInt(flags.lines, 'lines');
    if (lines > 1000) throw new CliError('usage', '--lines 不能超过 1000');
    const raw = await readIf(controllerLogPath(live), '');
    const all = raw.split('\n').filter((line) => line !== '');
    const tail = all.slice(-lines);
    if (flags.json) printJson({ ok: true, path: controllerLogPath(live), lines: tail });
    else process.stdout.write(`${tail.join('\n')}${tail.length ? '\n' : ''}`);
    return 0;
  },

  async collect(flags) {
    const result = await collectEvidence({
      liveDir: need(flags, 'live'),
      replace: flags.replace === true,
    });
    printJson({
      ok: true,
      ...result,
      formalConclusion: 'pending-old-mo',
      note: '已收集脱敏运行证据并做结构审计；审计不是验收结论，正式结论仍由老墨写 review.md。',
    });
    return 0;
  },

  async cleanup(flags) {
    const live = path.resolve(need(flags, 'live'));
    let session = await readSession(live);
    let state = session.state;
    const log = [];
    const alive = (pid) => pid && processAlive(pid) === true;
    const overlayPath = path.join(live, 'dsh-mcp-overlay.yml');
    const controllerScript = path.join(here, 'session-controller.mjs');
    const studyScript = path.join(here, 'study.mjs');
    const isOwnedDsh = (pid) => commandHas(pid, overlayPath);
    const isOwnedController = (pid) => {
      const command = readPidCommand(pid);
      if (!command) return false;
      const namesLive =
        command.includes(live) || command.includes(path.basename(live));
      const namesScript =
        command.includes(controllerScript) ||
        command.includes(studyScript) ||
        command.includes('session-controller.mjs') ||
        command.includes('study.mjs');
      if (!namesLive || !namesScript) return false;
      if (command.includes('session-controller.mjs') || command.includes(controllerScript)) {
        return command.includes('--live');
      }
      // Foreground mode is the old墨's `study.mjs start --live ...` process.
      return command.includes('study.mjs') && /\bstart\b/.test(command);
    };
    const isOwnedProxy = (pid) => commandHas(pid, proxyPath);
    const discoverProxyPid = async (candidateState) => {
      const candidates = new Set();
      if (Number.isInteger(candidateState?.proxyPid)) {
        candidates.add(candidateState.proxyPid);
      }
      try {
        const waiting = await readJsonIf(
          path.join(live, 'proxy-runtime', 'proxy-waiting.json'),
          null
        );
        if (Number.isInteger(waiting?.pid)) candidates.add(waiting.pid);
      } catch {
        // The waiting file is optional after a kill.
      }
      const rawEvents = await readIf(
        path.join(live, 'proxy-runtime', 'proxy-events.jsonl'),
        ''
      );
      for (const line of rawEvents.split('\n').reverse()) {
        if (!line.trim()) continue;
        try {
          const event = JSON.parse(line);
          if (Number.isInteger(event.pid)) candidates.add(event.pid);
        } catch {
          // Ignore a malformed line; never use it as process identity.
        }
      }
      for (const pid of candidates) {
        if (alive(pid) && isOwnedProxy(pid)) return pid;
      }
      return null;
    };
    const waitForGone = async (pid, ms) => {
      const until = Date.now() + ms;
      while (Date.now() < until) {
        if (!alive(pid)) return true;
        await sleep(200);
      }
      return !alive(pid);
    };
    const signalVerified = async (pid, verify, label, signal = 'SIGTERM') => {
      if (!alive(pid)) return { label, pid, wasAlive: false };
      if (!verify(pid)) {
        throw new CliError(
          'process_not_owned',
          `${label} PID ${pid} 的命令行不再能确认属于本次试验；拒绝发送信号`
        );
      }
      try {
        process.kill(pid, signal);
      } catch (error) {
        throw new CliError(
          'signal_failed',
          `${label} PID ${pid} 发送 ${signal} 失败：${error.message}`
        );
      }
      log.push(`${label} pid=${pid} sent ${signal}`);
      return { label, pid, wasAlive: true, signal };
    };

    const controllerPid = state.controllerPid;
    const dshPid = state.dshPid;
    const proxyPid = await discoverProxyPid(state);
    const before = {
      controller: alive(controllerPid),
      dsh: alive(dshPid),
      proxy: alive(proxyPid),
    };
    if (
      (before.controller || before.dsh || before.proxy) &&
      !flags['stop-owned']
    ) {
      throw new CliError(
        'run_still_active',
        '本次试验仍有记录在案的进程存活；先用 hold 正常停止，或明确运行 cleanup --stop-owned。未清理任何东西。'
      );
    }
    if (flags['stop-owned']) {
      if (alive(controllerPid)) {
        await signalVerified(controllerPid, isOwnedController, 'controller');
        if (!(await waitForGone(controllerPid, 8000))) {
          await signalVerified(controllerPid, isOwnedController, 'controller', 'SIGKILL');
          if (!(await waitForGone(controllerPid, 3000))) {
            throw new CliError(
              'process_still_alive',
              'controller 在 SIGKILL 后仍存活；未继续清理，请人工核对'
            );
          }
        }
      }
      if (alive(dshPid)) {
        await signalVerified(dshPid, isOwnedDsh, 'DSH');
        if (!(await waitForGone(dshPid, 5000))) {
          await signalVerified(dshPid, isOwnedDsh, 'DSH', 'SIGKILL');
          if (!(await waitForGone(dshPid, 2000))) {
            throw new CliError(
              'process_still_alive',
              'DSH 在 SIGKILL 后仍存活；未继续清理，请人工核对'
            );
          }
        }
      }
      if (alive(proxyPid)) {
        await signalVerified(proxyPid, isOwnedProxy, 'proxy');
        if (!(await waitForGone(proxyPid, 4000))) {
          await signalVerified(proxyPid, isOwnedProxy, 'proxy', 'SIGKILL');
          await waitForGone(proxyPid, 2000);
        }
      }
    }
    // Wait briefly for the controller's final state write if it was
    // signalled above.
    await sleep(300);
    session = await readSession(live);
    state = session.state;
    if (alive(state.dshPid)) {
      throw new CliError(
        'process_still_alive',
        '记录在案的 DSH 进程仍存活；未清理凭据副本或删除 live 目录'
      );
    }
    const remainingProxyPid = await discoverProxyPid(state);
    if (alive(remainingProxyPid)) {
      if (!flags['stop-owned'] || !isOwnedProxy(remainingProxyPid)) {
        throw new CliError(
          'process_still_alive',
          '记录在案的 Proxy 进程仍存活且无法确认归属；未继续清理'
        );
      }
      await signalVerified(remainingProxyPid, isOwnedProxy, 'proxy');
      await waitForGone(remainingProxyPid, 4000);
    }
    const controllerStillAlive = alive(state.controllerPid ?? state.controllerPidFinal);
    if (controllerStillAlive) {
      throw new CliError(
        'process_still_alive',
        '控制器进程仍存活；请稍后重查 status，未删除 live 目录'
      );
    }
    const privateDir = path.dirname(credentialsCopyPath(live));
    let credentialsRemoved = false;
    try {
      await fs.rm(privateDir, { recursive: true, force: true });
      credentialsRemoved = !(await pathExists(credentialsCopyPath(live)));
    } catch (error) {
      throw new CliError(
        'credentials_cleanup_failed',
        `凭据副本清理失败：${error.message}`
      );
    }
    // A stale controller lock is removable only after no controller is alive.
    const lockPath = path.join(live, 'control', 'controller.lock');
    if (await pathExists(lockPath)) await fs.rm(lockPath, { force: true });
    let stateUpdated = false;
    if (
      flags['stop-owned'] &&
      ['starting', 'running', 'ready'].includes(state.phase) &&
      !alive(state.controllerPid)
    ) {
      const updated = {
        ...state,
        phase: 'ended',
        endReason: 'cleanup_stop_owned',
        endedAtEpoch: Date.now(),
        controllerPid: null,
        credentialsCopyPresent: false,
        credentialsRemovedAtEpoch: Date.now(),
      };
      await writeJson(path.join(live, STATE_FILE), updated);
      state = updated;
      stateUpdated = true;
    }
    let collected = null;
    if (flags['purge-live']) {
      collected =
        (await readJsonIf(path.join(live, 'control', 'collected.json'), null)) ??
        (await readJsonIf(path.join(session.runtimeEvidence, 'run-summary.json'), null));
      if (!collected) {
        throw new CliError(
          'collect_first',
          '尚未运行 collect；为避免丢失原始证据，拒绝 --purge-live'
        );
      }
      if (collected.sessionId && collected.sessionId !== session.sessionId) {
        throw new CliError(
          'evidence_session_mismatch',
          '收集到的证据属于另一个会话；拒绝 --purge-live'
        );
      }
      const base = path.basename(live);
      if (!base.startsWith('squid-relay-rl007-')) {
        throw new CliError(
          'unsafe_purge_path',
          '为安全起见，--purge-live 只删除名称以 squid-relay-rl007- 开头的专用 live 目录'
        );
      }
      if (
        isInside(live, repoRoot) ||
        isInside(live, session.board) ||
        live === path.dirname(session.board) ||
        live === path.dirname(path.dirname(session.board))
      ) {
        throw new CliError('unsafe_purge_path', 'live 目录位于工程或证据范围内；拒绝删除');
      }
      await fs.rm(live, { recursive: true, force: true });
      if (await pathExists(live)) {
        throw new CliError('purge_failed', 'live 目录仍存在；请人工核对');
      }
    }
    printJson({
      ok: true,
      liveDir: live,
      stoppedProcesses: flags['stop-owned'] === true,
      processStatesBefore: before,
      actions: log,
      credentialsRemoved,
      liveKept: !flags['purge-live'],
      liveRemoved: flags['purge-live'] === true,
      stateUpdated,
      evidenceRetained: {
        board: session.board,
        decisions: session.decisions,
        runtimeEvidence: session.runtimeEvidence,
      },
      note:
        '仅清理了经命令行确认归属的本次进程、凭据副本和（在已 collect 后明确要求的）专用 live 目录；未改试用板、决定、runtime 证据或验收结论。',
    });
    return 0;
  },
};

async function main() {
  const parsed = parseArgv(process.argv.slice(2));
  const { command, flags, evidence } = parsed;
  if (command === 'help') {
    process.stdout.write(USAGE);
    return 0;
  }
  if (flags.help) {
    process.stdout.write(USAGE);
    return 0;
  }
  // Every evidence-taking command receives the accumulated repeated option.
  const withEvidence = { ...flags, evidence };
  const handler = handlers[command];
  if (!handler) throw new CliError('usage', `unsupported command: ${command}`);
  return await handler(withEvidence);
}

if (
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
  main()
    .then((exitCode) => {
      process.exitCode = exitCode ?? 0;
    })
    .catch((error) => {
      const code =
        error instanceof DecisionError || error instanceof CliError
          ? error.code
          : error?.code ?? 'error';
      printJson({
        ok: false,
        error: {
          code,
          message: String(error?.message ?? error),
          ...(error instanceof DecisionError && error.details
            ? { details: error.details }
            : {}),
        },
        note:
          code === 'signal_conflict' || code === 'session_terminal' || code === 'round_is_not_current'
            ? '拒绝已留痕（如适用）；没有自动重试、改绑、重启或验收。'
            : '命令未完成；未自动重试或推进。',
      });
      if (process.env.RL007_DEBUG === '1' && error?.stack) {
        process.stderr.write(`${error.stack}\n`);
      }
      process.exitCode = 1;
    });
}
