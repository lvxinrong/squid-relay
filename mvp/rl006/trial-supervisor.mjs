#!/usr/bin/env node
// RL-006 scripted trial supervisor. It is NOT the Relay messenger and NOT the
// real superior. It applies the structural preset rules in rules.mjs, writes
// clearly labelled drill reviews, performs one board-only edit probe before
// the single revision request, and sends the single scripted finish decision.
// It never starts/stops a DSH client or Proxy, never judges report quality
// beyond the preset rules, and never claims 老墨/院长 acceptance.

import { createHash, randomBytes } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import {
  LETTER_IDS,
  PILOT_RECIPIENT,
  PILOT_TASK_ID,
  SCRIPTED_DECISION,
  SCRIPTED_DISCLAIMER,
  SCRIPTED_SUPERVISOR,
} from './config.mjs';
import {
  REQUIRED_REFS,
  checkDraftCard,
  checkRevisionCard,
  validateCloseAck,
  validateReceipt,
} from './rules.mjs';
import {
  pilotPendingLetters,
  readPilotLetters,
  readProxyState,
  savePilotLetter,
} from './messenger.mjs';

const sha256 = (text) => createHash('sha256').update(text).digest('hex');
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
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
async function readIf(filePath, fallback = null) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return fallback;
    throw error;
  }
}
async function readJsonIf(filePath, fallback = null) {
  const raw = await readIf(filePath);
  return raw === null ? fallback : JSON.parse(raw);
}
async function readJsonlIf(filePath) {
  const raw = await readIf(filePath);
  if (raw === null) return [];
  return raw
    .split('\n')
    .filter((line) => line.trim())
    .map((line) => JSON.parse(line));
}
async function writeAtomic(filePath, content, mode = 0o600) {
  const tmp = `${filePath}.tmp-${process.pid}-${Date.now()}-${Math.random()
    .toString(16)
    .slice(2)}`;
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  const handle = await fs.open(tmp, 'w', mode);
  try {
    await handle.writeFile(content, 'utf8');
    await handle.sync();
  } finally {
    await handle.close();
  }
  await fs.rename(tmp, filePath);
}
async function walkFiles(root, base = root) {
  let entries = [];
  try {
    entries = await fs.readdir(root, { withFileTypes: true });
  } catch (error) {
    if (error?.code === 'ENOENT') return [];
    throw error;
  }
  const files = [];
  for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
    const full = path.join(root, entry.name);
    if (entry.isDirectory()) files.push(...(await walkFiles(full, base)));
    else files.push(path.relative(base, full));
  }
  return files;
}

const args = parseArgs(process.argv.slice(2));
if (!args.pilot || !args['run-dir']) {
  console.error('--pilot and --run-dir are required');
  process.exit(2);
}
const pilot = path.resolve(args.pilot);
const runDir = path.resolve(args['run-dir']);
const runtimeDir = path.join(runDir, 'runtime');
const proxyRuntimeDir = path.join(runDir, 'proxy-runtime');
const eventsPath = path.join(runtimeDir, 'supervisor-events.jsonl');
const resultPath = path.join(runtimeDir, 'supervisor-result.json');
const readyPath = path.join(runtimeDir, 'supervisor-ready.json');
const dshEventsPath = path.join(runDir, 'observed', 'dsh-events-observed.jsonl');
const conditionTimeoutSeconds = Number(args['condition-timeout-seconds'] ?? 180);
const conditionTimeoutMs = Math.round(conditionTimeoutSeconds * 1000);
const boardProbeSeconds = Number(args['board-probe-seconds'] ?? 5);
const supervisorId = 'supervisor-rl006';
const overallDeadline = Date.now() + conditionTimeoutMs;

async function appendEvent(event) {
  await fs.mkdir(runtimeDir, { recursive: true, mode: 0o700 });
  await fs.appendFile(
    eventsPath,
    `${JSON.stringify({
      ts: new Date().toISOString(),
      epochMs: Date.now(),
      pid: process.pid,
      supervisorId,
      ...event,
    })}\n`,
    'utf8'
  );
}
async function appendDecision(record) {
  await fs.appendFile(
    path.join(pilot, 'decisions-log.jsonl'),
    `${JSON.stringify({
      at: new Date().toISOString(),
      atEpoch: Date.now(),
      actor: SCRIPTED_SUPERVISOR,
      scriptedRehearsal: true,
      realSuperiorAcceptance: false,
      ...record,
    })}\n`,
    'utf8'
  );
}
async function waitUntil(check, message) {
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() >= overallDeadline) throw new Error(message);
    await sleep(100);
  }
}
async function waitForFile(filePath, message) {
  return waitUntil(async () => (await readIf(filePath)) !== null, message);
}
async function readWaiting() {
  return readJsonIf(path.join(proxyRuntimeDir, 'proxy-waiting.json'), null);
}
async function waitForWaiting(receiveIndex) {
  return waitUntil(
    async () => {
      const waiting = await readWaiting();
      return waiting?.state === 'waiting' && waiting.receiveIndex === receiveIndex
        ? waiting
        : null;
    },
    `employee did not enter receiveIndex ${receiveIndex} waiting`
  );
}
async function dshToolCallCount() {
  const events = await readJsonlIf(dshEventsPath);
  return events.filter((record) => record.event?.type === 'tool_call').length;
}
async function waitForReceipt(receiptRelative, expected) {
  let raw = null;
  let parsed = null;
  let check = null;
  await waitUntil(
    async () => {
      raw = await readIf(path.join(pilot, receiptRelative));
      if (raw === null) return false;
      try {
        parsed = JSON.parse(raw);
      } catch {
        return false;
      }
      check = validateReceipt(parsed, expected);
      return check.valid;
    },
    `receipt ${receiptRelative} was not valid before timeout`
  );
  return { parsed, check, sha256: sha256(raw) };
}

async function main() {
  await fs.mkdir(runtimeDir, { recursive: true, mode: 0o700 });
  await fs.mkdir(proxyRuntimeDir, { recursive: true, mode: 0o700 });
  await fs.mkdir(path.join(runDir, 'observed'), { recursive: true, mode: 0o700 });
  const taskPath = path.join(pilot, 'task.md');
  const taskTextBefore = await readIf(taskPath);
  if (taskTextBefore === null) throw new Error('pilot/task.md is missing');
  for (const relative of [
    'report.md',
    'report-v2.md',
    'outbox/receipt-001.json',
    'outbox/receipt-002.json',
    'outbox/close-ack.json',
    'review-v1.md',
    'review.md',
    'decisions-log.jsonl',
  ]) {
    if ((await readIf(path.join(pilot, relative))) !== null) {
      throw new Error(`pilot already contains ${relative}; refusing to run`);
    }
  }
  const { letters: existingLetters } = await readPilotLetters(pilot);
  if (existingLetters.length > 0) throw new Error('pilot inbox is not empty');
  const protectedFiles = await walkFiles(path.join(pilot, 'evidence'));
  const protectedHashes = {};
  for (const relative of protectedFiles) {
    protectedHashes[relative] = sha256(
      await fs.readFile(path.join(pilot, 'evidence', relative))
    );
  }
  protectedHashes['../task.md'] = sha256(taskTextBefore);

  const bindings = {
    version: 1,
    recipient: PILOT_RECIPIENT,
    tasks: [
      {
        taskId: PILOT_TASK_ID,
        workRounds: [
          { round: 1, material: 'task.md' },
          { round: 2, material: 'review-v1.md' },
        ],
        finish: {
          round: 2,
          material: 'review.md',
          decision: SCRIPTED_DECISION,
        },
      },
    ],
  };
  await writeAtomic(
    path.join(proxyRuntimeDir, 'task-bindings.json'),
    `${JSON.stringify(bindings, null, 2)}\n`
  );
  await appendEvent({
    event: 'supervisor_armed',
    taskId: PILOT_TASK_ID,
    scripted: true,
    realSuperiorAcceptance: false,
    conditionTimeoutMs,
    boardProbeSeconds,
    bindings,
  });
  await writeAtomic(
    readyPath,
    `${JSON.stringify(
      {
        armEpoch: Date.now(),
        supervisorId,
        pid: process.pid,
        pilot,
        proxyRuntimeDir,
        taskId: PILOT_TASK_ID,
        recipient: PILOT_RECIPIENT,
        scripted: true,
      },
      null,
      2
    )}\n`
  );

  const initialLetter = {
    kind: 'work',
    taskId: PILOT_TASK_ID,
    round: 1,
    letterId: LETTER_IDS.initial,
    material: 'task.md',
    recipient: PILOT_RECIPIENT,
  };
  const initialSaved = await savePilotLetter({
    pilotDir: pilot,
    letter: initialLetter,
    sender: SCRIPTED_SUPERVISOR,
    tempDir: proxyRuntimeDir,
  });
  initialSaved.savedAtEpoch = Date.now();
  await appendEvent({
    event: 'letter_saved',
    letterId: LETTER_IDS.initial,
    kind: 'work',
    round: 1,
    fileName: initialSaved.fileName,
    created: initialSaved.created,
    savedAtEpoch: Date.now(),
  });

  await waitForFile(path.join(pilot, 'report.md'), 'report.md was not saved');
  const receipt1 = await waitForReceipt('outbox/receipt-001.json', {
    taskId: PILOT_TASK_ID,
    round: 1,
    letterId: LETTER_IDS.initial,
    material: 'task.md',
    reportPath: 'report.md',
    sessionAlias: PILOT_RECIPIENT,
  });
  const reportV1Text = await readIf(path.join(pilot, 'report.md'));
  const draftRule = checkDraftCard(reportV1Text);
  const reportV1Sha256 = sha256(reportV1Text);
  await appendEvent({
    event: 'draft_received',
    reportPath: 'report.md',
    reportSha256: reportV1Sha256,
    receiptSha256: receipt1.sha256,
    receiptChecks: receipt1.check.checks,
    draftRule,
    receivedAtEpoch: Date.now(),
  });

  const waitingAfterDraft = await waitForWaiting(2);
  await appendEvent({
    event: 'employee_waiting_after_draft',
    waiting: waitingAfterDraft,
  });

  // Board-only probe: change a board file that is not letter material and do
  // not send any mail. The employee must remain on its waiting receive.
  const boardNotePath = path.join(pilot, 'board-note.md');
  const boardNoteBefore = await readIf(boardNotePath);
  if (boardNoteBefore === null) throw new Error('pilot/board-note.md is missing');
  const boardHashBefore = sha256(boardNoteBefore);
  const reportHashBeforeProbe = sha256(
    await readIf(path.join(pilot, 'report.md'))
  );
  const outboxBeforeProbe = (
    await fs.readdir(path.join(pilot, 'outbox')).catch(() => [])
  ).sort();
  const toolCallsBeforeProbe = await dshToolCallCount();
  const probeToken = `RL006-BOARD-PROBE-${Date.now()}-${randomBytes(6).toString('hex')}`;
  await fs.appendFile(
    boardNotePath,
    `\n板面探针（${new Date().toISOString()}）：${probeToken}\n只改此文件，不发信。\n`,
    'utf8'
  );
  const boardHashAfterEdit = sha256(await readIf(boardNotePath));
  const probeStartedAtEpoch = Date.now();
  await sleep(Math.round(boardProbeSeconds * 1000));
  const waitingAfterProbe = await readWaiting();
  const toolCallsAfterProbe = await dshToolCallCount();
  const outboxAfterProbe = (
    await fs.readdir(path.join(pilot, 'outbox')).catch(() => [])
  ).sort();
  const boardProbe = {
    probeToken,
    boardNotePath: 'board-note.md',
    boardHashBefore,
    boardHashAfterEdit,
    boardChangedBySupervisor: boardHashBefore !== boardHashAfterEdit,
    startedAtEpoch: probeStartedAtEpoch,
    endedAtEpoch: Date.now(),
    waitedMs: Date.now() - probeStartedAtEpoch,
    letterSentDuringProbe: false,
    waitingBefore: waitingAfterDraft,
    waitingAfter: waitingAfterProbe,
    waitingCallUnchanged:
      waitingAfterDraft?.callId === waitingAfterProbe?.callId &&
      waitingAfterDraft?.receiveIndex === waitingAfterProbe?.receiveIndex,
    dshToolCallsBefore: toolCallsBeforeProbe,
    dshToolCallsAfter: toolCallsAfterProbe,
    dshToolCallsUnchanged: toolCallsBeforeProbe === toolCallsAfterProbe,
    reportHashBeforeProbe,
    reportHashAfterProbe: sha256(await readIf(path.join(pilot, 'report.md'))),
    outboxBeforeProbe,
    outboxAfterProbe,
    outboxUnchanged: JSON.stringify(outboxBeforeProbe) === JSON.stringify(outboxAfterProbe),
    noReportV2: (await readIf(path.join(pilot, 'report-v2.md'))) === null,
    newWorkTriggered: false,
  };
  boardProbe.newWorkTriggered = !(
    boardProbe.boardChangedBySupervisor &&
    boardProbe.waitingCallUnchanged &&
    boardProbe.dshToolCallsUnchanged &&
    boardProbe.reportHashBeforeProbe === boardProbe.reportHashAfterProbe &&
    boardProbe.outboxUnchanged &&
    boardProbe.noReportV2
  );
  await appendEvent({ event: 'board_only_probe', ...boardProbe });
  if (boardProbe.newWorkTriggered) {
    throw new Error('board-only edit triggered new work or did not stay waiting');
  }

  const generatedRevisionAt = Date.now();
  const failedDraftChecks = Object.entries(draftRule.checks)
    .filter(([, value]) => !value)
    .map(([key]) => key);
  const revisionMaterial = [
    '# RL-006 · 初稿复核与修订要求（脚本演练）',
    '',
    `任务号：${PILOT_TASK_ID}`,
    '轮次：2',
    '材料版本：1',
    `信件编号：${LETTER_IDS.revision}`,
    `收件别名：${PILOT_RECIPIENT}`,
    '材料：review-v1.md',
    `生成时间：${new Date(generatedRevisionAt).toISOString()}`,
    '',
    '**声明：本材料由脚本演练的试验上级按预设结构规则发出，仅验证流程；不是老墨/院长的真实验收，也不是真实质量评审。**',
    '',
    '## 初稿记录',
    '',
    '- 初稿 `report.md` 与通知 `outbox/receipt-001.json` 已落盘。',
    `- 初稿正文结构规则核对：${draftRule.valid ? '通过' : '未全部通过'}${
      failedDraftChecks.length ? `（未通过项：${failedDraftChecks.join(', ')}）` : ''
    }。`,
    '- 员工在初稿后仍在等待下一封信；只改板面文件的探针没有触发新工作。',
    '',
    '## 本次唯一修订要求',
    '',
    '1. **保留 `report.md` 原样不动**，不要把第二版写回 v1。',
    '2. 写 `report-v2.md`：保留初稿的四个小节（`等信`、`未接单`、`已交付但断线`、`需上级判断`）及判断内容，并新增 `## 5. 证据出处`。',
    '3. 在 `证据出处` 中逐项列出下列本地证据（路径要写全；不得编造路径）：',
    ...REQUIRED_REFS.map((ref) => `   - \`${ref}\``),
    '4. **必须明确写出 B 在 A 断线后仍能工作的证据引用**，至少写出：',
    '',
    '   - `evidence/refs/RL-005-B2-report.json`',
    '   - `evidence/refs/RL-005-B2-receipt.json`',
    '   - 并指出 `evidence/refs/RL-005-status-after-b-new-task.json` 中 B 的 `work.counts.reportsOnDisk=2` 与 `connection.proxy.status="running_waiting"`。',
    '',
    '5. 保留对状态的区分：工作状态与连接状态分开；Proxy 退出不能推断 DSH 会话退出；已交付仍待验收。全卡仍控制在一页内（不超过 4000 个字符、120 行）。',
    '6. 写 `outbox/receipt-002.json`：',
    '',
    '```json',
    JSON.stringify(
      {
        taskId: PILOT_TASK_ID,
        round: 2,
        letterId: LETTER_IDS.revision,
        material: 'review-v1.md',
        reportPath: 'report-v2.md',
        sessionAlias: PILOT_RECIPIENT,
      },
      null,
      2
    ),
    '```',
    '',
    '7. 写完第二版和回执后**不要结束**；继续调用 `mcp__relay__receive`（参数 `{}`）等下一封。',
    '',
  ].join('\n');
  await writeAtomic(path.join(pilot, 'review-v1.md'), revisionMaterial);
  await appendEvent({
    event: 'review_v1_written',
    path: 'review-v1.md',
    sha256: sha256(revisionMaterial),
    scripted: true,
    realSuperiorAcceptance: false,
  });
  const revisionLetter = {
    kind: 'work',
    taskId: PILOT_TASK_ID,
    round: 2,
    letterId: LETTER_IDS.revision,
    material: 'review-v1.md',
    recipient: PILOT_RECIPIENT,
  };
  const revisionSaved = await savePilotLetter({
    pilotDir: pilot,
    letter: revisionLetter,
    sender: SCRIPTED_SUPERVISOR,
    tempDir: proxyRuntimeDir,
  });
  revisionSaved.savedAtEpoch = Date.now();
  await appendDecision({
    action: 'revision_requested',
    letterId: LETTER_IDS.revision,
    material: 'review-v1.md',
    reportV1Sha256,
    draftRule,
    boardProbeNoNewWork: !boardProbe.newWorkTriggered,
    revisionLetterSha256: revisionSaved.sha256,
  });
  await appendEvent({
    event: 'letter_saved',
    letterId: LETTER_IDS.revision,
    kind: 'work',
    round: 2,
    fileName: revisionSaved.fileName,
    created: revisionSaved.created,
    savedAtEpoch: Date.now(),
  });

  await waitForFile(path.join(pilot, 'report-v2.md'), 'report-v2.md was not saved');
  const receipt2 = await waitForReceipt('outbox/receipt-002.json', {
    taskId: PILOT_TASK_ID,
    round: 2,
    letterId: LETTER_IDS.revision,
    material: 'review-v1.md',
    reportPath: 'report-v2.md',
    sessionAlias: PILOT_RECIPIENT,
  });
  const reportV2Text = await readIf(path.join(pilot, 'report-v2.md'));
  const revisionRule = checkRevisionCard(reportV2Text);
  const reportV2Sha256 = sha256(reportV2Text);
  const waitingAfterRevision = await waitForWaiting(3);
  const v1StillOriginal = sha256(await readIf(path.join(pilot, 'report.md'))) === reportV1Sha256;
  const refsExist = {};
  for (const ref of REQUIRED_REFS) {
    refsExist[ref] = (await readIf(path.join(pilot, ref))) !== null;
  }
  await appendEvent({
    event: 'revision_received',
    reportPath: 'report-v2.md',
    reportSha256: reportV2Sha256,
    receiptSha256: receipt2.sha256,
    receiptChecks: receipt2.check.checks,
    revisionRule,
    v1StillOriginal,
    refsExist,
    waitingAfterRevision,
    receivedAtEpoch: Date.now(),
  });
  const finalChecks = {
    receipt1Valid: receipt1.check.valid,
    receipt2Valid: receipt2.check.valid,
    v1StillOriginal,
    revisionRuleValid: revisionRule.valid,
    allRefsExist: Object.values(refsExist).every(Boolean),
    employeeWaitingAfterV2:
      waitingAfterRevision?.state === 'waiting' &&
      waitingAfterRevision?.receiveIndex === 3,
  };
  if (!Object.values(finalChecks).every(Boolean)) {
    throw new Error(
      `second version did not satisfy the scripted rules: ${JSON.stringify(
        finalChecks
      )}`
    );
  }

  const generatedReviewAt = Date.now();
  const reviewMaterial = [
    '# RL-006 · 收工决定（脚本演练）',
    '',
    `任务号：${PILOT_TASK_ID}`,
    '轮次：2',
    `信件编号：${LETTER_IDS.finish}`,
    '材料：review.md',
    `决定：${SCRIPTED_DECISION}`,
    `生成时间：${new Date(generatedReviewAt).toISOString()}`,
    '',
    `**声明：${SCRIPTED_DISCLAIMER}**`,
    '',
    '## 预设规则核对',
    '',
    '- `report-v2.md` 已存在，`report.md` 初稿保留未动。',
    '- 第二版包含四个正文小节与 `证据出处`；所有预设的本地证据路径存在，包含 B 在 A 断线后继续工作的引用。',
    `- 规则检查：${JSON.stringify(revisionRule.checks)}`,
    '',
    '这只是脚本演练的收工指令；真实上级仍可在本板正式验收中另行给出结论。',
    '',
    '请把收工确认写成 JSON 文件 `outbox/close-ack.json`，包含：',
    '',
    '```json',
    JSON.stringify(
      {
        taskId: PILOT_TASK_ID,
        round: 2,
        letterId: LETTER_IDS.finish,
        material: 'review.md',
        decision: SCRIPTED_DECISION,
        sessionAlias: PILOT_RECIPIENT,
      },
      null,
      2
    ),
    '```',
    '',
    '写完收工确认后，简短回复“收到，收工”并结束。不要生成第三版报告或额外回执。',
    '',
  ].join('\n');
  await writeAtomic(path.join(pilot, 'review.md'), reviewMaterial);
  await appendEvent({
    event: 'review_final_written',
    path: 'review.md',
    sha256: sha256(reviewMaterial),
    scripted: true,
    realSuperiorAcceptance: false,
  });
  const finishLetter = {
    kind: 'finish',
    taskId: PILOT_TASK_ID,
    round: 2,
    letterId: LETTER_IDS.finish,
    material: 'review.md',
    recipient: PILOT_RECIPIENT,
    decision: SCRIPTED_DECISION,
  };
  const finishSaved = await savePilotLetter({
    pilotDir: pilot,
    letter: finishLetter,
    sender: SCRIPTED_SUPERVISOR,
    tempDir: proxyRuntimeDir,
  });
  finishSaved.savedAtEpoch = Date.now();
  await appendDecision({
    action: 'scripted_finish',
    letterId: LETTER_IDS.finish,
    material: 'review.md',
    decision: SCRIPTED_DECISION,
    reportV2Sha256,
    revisionRule,
    finishLetterSha256: finishSaved.sha256,
  });
  await appendEvent({
    event: 'letter_saved',
    letterId: LETTER_IDS.finish,
    kind: 'finish',
    round: 2,
    fileName: finishSaved.fileName,
    created: finishSaved.created,
    savedAtEpoch: Date.now(),
  });

  await waitForFile(path.join(pilot, 'outbox', 'close-ack.json'), 'close-ack.json was not saved');
  let closeAck = null;
  await waitUntil(
    async () => {
      try {
        closeAck = JSON.parse(
          await fs.readFile(path.join(pilot, 'outbox', 'close-ack.json'), 'utf8')
        );
        return validateCloseAck(closeAck, {
          taskId: PILOT_TASK_ID,
          round: 2,
          letterId: LETTER_IDS.finish,
          material: 'review.md',
          decision: SCRIPTED_DECISION,
          sessionAlias: PILOT_RECIPIENT,
        }).valid;
      } catch {
        return false;
      }
    },
    'close-ack.json was not valid before timeout'
  );
  const closeAckCheck = validateCloseAck(closeAck, {
    taskId: PILOT_TASK_ID,
    round: 2,
    letterId: LETTER_IDS.finish,
    material: 'review.md',
    decision: SCRIPTED_DECISION,
    sessionAlias: PILOT_RECIPIENT,
  });
  const proxyState = await waitUntil(
    async () => {
      const state = await readProxyState(proxyRuntimeDir);
      return state?.tasks?.[PILOT_TASK_ID]?.finished === true &&
        state.finished === true
        ? state
        : null;
    },
    'Proxy state did not record the scripted finish'
  );
  const allLetters = await readPilotLetters(pilot);
  const pendingAfterFinish = await pilotPendingLetters(
    pilot,
    proxyRuntimeDir,
    PILOT_RECIPIENT
  );
  const outbox = (await fs.readdir(path.join(pilot, 'outbox'))).sort();
  const pilotFiles = (await fs.readdir(pilot)).sort();
  const protectedAfter = {};
  for (const relative of protectedFiles) {
    protectedAfter[relative] = sha256(
      await fs.readFile(path.join(pilot, 'evidence', relative))
    );
  }
  protectedAfter['../task.md'] = sha256(await readFileText(path.join(pilot, 'task.md')));
  const protectedUnchanged =
    JSON.stringify(protectedAfter) === JSON.stringify(protectedHashes);
  const expectedInboxIds = [
    LETTER_IDS.initial,
    LETTER_IDS.revision,
    LETTER_IDS.finish,
  ];
  const lettersById = Object.fromEntries(
    allLetters.letters.map((record) => [record.envelope.letterId, record])
  );
  const checks = {
    oneInitialTaskLetter:
      Boolean(lettersById[LETTER_IDS.initial]) &&
      lettersById[LETTER_IDS.initial].envelope.kind === 'work' &&
      lettersById[LETTER_IDS.initial].envelope.material === 'task.md',
    oneRevisionLetter:
      Boolean(lettersById[LETTER_IDS.revision]) &&
      lettersById[LETTER_IDS.revision].envelope.kind === 'work' &&
      lettersById[LETTER_IDS.revision].envelope.material === 'review-v1.md',
    oneFinishLetter:
      Boolean(lettersById[LETTER_IDS.finish]) &&
      lettersById[LETTER_IDS.finish].envelope.kind === 'finish' &&
      lettersById[LETTER_IDS.finish].envelope.decision === SCRIPTED_DECISION,
    exactlyThreeLetters: allLetters.letters.length === 3,
    everyLetterConsumedOnce:
      expectedInboxIds.every((id) => proxyState.consumedLetterIds?.includes(id)) &&
      proxyState.consumedLetterIds?.length === 3,
    draftRuleChecked: Object.keys(draftRule.checks).length > 0,
    boardProbeNoNewWork: boardProbe.newWorkTriggered === false,
    v1Preserved: v1StillOriginal,
    trueRevisionDelivered: revisionRule.valid,
    bothVersionsOnDisk:
      (await readIf(path.join(pilot, 'report.md'))) !== null &&
      (await readIf(path.join(pilot, 'report-v2.md'))) !== null &&
      pilotFiles.filter((name) => /^report.*\.md$/.test(name)).length === 2,
    twoReceiptsAndOneCloseAck:
      JSON.stringify(outbox) ===
      JSON.stringify([
        'close-ack.json',
        'receipt-001.json',
        'receipt-002.json',
      ]),
    closeAckValid: closeAckCheck.valid,
    proxyFinishedOnce:
      proxyState.finished === true &&
      proxyState.tasks?.[PILOT_TASK_ID]?.finished === true &&
      proxyState.tasks?.[PILOT_TASK_ID]?.maxDeliveredWorkRound === 2,
    noPendingLettersAfterFinish: pendingAfterFinish.length === 0,
    protectedTaskAndEvidenceUnchanged: protectedUnchanged,
    noPersonaImpersonationInReview:
      revisionMaterial.includes('脚本演练') &&
      revisionMaterial.includes('不是老墨/院长的真实验收') &&
      reviewMaterial.includes('脚本演练') &&
      reviewMaterial.includes('不是老墨/院长的真实验收'),
  };
  const valid = Object.values(checks).every(Boolean);
  const result = {
    valid,
    reason: valid
      ? 'scripted_one_task_one_revision_one_finish_completed'
      : 'rl006_checks_failed',
    taskId: PILOT_TASK_ID,
    employee: PILOT_RECIPIENT,
    supervisorId,
    scripted: true,
    realSuperiorAcceptance: false,
    humanMessagesRelayedBySupervisor: 0,
    manualSupplementPrompts: 0,
    letters: {
      initial: {
        letterId: LETTER_IDS.initial,
        sha256: initialSaved.sha256,
        savedAtEpoch: initialSaved.savedAtEpoch,
      },
      revision: {
        letterId: LETTER_IDS.revision,
        sha256: revisionSaved.sha256,
        savedAtEpoch: revisionSaved.savedAtEpoch,
      },
      finish: {
        letterId: LETTER_IDS.finish,
        sha256: finishSaved.sha256,
        savedAtEpoch: finishSaved.savedAtEpoch,
        decision: SCRIPTED_DECISION,
      },
    },
    draft: {
      path: 'report.md',
      sha256: reportV1Sha256,
      rule: draftRule,
      receiptPath: 'outbox/receipt-001.json',
      receiptSha256: receipt1.sha256,
    },
    revision: {
      path: 'report-v2.md',
      sha256: reportV2Sha256,
      rule: revisionRule,
      receiptPath: 'outbox/receipt-002.json',
      receiptSha256: receipt2.sha256,
      materialPath: 'review-v1.md',
      materialSha256: sha256(revisionMaterial),
    },
    boardProbe,
    finalReview: {
      path: 'review.md',
      sha256: sha256(reviewMaterial),
      decision: SCRIPTED_DECISION,
      scripted: true,
      realSuperiorAcceptance: false,
    },
    finalFiles: {
      reports: ['report.md', 'report-v2.md'],
      outbox,
      closeAck,
      inboxFiles: allLetters.letters.map((record) => record.fileName),
      pilotFiles,
    },
    checks,
    finalReviewChecks: revisionRule.checks,
    refsExist,
    scriptedRehearsal: true,
    realSuperiorAcceptancePending: true,
    untested: [
      'No real superior quality review was performed by this script',
      'No multi-project integration was performed',
    ],
    finishedAtEpoch: Date.now(),
  };
  await writeAtomic(resultPath, `${JSON.stringify(result, null, 2)}\n`);
  await appendEvent({
    event: 'supervisor_result',
    valid,
    reason: result.reason,
    scripted: true,
    realSuperiorAcceptance: false,
    checks,
  });
  process.exitCode = valid ? 0 : 1;
}

async function readFileText(filePath) {
  return readIf(filePath);
}
try {
  await main();
} catch (error) {
  await appendEvent({
    event: 'supervisor_error',
    message: String(error?.message ?? error).slice(0, 1000),
    scripted: true,
  }).catch(() => {});
  await writeAtomic(
    resultPath,
    `${JSON.stringify(
      {
        valid: false,
        reason: 'supervisor_error',
        error: String(error?.message ?? error).slice(0, 1000),
        scripted: true,
        realSuperiorAcceptance: false,
        automaticActions: [],
        finishedAtEpoch: Date.now(),
      },
      null,
      2
    )}\n`
  ).catch(() => {});
  console.error(`supervisor: ${error?.message ?? error}`);
  process.exitCode = 1;
}
