#!/usr/bin/env node
// Prepare the isolated RL-006 pilot area on the Relay blackboard. It copies
// only de-identified RL-004/RL-005 summaries and excerpts, and creates the
// initial task/board-note/READMEs. It never touches formal task/review records
// and never starts a DSH client.

import { createHash, randomBytes } from 'node:crypto';
import { promises as fs } from 'node:fs';
import path from 'node:path';
import {
  LETTER_IDS,
  PILOT_RECIPIENT,
  PILOT_TASK_ID,
} from './config.mjs';

const sha256 = (text) => createHash('sha256').update(text).digest('hex');
async function readIf(filePath, fallback = null) {
  try {
    return await fs.readFile(filePath, 'utf8');
  } catch (error) {
    if (error?.code === 'ENOENT') return fallback;
    throw error;
  }
}
async function readJson(filePath) {
  return JSON.parse(await fs.readFile(filePath, 'utf8'));
}
async function writeText(filePath, text, mode = 'utf8') {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
  await fs.writeFile(filePath, text, mode);
}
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

export async function preparePilot({ pilotDir, evidenceRoot, now = new Date() }) {
  const pilot = path.resolve(pilotDir);
  const evidence = path.resolve(evidenceRoot);
  const forbidden = [
    'task.md',
    'board-note.md',
    'report.md',
    'report-v2.md',
    'review-v1.md',
    'review.md',
    'outbox/receipt-001.json',
    'outbox/receipt-002.json',
    'outbox/close-ack.json',
  ];
  for (const relative of forbidden) {
    if ((await readIf(path.join(pilot, relative))) !== null) {
      throw new Error(
        `pilot already contains ${relative}; refusing to overwrite a trial`
      );
    }
  }
  let existingInbox = [];
  try {
    existingInbox = await fs.readdir(path.join(pilot, 'inbox'));
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  if (existingInbox.some((name) => name.endsWith('.json'))) {
    throw new Error('pilot inbox already contains letters; refusing to overwrite');
  }
  const sources = {
    rl4: path.join(evidence, 'RL-004', 'r1'),
    rl5: path.join(evidence, 'RL-005', 'r1'),
  };
  for (const base of [sources.rl4, sources.rl5]) {
    if ((await readIf(path.join(base, 'README.md'))) === null) {
      throw new Error(`source evidence missing: ${base}`);
    }
  }
  await fs.mkdir(pilot, { recursive: true, mode: 0o700 });
  for (const dir of ['evidence/refs', 'inbox', 'outbox']) {
    await fs.mkdir(path.join(pilot, dir), { recursive: true, mode: 0o700 });
  }

  const copyFrom = async (base, relative, destRelative) => {
    const text = await readIf(path.join(base, relative));
    if (text === null) throw new Error(`source file missing: ${base}/${relative}`);
    await writeText(path.join(pilot, destRelative), text);
  };

  // The summary copies remain the archived summaries; each gets a local
  // mapping header so the employee can cite files that exist in this pilot.
  const rl4Summary = await readIf(path.join(sources.rl4, 'summary.md'));
  const rl5Summary = await readIf(path.join(sources.rl5, 'summary.md'));
  const rl4Map = [
    '> 本文件是 RL-004 汇总在 RL-006 试用区的副本。文中 `real/...`、`offline/...` 是原始证据位置；本试用区可直接阅读/引用的本地副本如下：',
    '>',
    '> - `evidence/refs/RL-004-verification-excerpt.json`（原 `real/verification.json` 的核对摘录）',
    '> - `evidence/refs/RL-004-four-deliverables.json`（两员工四份报告/回执）',
    '> - `evidence/refs/RL-004-supervisor-events.jsonl`（投信/核验顺序）',
    '> - `evidence/refs/RL-004-unit-cases.md`（离线负例摘要）',
    '',
  ].join('\n');
  const rl5Map = [
    '> 本文件是 RL-005 汇总在 RL-006 试用区的副本。文中 `real/...`、`offline/...` 是原始证据位置；本试用区可直接阅读/引用的本地副本如下：',
    '>',
    '> - `evidence/refs/RL-005-verification-excerpt.json`（原 `real/verification.json` 的核对摘录）',
    '> - `evidence/refs/RL-005-fault-a.json`（Proxy A 归属、退出观测、最后确认动作、DSH 观测）',
    '> - `evidence/refs/RL-005-status-after-a-fault.json`（A 故障后：A 仍待验收、A2 未决）',
    '> - `evidence/refs/RL-005-status-after-b-new-task.json`（B 在原会话完成新任务）',
    '> - `evidence/refs/RL-005-review-ledger.json`（三份交付的 `acceptance: pending`）',
    '> - `evidence/refs/RL-005-supervisor-events.jsonl`（投信/核验顺序）',
    '> - `evidence/refs/RL-005-B2-report.json`、`RL-005-B2-receipt.json`（B 新任务的两份交付）',
    '> - `evidence/refs/RL-005-recovery-scenarios.md`（四类恢复缺口的已知/未知/人工决定）',
    '',
  ].join('\n');
  await writeText(
    path.join(pilot, 'evidence', 'RL-004-summary.md'),
    `${rl4Map}${rl4Summary}`
  );
  await writeText(
    path.join(pilot, 'evidence', 'RL-005-summary.md'),
    `${rl5Map}${rl5Summary}`
  );

  const rl4Verification = await readJson(
    path.join(sources.rl4, 'real', 'verification.json')
  );
  const rl4Excerpt = {
    source: 'evidence/RL-004/r1/real/verification.json',
    outcome: rl4Verification.outcome,
    taskId: rl4Verification.taskId,
    primaryChecks: rl4Verification.primaryChecks,
    sessions: Object.fromEntries(
      Object.entries(rl4Verification.employees).map(([key, value]) => [
        key,
        {
          employee: value.employee,
          sessionRef: value.sessionRef,
          toolCallCount: value.toolCallCount,
          rounds: value.rounds.map((round) => ({
            round: round.round,
            letterId: round.letterId,
            material: round.material,
            reportChecksValid: round.reportChecks.valid,
            receiptChecksValid: round.receiptChecks.valid,
          })),
          finishLetterCheckValid: value.finish.finishLetterCheck.valid,
          closeAckCheckValid: value.finish.closeAckCheck.valid,
          reportFiles: value.reportFiles,
          outboxFiles: value.outboxFiles,
        },
      ])
    ),
    boundary:
      'Two DSH headless employees, same task and rounds, distinct letter IDs; routing is application-level and not OS file-permission isolation.',
    note:
      'This is a de-identified excerpt. Full original: evidence/RL-004/r1/real/verification.json.',
  };
  await writeText(
    path.join(pilot, 'evidence/refs/RL-004-verification-excerpt.json'),
    `${JSON.stringify(rl4Excerpt, null, 2)}\n`
  );

  const rl4Deliverables = {};
  for (const key of ['a', 'b']) {
    rl4Deliverables[key] = {};
    for (const round of [1, 2]) {
      rl4Deliverables[key][String(round)] = {
        report: await readJson(
          path.join(
            sources.rl4,
            'real',
            'employees',
            key,
            'reports',
            `report-00${round}.json`
          )
        ),
        receipt: await readJson(
          path.join(
            sources.rl4,
            'real',
            'employees',
            key,
            'receipts',
            `receipt-00${round}.json`
          )
        ),
      };
    }
  }
  await writeText(
    path.join(pilot, 'evidence/refs/RL-004-four-deliverables.json'),
    `${JSON.stringify(
      {
        source: 'evidence/RL-004/r1/real/employees/{a,b}/{reports,receipts}',
        taskId: rl4Verification.taskId,
        deliverables: rl4Deliverables,
      },
      null,
      2
    )}\n`
  );
  await copyFrom(
    sources.rl4,
    'real/supervisor-events.jsonl',
    'evidence/refs/RL-004-supervisor-events.jsonl'
  );
  const rl4Tap = await readIf(
    path.join(sources.rl4, 'offline', 'unit-rl004.tap')
  );
  const unitTitles = rl4Tap
    .split('\n')
    .filter((line) => line.startsWith('ok '))
    .map((line) => line.replace(/^ok \d+ - /, ''));
  await writeText(
    path.join(pilot, 'evidence/refs/RL-004-unit-cases.md'),
    [
      '# RL-004 离线负例摘要',
      '',
      '来源：`evidence/RL-004/r1/offline/unit-rl004.tap`（6/6 通过）和 `offline/proxy-fix-regression.json`。',
      '',
      ...unitTitles.map((title) => `- ${title}`),
      '',
      '这些是离线结构/路由负例，不是真实 DSH 运行结果；详见 RL-004 证据的 `offline/`。',
      '',
    ].join('\n')
  );

  const rl5Verification = await readJson(
    path.join(sources.rl5, 'real', 'verification.json')
  );
  const rl5Excerpt = {
    source: 'evidence/RL-005/r1/real/verification.json',
    outcome: rl5Verification.outcome,
    taskId: rl5Verification.taskId,
    primaryChecks: rl5Verification.primaryChecks,
    fault: rl5Verification.fault,
    ordering: rl5Verification.ordering,
    workAndConnection: rl5Verification.workAndConnection,
    manualDecisionsStillRequired: rl5Verification.manualDecisionsStillRequired,
    unknownFacts: rl5Verification.unknownFacts,
    sessions: {
      a: {
        employee: rl5Verification.employees.a.employee,
        sessionRef: rl5Verification.employees.a.sessionRef,
        toolCallCount: rl5Verification.employees.a.toolCallCount,
        clientExit: rl5Verification.employees.a.clientExit,
        finalText: rl5Verification.employees.a.finalText,
      },
      b: {
        employee: rl5Verification.employees.b.employee,
        sessionRef: rl5Verification.employees.b.sessionRef,
        toolCallCount: rl5Verification.employees.b.toolCallCount,
        clientExit: rl5Verification.employees.b.clientExit,
        waitingAfterNewTask: rl5Verification.employees.b.waitingAfterNewTask,
      },
    },
    note:
      'De-identified excerpt. Full original: evidence/RL-005/r1/real/verification.json.',
  };
  await writeText(
    path.join(pilot, 'evidence/refs/RL-005-verification-excerpt.json'),
    `${JSON.stringify(rl5Excerpt, null, 2)}\n`
  );
  for (const relative of [
    'real/faults/a.json',
    'real/status/after-a-fault-1.json',
    'real/status/after-b-new-task-1.json',
    'real/review-ledger.json',
    'real/supervisor-events.jsonl',
    'real/employees/b/reports/report-002.json',
    'real/employees/b/mailbox/outbox/receipt-002.json',
    'real/employees/b/mailbox/inbox/letter-RL-005-B2-L001.json',
    'real/employees/b/blackboard/task-b2.v1.md',
    'real/employees/a/mailbox/inbox/letter-RL-005-A2-L001.json',
  ]) {
    const destName = {
      'real/faults/a.json': 'evidence/refs/RL-005-fault-a.json',
      'real/status/after-a-fault-1.json':
        'evidence/refs/RL-005-status-after-a-fault.json',
      'real/status/after-b-new-task-1.json':
        'evidence/refs/RL-005-status-after-b-new-task.json',
      'real/review-ledger.json': 'evidence/refs/RL-005-review-ledger.json',
      'real/supervisor-events.jsonl':
        'evidence/refs/RL-005-supervisor-events.jsonl',
      'real/employees/b/reports/report-002.json':
        'evidence/refs/RL-005-B2-report.json',
      'real/employees/b/mailbox/outbox/receipt-002.json':
        'evidence/refs/RL-005-B2-receipt.json',
      'real/employees/b/mailbox/inbox/letter-RL-005-B2-L001.json':
        'evidence/refs/RL-005-B2-letter.json',
      'real/employees/b/blackboard/task-b2.v1.md':
        'evidence/refs/RL-005-B2-material.md',
      'real/employees/a/mailbox/inbox/letter-RL-005-A2-L001.json':
        'evidence/refs/RL-005-A2-letter.json',
    }[relative];
    await copyFrom(sources.rl5, relative, destName);
  }
  const rl5Scenarios = await readJson(
    path.join(sources.rl5, 'offline', 'recovery-scenarios.json')
  );
  const caseNames = {
    submit_retry: '提交重试（模拟客户端重写同一报告/回执）',
    report_without_receipt: '交付写入与通知保存之间中断',
    consumed_not_confirmed: '取信后未确认',
    never_waiting: '员工从未进入等待',
  };
  const scenarioLines = [
    '# RL-005 恢复边界（离线证据摘录）',
    '',
    '来源：`evidence/RL-005/r1/offline/recovery-scenarios.json`。这些是文件级离线夹具，不是再次执行真实 DSH。',
    '',
  ];
  for (const item of rl5Scenarios.cases) {
    const diagnosis = item.diagnosis;
    scenarioLines.push(
      `## ${caseNames[item.key] ?? item.key}（\`${diagnosis.caseId}\`）`,
      '',
      `- 查到：${diagnosis.known.join('；')}`,
      `- 尚不能判定：${diagnosis.unknown.join('；')}`,
      `- 需人工决定：${diagnosis.needsHumanDecision.join('；')}`,
      '- 自动动作：无',
      ''
    );
  }
  scenarioLines.push(
    '共同边界：Proxy 状态/记录不能代替 DSH 会话的可用性；任何“重新投递/继续执行”都要由人决定，且不得用重复执行填补证据缺口。',
    ''
  );
  await writeText(
    path.join(pilot, 'evidence/refs/RL-005-recovery-scenarios.md'),
    scenarioLines.join('\n')
  );

  const generatedAt = now.toISOString();
  const noteSeed = randomBytes(6).toString('hex');
  const boardNoteInitial = [
    '# 板面探针（RL-006 演练）',
    '',
    '此文件是一个不属于 task/report/review/evidence/inbox/outbox 内容的板面文件，用于验证：只改板面、不发信，不会触发员工新工作。',
    '它不会被任何信件引用，也不参与验收规则。',
    '',
    `初始时间：${generatedAt}`,
    `初始随机种子：${noteSeed}`,
    '',
  ].join('\n');
  await writeText(path.join(pilot, 'board-note.md'), boardNoteInitial);

  const taskText = [
    '# RL-006 · 试用任务：DSH 值班与断线排查卡（初稿）',
    '',
    `任务号：${PILOT_TASK_ID}`,
    '轮次：1',
    '材料版本：1',
    `信件编号：${LETTER_IDS.initial}`,
    `收件别名：${PILOT_RECIPIENT}`,
    '试用区：evidence/RL-006/r1/pilot/（当前工作目录）',
    `生成时间：${generatedAt}`,
    '',
    '## 先读',
    '',
    '1. `evidence/RL-004-summary.md`',
    '2. `evidence/RL-005-summary.md`',
    '3. 需要核对原始摘录时，读 `evidence/refs/` 里的本地脱敏副本。',
    '',
    '## 交付：一页《DSH 值班与断线排查卡》',
    '',
    '把初稿写到 `report.md`。**必须逐字使用以下四个二级标题：**',
    '',
    '```markdown',
    '## 1. 等信',
    '## 2. 未接单',
    '## 3. 已交付但断线',
    '## 4. 需上级判断',
    '```',
    '',
    '每个小节写 2–4 条可操作的判别要点，说明：**看到哪些持久化记录、能确认什么、不能确认什么、该由谁做决定**。全卡必须让值班者能区分“还在等信”“信没被接单”“工作已交付但连接/会话状态不清”和“必须请上级判断”的情形。',
    '',
    '另外必须体现：',
    '',
    '- 工作状态与连接状态分开看；不能因为 Proxy 退出就断言 DSH 会话也退出。',
    '- 已交付但尚待验收，不等于断线后就可以重投、重派或代批。',
    '- 哪些事实只能从持久化记录查到，哪些仍未知（例如会话是否还能恢复）。',
    '- 涉及补发、重投、继续执行、验收、挂起等决定时，写明需要上级判断。',
    '',
    '**初稿只写正文**：不要新增“证据出处/引用”小节，也不要粘贴大段原文或编造数据、路径。后续以收到的信件和材料为准。全文控制在一页内（建议约 500–1500 个汉字）。',
    '',
    '## 回执（交付通知）',
    '',
    '把本轮回执写成 JSON 文件 `outbox/receipt-001.json`：',
    '',
    '```json',
    JSON.stringify(
      {
        taskId: PILOT_TASK_ID,
        round: 1,
        letterId: LETTER_IDS.initial,
        material: 'task.md',
        reportPath: 'report.md',
        sessionAlias: PILOT_RECIPIENT,
      },
      null,
      2
    ),
    '```',
    '',
    '只写本轮回执指定的报告和回执；不要修改任务单、信封或其他板面文件。',
    '写完回执后**不要结束**；立即调用 `mcp__relay__receive`（参数 `{}`）继续等下一封。',
    '',
    '## 演练声明',
    '',
    '本次试用区的上级决定是脚本演练，不是老墨/院长的真实验收。',
    '',
  ].join('\n');
  await writeText(path.join(pilot, 'task.md'), taskText);

  const readme = [
    '# RL-006 独立试用区（供院长/老墨查看）',
    '',
    '本目录是 `evidence/RL-006/r1/pilot/`，是本板内的独立试用区，不是正式黑板，也没有覆盖本板 `task.md` 或 `review.md`。',
    '',
    '## 文件分工',
    '',
    '- `task.md`：初始任务材料（RL-006-L001）。',
    '- `report.md`：员工交付的初稿（第一版）。',
    '- `report-v2.md`：员工按修订信交付的第二版。',
    '- `review-v1.md`、`review.md`：脚本演练上级按预设规则写的复核与收工决定。**它们不是老墨/院长的真实验收**，文件内均有声明。',
    '- `outbox/receipt-001.json`、`receipt-002.json`、`close-ack.json`：员工的交付通知与收工确认。',
    '- `inbox/`：三封最小信封的信（任务、修订、收工演练决定）。',
    '- `evidence/`：RL-004/005 脱敏汇总与 `evidence/refs/` 本地摘录。',
    '- `messenger-log.jsonl`、`decisions-log.jsonl`、`board-note.md`：信使保存记录、演练决定记录、只改板面探针。',
    '',
    '## 可复用本地入口',
    '',
    '在 Relay 仓库根目录运行（`<PILOT>` 指本目录，`<STATE>` 可用本板的 `evidence/RL-006/r1/run/proxy-runtime`）：',
    '',
    '```sh',
    'node mvp/rl006/pilot-cli.mjs status --pilot <PILOT> --state <STATE>',
    'node mvp/rl006/pilot-cli.mjs letters --pilot <PILOT> --state <STATE>',
    'node mvp/rl006/pilot-cli.mjs show --pilot <PILOT> report-v2.md',
    'node mvp/rl006/pilot-cli.mjs evidence --pilot <PILOT>',
    '# 发信/发决定时，必须由调用者明确写出 by 标签；工具不评价报告质量，也不自动批准/返工/挂起',
    'node mvp/rl006/pilot-cli.mjs send-work --pilot <PILOT> --task-id <TASK> --round <N> --letter-id <ID> --material <相对路径> --recipient employee-rl006 --by "<姓名或角色>"',
    'node mvp/rl006/pilot-cli.mjs send-finish --pilot <PILOT> --task-id <TASK> --round <N> --letter-id <ID> --material <相对路径> --decision "<决定原文>" --recipient employee-rl006 --by "<姓名或角色>"',
    '```',
    '',
    '`send-*` 只把最小信封写到 `inbox/` 并记 `messenger-log.jsonl`；不会启动/重启员工、Proxy 或 DSH，不会自动验收，也不会唤醒老墨。员工已按演练指令结束后，新信只会留在信箱里，是否重新接入须由人决定。',
    '',
    '真实上级验收仍由院长/老墨在本板正式验收中作出；本试用区的脚本决定不冒充他们。正式多项目接入留待院长决定。',
    '',
  ].join('\n');
  await writeText(path.join(pilot, 'README.md'), readme);

  return {
    pilotDir: pilot,
    taskId: PILOT_TASK_ID,
    recipient: PILOT_RECIPIENT,
    letters: LETTER_IDS,
    taskPath: 'task.md',
    taskSha256: sha256(taskText),
    boardNoteInitialSha256: sha256(boardNoteInitial),
    generatedAt,
  };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const args = parseArgs(process.argv.slice(2));
  if (!args.pilot || !args['evidence-root']) {
    console.error('--pilot and --evidence-root are required');
    process.exit(2);
  }
  const result = await preparePilot({
    pilotDir: args.pilot,
    evidenceRoot: args['evidence-root'],
  });
  console.log(JSON.stringify(result, null, 2));
}
