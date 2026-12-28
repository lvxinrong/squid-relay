// RL-005 read-only recovery diagnosis for persisted Relay records.
// No model/client/credential access. It classifies what the persisted files
// actually show and, separately, what remains unknown or requires a human.

import { promises as fs } from 'node:fs';
import { createHash } from 'node:crypto';
import path from 'node:path';
import { dedupeLettersByLetterId, pendingLetters } from '../rl003/relay-core.mjs';
import { readInboxRecords } from '../rl003/mailbox-io.mjs';

const sha256 = (text) => createHash('sha256').update(text).digest('hex');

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
async function readJsonFiles(dir) {
  let names = [];
  try {
    names = (await fs.readdir(dir)).filter((name) => name.endsWith('.json')).sort();
  } catch (error) {
    if (error?.code !== 'ENOENT') throw error;
  }
  const records = [];
  const invalid = [];
  for (const fileName of names) {
    try {
      const raw = await fs.readFile(path.join(dir, fileName), 'utf8');
      records.push({ fileName, data: JSON.parse(raw), sha256: sha256(raw) });
    } catch (error) {
      invalid.push({
        fileName,
        error: String(error?.message ?? error).slice(0, 200),
      });
    }
  }
  return { records, invalid };
}

// Reopen the persisted records of one employee. Nothing is written.
export async function inspectPersistence(employeeDir, recipient) {
  const runtimeDir = path.join(employeeDir, 'runtime');
  const proxyState =
    (await readJsonIf(path.join(runtimeDir, 'proxy-state.json'), null)) ?? {
      receiveCount: 0,
      consumedLetterIds: [],
    };
  const proxyWaiting = await readJsonIf(
    path.join(runtimeDir, 'proxy-waiting.json'),
    null
  );
  const proxyEvents = await readJsonlIf(
    path.join(runtimeDir, 'proxy-events.jsonl')
  );
  const { records, invalid } = await readInboxRecords(employeeDir);
  const letters = dedupeLettersByLetterId(
    records.map((record) => record.envelope)
  );
  const pending = pendingLetters(letters, proxyState, recipient);
  const reports = await readJsonFiles(path.join(employeeDir, 'reports'));
  const outbox = await readJsonFiles(
    path.join(employeeDir, 'mailbox', 'outbox')
  );
  const closeAck =
    outbox.records.find((record) => record.fileName === 'close-ack.json') ??
    null;
  const workReceipts = outbox.records
    .filter((record) => record.fileName !== 'close-ack.json')
    .sort((left, right) => left.fileName.localeCompare(right.fileName));
  return {
    recipient,
    proxyState,
    proxyWaiting,
    proxyEvents,
    letters,
    invalidInboxFiles: invalid,
    pendingLetterIds: pending.map((letter) => letter.letterId),
    pendingLetters: pending,
    reports: reports.records.sort((left, right) =>
      left.fileName.localeCompare(right.fileName)
    ),
    workReceipts,
    closeAck,
    invalidOutboxFiles: outbox.invalid,
  };
}

const reportId = (record) => record?.data?.letterId ?? null;

function evidenceForRecord(record) {
  return record ? record.fileName : null;
}

// Pure classification of one letter against the reopened record snapshot.
// Optional `submissionAttempts` is only supplied by an offline fixture that
// explicitly simulates a client-side retry; normal production reads never set it.
export function classifyLetter(
  snapshot,
  letter,
  { submissionAttempts = null } = {}
) {
  const reports = snapshot.reports.filter(
    (record) => reportId(record) === letter.letterId
  );
  const receipts = snapshot.workReceipts.filter(
    (record) => reportId(record) === letter.letterId
  );
  const consumed = (snapshot.proxyState.consumedLetterIds ?? []).includes(
    letter.letterId
  );
  const pending = snapshot.pendingLetterIds.includes(letter.letterId);
  const waitingObserved = Boolean(
    snapshot.proxyWaiting &&
      ['waiting', 'returned'].includes(snapshot.proxyWaiting.state)
  );
  const letterEvents = snapshot.proxyEvents.filter(
    (event) =>
      event.letterId === letter.letterId ||
      event.envelope?.letterId === letter.letterId ||
      event.returned?.letterId === letter.letterId
  );
  const toolReturnRecorded = letterEvents.some(
    (event) => event.event === 'tool_return'
  );
  const base = {
    letterId: letter.letterId,
    taskId: letter.taskId,
    round: letter.round,
    consumed,
    pending,
    reportFiles: reports.map(evidenceForRecord),
    receiptFiles: receipts.map(evidenceForRecord),
    closeAckPresent: Boolean(snapshot.closeAck),
    proxy: {
      consumed,
      pending,
      waitingFileObserved: waitingObserved,
      toolReturnRecorded,
      letterEventTypes: letterEvents.map((event) => event.event),
    },
    automaticActions: [],
    sessionRecovery: 'unknown',
  };

  const delivered = {
    ...base,
    caseId: 'delivered_once',
    workState: 'delivered_pending_acceptance',
    known: [
      `已消费记录包含 ${letter.letterId}`,
      `持久化报告恰有 1 个：${reports.map(evidenceForRecord).join(', ') || '无'}`,
      `持久化工作回执恰有 1 个：${receipts.map(evidenceForRecord).join(', ') || '无'}`,
      '收工确认未出现',
      ...(Number.isInteger(submissionAttempts)
        ? [`离线夹具记录到 ${submissionAttempts} 次客户端提交尝试（同一 letterId）`]
        : []),
    ],
    unknown: [
      '模型是否实际重复执行过任务；最终文件无法证明执行次数',
      'DSH 会话当前是否还能继续（必须有进程/会话观测才能判断）',
    ],
    needsHumanDecision: [
      '由真实上级按正常流程验收；程序不自动通过',
      '不得因为写入重试而自动再次派工或再执行；如出现多个不同版本文件，人工决定保留哪版',
    ],
  };
  if (consumed) {
    if (reports.length === 1 && receipts.length === 1) return delivered;
    if (reports.length === 1 && receipts.length === 0) {
      return {
        ...base,
        caseId: 'report_saved_no_notification',
        workState: 'report_saved_no_receipt',
        known: [
          `已消费记录包含 ${letter.letterId}`,
          `报告存在：${reports[0].fileName}`,
          '工作回执（交付通知）不存在',
          '收工确认不存在',
        ],
        unknown: [
          '员工是否已完成并认为自己已交付',
          '中断发生在写回执前，还是回执写入未落盘',
          'DSH 会话是否仍在、之后会不会自行补写回执',
        ],
        needsHumanDecision: [
          '人工查看会话/日志后再决定：要求补交回执（用新的修订信），还是按现有报告另行处理',
          '不得自动补写回执、自动通过验收或重投原编号信件',
        ],
      };
    }
    if (reports.length === 0 && receipts.length === 0) {
      return {
        ...base,
        caseId: 'consumed_not_confirmed',
        workState: 'consumed_no_work_result',
        known: [
          'Proxy 状态已将信件记为已消费',
          `Proxy 事件中 tool_return ${toolReturnRecorded ? '已记录' : '未记录'}`,
          '没有该 letterId 的报告、工作回执或收工确认',
        ],
        unknown: [
          'DSH 是否实际收到信封',
          '模型是否开始执行或仍在等待',
          '之后是否还会出现延迟写入的结果',
        ],
        needsHumanDecision: [
          '人工决定：继续观察，还是用新的 letterId 重新发出明确任务',
          '不得自动重投同编号信件，不得伪造回执或把已消费当作已接单',
        ],
      };
    }
    if (receipts.length > 0 && reports.length === 0) {
      return {
        ...base,
        caseId: 'receipt_without_report',
        workState: 'inconsistent_receipt_without_report',
        known: [
          `已消费记录包含 ${letter.letterId}`,
          `找到工作回执 ${receipts.length} 份但没有对应的持久化报告`,
        ],
        unknown: ['报告是丢失、未写入，还是写到了其他路径'],
        needsHumanDecision: [
          '人工核对实际报告与会话；不得自动补报告、自动验收或重复派工',
        ],
      };
    }
    return {
      ...base,
      caseId: 'multiple_matching_files',
      workState: 'ambiguous_multiple_matching_files',
      known: [
        `同一 letterId 找到 ${reports.length} 份报告、${receipts.length} 份回执`,
      ],
      unknown: ['哪一份是最终交付，是否存在两个不同版本'],
      needsHumanDecision: [
        '人工确认版本和交付数量；不得自动选择、覆盖或继续执行',
      ],
    };
  }
  if (pending) {
    return {
      ...base,
      caseId: waitingObserved
        ? 'pending_with_waiting_evidence'
        : 'pending_never_accepted',
      workState: waitingObserved
        ? 'pending_with_waiting_evidence'
        : 'pending_not_accepted',
      known: [
        `信件已落盘且仍待取：${letter.letterId}`,
        'Proxy 状态未记录该信已消费',
        '没有该 letterId 的报告或工作回执',
        waitingObserved
          ? '持久化等待文件有等待记录（需核对是否来自仍存活的 Proxy）'
          : '未发现接信后的等待记录',
      ],
      unknown: [
        '员工会话是否启动、是否读到初始提示',
        '员工之后是否会自行进入等待或已经不再运行',
      ],
      needsHumanDecision: [
        '人工查看 DSH 会话/进程与日志后决定：等待、重开会话，或另发新信',
        '不得自动重投原编号信件、伪造接单或把“未进入等待”当作员工拒绝',
      ],
    };
  }
  return {
    ...base,
    caseId: 'not_pending_or_consumed',
    workState: 'unknown_record_state',
    known: ['该信既不在待取列表，也不在已消费列表'],
    unknown: ['可能收件人不匹配、信封无效或索引不一致'],
    needsHumanDecision: ['人工检查信封、绑定和信箱文件；不自动补投'],
  };
}

export function diagnosePersistence(snapshot, options = {}) {
  const classified = snapshot.letters.map((letter) =>
    classifyLetter(snapshot, letter, options)
  );
  return {
    recipient: snapshot.recipient,
    letters: classified,
    invalidInboxFiles: snapshot.invalidInboxFiles,
    invalidOutboxFiles: snapshot.invalidOutboxFiles,
    automaticActions: [],
    sessionRecovery: 'unknown',
  };
}
