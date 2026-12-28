// Deterministic card fixtures for RL-006 offline tests only. They are not the
// real DSH employee's output and are never substituted for the real pilot run.

import { REQUIRED_REFS } from './rules.mjs';

export const draftCard = [
  '# DSH 值班与断线排查卡',
  '',
  '## 1. 等信',
  '- 员工此刻阻塞在 receive，持久化等待文件显示 waiting 及对应调用；信箱没有待取的新信。',
  '- 这只说明在等下一封；工作是否已验收、连接是否稳定要分别看其他记录。',
  '',
  '## 2. 未接单',
  '- 信已经落盘但不在已消费列表、没有报告和工作回执；不能算员工已接单。',
  '- 先核对员工是否启动、是否进入等待；不要自动重投或伪造接单记录。',
  '',
  '## 3. 已交付但断线',
  '- 报告和交付通知都已落盘，但验收账本仍是 pending；Proxy 退出只证明连接层事实。',
  '- Proxy 退出不能证明 DSH 会话也退出；断线后的工作结果仍是一份待验收交付，不能重派或重投。',
  '',
  '## 4. 需上级判断',
  '- 只有报告没有回执、Proxy 已消费但未见确认、或状态互相矛盾时，由上级决定等待、补证或另发新信。',
  '- 验收、补发、重投、继续执行或挂起都必须由上级明确决定，程序不代批。',
  '',
].join('\n');

export const revisionCard = [
  '# DSH 值班与断线排查卡',
  '',
  '## 1. 等信',
  '- 员工此刻阻塞在 receive，等待文件显示 waiting 与对应调用；信箱没有待取的新信。',
  '- 等信只说明在等下一封；上一轮是否验收、连接是否稳定必须另看工作记录。',
  '',
  '## 2. 未接单',
  '- 信已落盘但不在已消费列表，也没有报告和工作回执；未接单不能算交付。',
  '- 先核对会话是否启动、是否进入等待；不能自动重投或伪造接单记录。',
  '',
  '## 3. 已交付但断线',
  '- 报告与交付通知都已落盘，但验收账本仍为待验收；Proxy 退出只证明连接层事实。',
  '- 不能因为 Proxy 退出就推断 DSH 会话退出；一名员工断线时，另一名员工仍可在原会话完成新任务。',
  '',
  '## 4. 需上级判断',
  '- 报告与通知之间中断、Proxy 已消费但未见确认、或记录互相矛盾时，交给上级决定。',
  '- 验收、补发、重投、继续执行、挂起和重新接入都由上级决定；程序不自动代批或重启。',
  '',
  '## 5. 证据出处',
  '- RL-004 双员工四份结果的核对：`evidence/refs/RL-004-verification-excerpt.json`。',
  '- A 的故障、退出观测与最后确认动作：`evidence/refs/RL-005-fault-a.json`。',
  '- A 原交付仍待验收、后续信未决：`evidence/refs/RL-005-status-after-a-fault.json`。',
  '- B 在 A 断线后仍能工作：`evidence/refs/RL-005-B2-report.json`、`evidence/refs/RL-005-B2-receipt.json`；状态引用 `evidence/refs/RL-005-status-after-b-new-task.json`（B 的 `work.counts.reportsOnDisk=2`，`connection.proxy.status="running_waiting"`）。',
  '- 恢复边界与人工决定：`evidence/refs/RL-005-recovery-scenarios.md`。',
  '',
].join('\n');

export function expectedRefs() {
  return [...REQUIRED_REFS];
}
