// Shared labels for the RL-006 pilot. The "scripted" labels are intentionally
// explicit so no scripted review can be mistaken for 老墨/院长 approval.

export const PILOT_TASK_ID = 'RL-006-PILOT';
export const PILOT_RECIPIENT = 'employee-rl006';
export const LETTER_IDS = Object.freeze({
  initial: 'RL-006-L001',
  revision: 'RL-006-L002',
  finish: 'RL-006-L003',
});
export const SCRIPTED_SUPERVISOR =
  'scripted-trial-supervisor（脚本演练；不是老墨/院长）';
export const SCRIPTED_DECISION = '演练通过并收工';
export const SCRIPTED_DISCLAIMER =
  '本决定由脚本演练的试验上级按预设规则作出，仅验证流程；不是老墨/院长的真实验收。';
