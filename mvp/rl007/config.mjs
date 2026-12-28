// RL-007 preparation/handoff constants. No credentials or task content here.

export const STUDY_RECIPIENT = 'employee-rl007';
export const DEFAULT_TASK_ID = 'RL-007-TRIAL';
export const SENDER_LABEL = '老墨（Codex 会话）';
export const SENDER_KIND = 'codex-session';
export const SENDER_NOTE = '由老墨的 Codex 会话发送；不是院长，也不是真人输入';
export const PROMPT_VERSION = 'rl007-protocol-v1';
export const MAX_WORK_ROUNDS = 3;
export const CLOSE_ACK_REL = 'outbox/close-ack.json';
export const DEFAULT_LIMITS = Object.freeze({
  sessionSeconds: 1800,
  receiveWaitSeconds: 600,
  maxToolCalls: 100,
  maxReceiveCalls: 30,
  waitReceiptSeconds: 300,
});
export const HARD_LIMITS = Object.freeze({
  sessionSeconds: 1800,
  receiveWaitSeconds: 600,
});

export function roundTag(round) {
  if (!Number.isInteger(round) || round < 1) {
    throw new Error('round must be a positive integer');
  }
  return String(round).padStart(3, '0');
}
export function reportPath(round) {
  return `reports/report-${roundTag(round)}.md`;
}
export function receiptPath(round) {
  return `outbox/receipt-${roundTag(round)}.json`;
}
export function workLetterIdForRound(round) {
  return `RL-007-WORK-R${roundTag(round)}`;
}
export function finishLetterIdForRound(round) {
  return `RL-007-FINISH-R${roundTag(round)}`;
}
