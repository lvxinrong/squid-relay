// RL-002 pure relay logic shared by the local Proxy, messenger, and offline
// tests. No I/O, no DSH client, and no credentials belong in this module.

export const ALLOWED_ENVELOPE_FIELDS = Object.freeze([
  'letterId',
  'material',
  'round',
  'taskId',
]);

function isNonEmptyString(value) {
  return typeof value === 'string' && value.length > 0;
}

export function normalizeEnvelope(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('letter is not a JSON object');
  }
  if (!isNonEmptyString(raw.taskId)) {
    throw new Error('letter envelope lacks taskId');
  }
  if (!Number.isInteger(raw.round) || raw.round < 1) {
    throw new Error('letter envelope lacks a positive integer round');
  }
  if (!isNonEmptyString(raw.letterId)) {
    throw new Error('letter envelope lacks letterId');
  }
  if (!isNonEmptyString(raw.material)) {
    throw new Error('letter envelope lacks material');
  }
  // Only the four envelope fields cross the MCP boundary. Extra fields (for
  // example a marker accidentally placed in a letter file) are discarded.
  return {
    letterId: raw.letterId,
    material: raw.material,
    round: raw.round,
    taskId: raw.taskId,
  };
}

export function envelopeHasOnlyAllowedFields(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return false;
  const keys = Object.keys(raw).sort();
  return (
    keys.length === ALLOWED_ENVELOPE_FIELDS.length &&
    keys.every((key, index) => key === ALLOWED_ENVELOPE_FIELDS[index])
  );
}

export function sortLetters(letters) {
  return letters
    .map((letter) => normalizeEnvelope(letter))
    .sort((left, right) => {
      if (left.round !== right.round) return left.round - right.round;
      return left.letterId.localeCompare(right.letterId);
    });
}

// The first unconsumed letter is selected. A letter saved before the first
// receive() is therefore returned immediately; a consumed old letter is never
// selected again.
export function selectNextLetter(letters, consumedLetterIds = []) {
  const consumed = new Set(consumedLetterIds);
  const sorted = sortLetters(letters);
  return sorted.find((letter) => !consumed.has(letter.letterId)) ?? null;
}

export function consumeLetter(state, letter) {
  const normalized = normalizeEnvelope(letter);
  const consumed = new Set(state?.consumedLetterIds ?? []);
  if (consumed.has(normalized.letterId)) {
    throw new Error(`letter already consumed: ${normalized.letterId}`);
  }
  consumed.add(normalized.letterId);
  return {
    ...state,
    consumedLetterIds: [...consumed].sort(),
  };
}

export function validateReceipt(receipt, expected) {
  const checks = {
    letterId: receipt?.letterId === expected?.letterId,
    taskId: receipt?.taskId === expected?.taskId,
    round: receipt?.round === expected?.round,
    material: receipt?.material === expected?.material,
    materialVersion: receipt?.materialVersion === expected?.materialVersion,
    marker:
      isNonEmptyString(expected?.marker) && receipt?.marker === expected?.marker,
    sessionAlias: receipt?.sessionAlias === expected?.sessionAlias,
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
  };
}

// The second letter may be generated only after both the first receipt is
// verified and the second receive() is confirmed waiting. If the conditions
// finish at different times, the later one starts the 30-second clock.
export function computeSecondLetterReleaseEpoch({
  receipt1VerifiedEpoch,
  secondWaitStartEpoch,
  minDelayMs,
}) {
  if (
    !Number.isFinite(receipt1VerifiedEpoch) ||
    !Number.isFinite(secondWaitStartEpoch) ||
    !Number.isFinite(minDelayMs) ||
    minDelayMs < 0
  ) {
    throw new Error('invalid second-letter timing inputs');
  }
  return Math.max(receipt1VerifiedEpoch, secondWaitStartEpoch) + minDelayMs;
}
