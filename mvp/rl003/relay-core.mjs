// RL-003 pure relay logic. No I/O, no DSH, no credentials.

export const WORK_ENVELOPE_FIELDS = Object.freeze([
  'kind',
  'letterId',
  'material',
  'recipient',
  'round',
  'taskId',
]);
export const FINISH_ENVELOPE_FIELDS = Object.freeze([
  'decision',
  'kind',
  'letterId',
  'material',
  'recipient',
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
  if (raw.kind !== 'work' && raw.kind !== 'finish') {
    throw new Error('letter kind must be work or finish');
  }
  if (!isNonEmptyString(raw.taskId)) throw new Error('letter lacks taskId');
  if (!Number.isInteger(raw.round) || raw.round < 1) {
    throw new Error('letter lacks a positive integer round');
  }
  if (!isNonEmptyString(raw.letterId)) throw new Error('letter lacks letterId');
  if (!isNonEmptyString(raw.material)) throw new Error('letter lacks material');
  if (!isNonEmptyString(raw.recipient)) {
    throw new Error('letter lacks recipient');
  }

  if (raw.kind === 'finish') {
    if (!isNonEmptyString(raw.decision)) {
      throw new Error('finish letter lacks decision');
    }
    return {
      decision: raw.decision,
      kind: 'finish',
      letterId: raw.letterId,
      material: raw.material,
      recipient: raw.recipient,
      round: raw.round,
      taskId: raw.taskId,
    };
  }

  // Extra fields (for example a marker accidentally placed in a letter file)
  // never cross the MCP boundary.
  return {
    kind: 'work',
    letterId: raw.letterId,
    material: raw.material,
    recipient: raw.recipient,
    round: raw.round,
    taskId: raw.taskId,
  };
}

export function envelopeHasOnlyAllowedFields(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return false;
  const expected =
    raw.kind === 'finish' ? FINISH_ENVELOPE_FIELDS : WORK_ENVELOPE_FIELDS;
  const keys = Object.keys(raw).sort();
  return (
    keys.length === expected.length &&
    keys.every((key, index) => key === expected[index])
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

export function dedupeLettersByLetterId(letters) {
  const seen = new Set();
  const out = [];
  for (const raw of letters) {
    const letter = normalizeEnvelope(raw);
    if (seen.has(letter.letterId)) continue;
    seen.add(letter.letterId);
    out.push(letter);
  }
  return out;
}

export function isForRecipient(letter, recipient) {
  return normalizeEnvelope(letter).recipient === recipient;
}

export function normalizeTaskBindings(raw, recipient) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('task bindings must be a JSON object');
  }
  const dynamic = raw.version === 2;
  if (raw.version !== 1 && !dynamic) {
    throw new Error('unsupported task bindings version');
  }
  if (raw.recipient !== undefined && raw.recipient !== recipient) {
    throw new Error('task binding recipient mismatch');
  }
  if (!Array.isArray(raw.tasks) || raw.tasks.length === 0) {
    throw new Error('task bindings need a non-empty tasks array');
  }
  const tasks = {};
  for (const rawTask of raw.tasks) {
    if (!isNonEmptyString(rawTask?.taskId)) {
      throw new Error('task binding lacks taskId');
    }
    if (Object.prototype.hasOwnProperty.call(tasks, rawTask.taskId)) {
      throw new Error(`duplicate task binding: ${rawTask.taskId}`);
    }
    if (
      !Array.isArray(rawTask.workRounds) ||
      (!dynamic && rawTask.workRounds.length === 0)
    ) {
      throw new Error(`task ${rawTask.taskId} has no workRounds`);
    }
    const workRounds = {};
    for (let index = 0; index < rawTask.workRounds.length; index += 1) {
      const item = rawTask.workRounds[index];
      if (item?.round !== index + 1) {
        throw new Error(`task ${rawTask.taskId} workRounds must be contiguous from 1`);
      }
      if (!isNonEmptyString(item.material)) {
        throw new Error(`task ${rawTask.taskId} work round lacks material`);
      }
      workRounds[String(item.round)] = {
        round: item.round,
        material: item.material,
      };
    }
    const rawFinish = rawTask.finish;
    let finish = null;
    if (rawFinish !== undefined && rawFinish !== null) {
      if (
        rawFinish.round !== rawTask.workRounds.length ||
        !isNonEmptyString(rawFinish.material) ||
        !isNonEmptyString(rawFinish.decision)
      ) {
        throw new Error(`task ${rawTask.taskId} has an invalid finish binding`);
      }
      finish = {
        round: rawFinish.round,
        material: rawFinish.material,
        decision: rawFinish.decision,
      };
    } else if (!dynamic) {
      throw new Error(`task ${rawTask.taskId} has an invalid finish binding`);
    }
    tasks[rawTask.taskId] = {
      taskId: rawTask.taskId,
      recipient,
      workRounds,
      finish,
    };
  }
  return tasks;
}

export function registerTaskBindings(state, rawBindings, recipient) {
  return {
    ...state,
    bindings: normalizeTaskBindings(rawBindings, recipient),
    requireBindings: true,
  };
}

function taskRecord(state, taskId) {
  return state?.tasks &&
    typeof state.tasks === 'object' &&
    Object.prototype.hasOwnProperty.call(state.tasks, taskId)
    ? state.tasks[taskId]
    : null;
}

function bindingRecord(state, taskId) {
  return state?.bindings &&
    typeof state.bindings === 'object' &&
    Object.prototype.hasOwnProperty.call(state.bindings, taskId)
    ? state.bindings[taskId]
    : null;
}

export function workBindingChecks(letter, state, recipient) {
  const normalized = normalizeEnvelope(letter);
  const task = taskRecord(state, normalized.taskId);
  const binding = bindingRecord(state, normalized.taskId);
  const maxRound = Number.isInteger(task?.maxDeliveredWorkRound)
    ? task.maxDeliveredWorkRound
    : 0;
  const expectedRound = maxRound + 1;
  const checks = {
    recipient: normalized.recipient === recipient,
    taskNotFinished: task?.finished !== true,
    taskKnownOrFirst: Boolean(task) || normalized.round === 1,
    roundIsNext: normalized.round === expectedRound,
    bindingRequired:
      state?.requireBindings === true ? Boolean(binding) : true,
    bindingRoundSupported: binding
      ? Boolean(binding.workRounds?.[String(normalized.round)])
      : state?.requireBindings !== true,
    materialMatches: binding
      ? binding.workRounds?.[String(normalized.round)]?.material ===
        normalized.material
      : state?.requireBindings !== true,
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
  };
}

export function finishBindingChecks(letter, state, recipient) {
  const normalized = normalizeEnvelope(letter);
  const task = taskRecord(state, normalized.taskId);
  const binding = bindingRecord(state, normalized.taskId);
  const checks = {
    kindFinish: normalized.kind === 'finish',
    recipient: normalized.recipient === recipient,
    taskKnown: Boolean(task),
    taskNotFinished: Boolean(task) && task.finished !== true,
    bindingPresent: Boolean(binding),
    bindingRecipient: binding ? binding.recipient === recipient : false,
    bindingFinishPresent: Boolean(binding?.finish),
    roundMatchesWork: Boolean(task)
      ? normalized.round === task.maxDeliveredWorkRound
      : false,
    bindingRoundMatches: binding?.finish
      ? normalized.round === binding.finish.round
      : false,
    materialMatches: binding?.finish
      ? normalized.material === binding.finish.material
      : false,
    decisionMatches: binding?.finish
      ? normalized.decision === binding.finish.decision
      : false,
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
  };
}

// Validate a candidate letter against the actual task state and task binding.
// A rejected finish/letter is not consumed and cannot change task state.
export function validateCandidate(letter, state, recipient) {
  const normalized = normalizeEnvelope(letter);
  const consumed = new Set(state?.consumedLetterIds ?? []);
  if (normalized.recipient !== recipient) {
    return {
      deliverable: false,
      reason: 'wrong_recipient',
      checks: { recipient: false },
    };
  }
  if (consumed.has(normalized.letterId)) {
    return {
      deliverable: false,
      reason: 'already_consumed',
      checks: { consumed: false },
    };
  }
  if (normalized.kind === 'work') {
    const check = workBindingChecks(normalized, state, recipient);
    let reason = null;
    if (!check.checks.taskNotFinished) reason = 'task_finished';
    else if (!check.checks.taskKnownOrFirst) reason = 'task_unknown';
    else if (!check.checks.roundIsNext) reason = 'round_not_next';
    else if (!check.checks.bindingRequired) reason = 'binding_missing';
    else if (!check.checks.bindingRoundSupported) reason = 'binding_round_missing';
    else if (!check.checks.materialMatches) reason = 'material_version_mismatch';
    return {
      deliverable: check.valid,
      reason,
      checks: check.checks,
    };
  }
  const check = finishBindingChecks(normalized, state, recipient);
  let reason = null;
  if (!check.checks.taskKnown) reason = 'finish_task_unknown';
  else if (!check.checks.taskNotFinished) reason = 'finish_task_finished';
  else if (!check.checks.roundMatchesWork) reason = 'finish_round_mismatch';
  else if (!check.checks.bindingPresent) reason = 'finish_binding_missing';
  else if (!check.checks.bindingRecipient) {
    reason = 'finish_binding_recipient_mismatch';
  } else if (!check.checks.bindingFinishPresent) {
    reason = 'finish_binding_missing';
  } else if (!check.checks.bindingRoundMatches) {
    reason = 'finish_round_mismatch';
  } else if (!check.checks.materialMatches) {
    reason = 'finish_material_mismatch';
  } else if (!check.checks.decisionMatches) {
    reason = 'finish_decision_mismatch';
  }
  return {
    deliverable: check.valid,
    reason,
    checks: check.checks,
  };
}

// A work letter must be the next work round for that task; finish requires a
// real task state and a registered finish binding. Different tasks keep their
// own rounds, so a new task can start at round 1 after an older task finished.
export function isExpiredOrUndeliverable(letter, state) {
  const normalized = normalizeEnvelope(letter);
  const task = taskRecord(state, normalized.taskId);
  if (normalized.kind === 'work') {
    const maxRound = Number.isInteger(task?.maxDeliveredWorkRound)
      ? task.maxDeliveredWorkRound
      : 0;
    if (task?.finished === true) return true;
    if (normalized.round !== maxRound + 1) return true;
    return false;
  }
  if (!task || task.finished === true) return true;
  if (normalized.round !== task.maxDeliveredWorkRound) return true;
  return false;
}

export function selectNextDeliverable(letters, state, recipient) {
  const candidates = [];
  for (const raw of letters) {
    let candidate;
    try {
      candidate = normalizeEnvelope(raw);
    } catch {
      continue;
    }
    const validation = validateCandidate(candidate, state, recipient);
    if (validation.deliverable) candidates.push(candidate);
  }
  const sorted = sortLetters(dedupeLettersByLetterId(candidates));
  return sorted[0] ?? null;
}

export function applyDelivery(state, letter) {
  const normalized = normalizeEnvelope(letter);
  const consumed = new Set(state?.consumedLetterIds ?? []);
  if (consumed.has(normalized.letterId)) {
    throw new Error(`letter already consumed: ${normalized.letterId}`);
  }
  consumed.add(normalized.letterId);
  const tasks = {
    ...(state?.tasks && typeof state.tasks === 'object' ? state.tasks : {}),
  };
  let task = taskRecord(state, normalized.taskId);
  // Backward-compatible migration for legacy state used by earlier replay
  // scripts: a top-level maxDeliveredWorkRound applies to the first task seen.
  if (
    !task &&
    state?.tasks === undefined &&
    Number.isInteger(state?.maxDeliveredWorkRound)
  ) {
    task = {
      maxDeliveredWorkRound: state.maxDeliveredWorkRound,
      finished: state.finished === true,
    };
  }
  if (!task) {
    task = { maxDeliveredWorkRound: 0, finished: false };
  }
  if (task.finished === true) {
    throw new Error(`task is already finished: ${normalized.taskId}`);
  }
  const binding = bindingRecord(state, normalized.taskId);
  if (normalized.kind === 'work') {
    if (normalized.round !== task.maxDeliveredWorkRound + 1) {
      throw new Error(
        `work letter round ${normalized.round} is not next for ${normalized.taskId}`
      );
    }
    if (binding) {
      const expected = binding.workRounds?.[String(normalized.round)];
      if (!expected || expected.material !== normalized.material) {
        throw new Error(
          `work material does not match task binding: ${normalized.material}`
        );
      }
    } else if (state?.requireBindings === true) {
      throw new Error(`task binding missing: ${normalized.taskId}`);
    }
    task = {
      ...task,
      maxDeliveredWorkRound: normalized.round,
    };
    tasks[normalized.taskId] = task;
  } else {
    if (!taskRecord(state, normalized.taskId)) {
      throw new Error(`finish for unknown task: ${normalized.taskId}`);
    }
    if (normalized.round !== task.maxDeliveredWorkRound) {
      throw new Error(
        `finish round ${normalized.round} does not match work round for ${normalized.taskId}`
      );
    }
    if (binding?.finish) {
      if (
        binding.finish.round !== normalized.round ||
        binding.finish.material !== normalized.material ||
        binding.finish.decision !== normalized.decision
      ) {
        throw new Error('finish does not match task binding');
      }
    } else if (binding || state?.requireBindings === true) {
      throw new Error(`finish binding missing: ${normalized.taskId}`);
    }
    task = {
      ...task,
      finished: true,
      finishLetterId: normalized.letterId,
    };
    tasks[normalized.taskId] = task;
  }
  const next = {
    ...state,
    consumedLetterIds: [...consumed].sort(),
    tasks,
    maxDeliveredWorkRound: task.maxDeliveredWorkRound,
    finished: task.finished === true,
  };
  return next;
}

export function pendingLetters(letters, state, recipient) {
  const consumed = new Set(state?.consumedLetterIds ?? []);
  const matching = letters
    .map((letter) => normalizeEnvelope(letter))
    .filter(
      (letter) =>
        letter.recipient === recipient && !consumed.has(letter.letterId)
    );
  return sortLetters(dedupeLettersByLetterId(matching));
}

export function computeTaskAnswer(spec, previousAnswer = null) {
  if (!spec || typeof spec !== 'object') {
    throw new Error('task spec is not an object');
  }
  if (spec.mode === 'concat') {
    if (
      !Array.isArray(spec.segments) ||
      spec.segments.length === 0 ||
      !spec.segments.every(isNonEmptyString)
    ) {
      throw new Error('concat spec segments are invalid');
    }
    return spec.segments.join('');
  }
  if (spec.mode === 'wrap_previous') {
    if (
      !isNonEmptyString(spec.prefix) ||
      !isNonEmptyString(spec.suffix) ||
      typeof previousAnswer !== 'string'
    ) {
      throw new Error('wrap_previous spec needs prefix, suffix, and previous answer');
    }
    return `${spec.prefix}${previousAnswer}${spec.suffix}`;
  }
  throw new Error(`unknown task spec mode: ${spec.mode}`);
}

export function parseTaskSpec(taskText) {
  const match = taskText.match(/```task-spec\s*\n([\s\S]*?)\n```/);
  if (!match) throw new Error('task sheet has no task-spec block');
  return JSON.parse(match[1]);
}

export function validateWorkReport(report, expected) {
  const checks = {
    taskId: report?.taskId === expected?.taskId,
    round: report?.round === expected?.round,
    letterId: report?.letterId === expected?.letterId,
    material: report?.material === expected?.material,
    materialVersion: report?.materialVersion === expected?.materialVersion,
    marker: isNonEmptyString(expected?.marker) && report?.marker === expected.marker,
    answer: typeof expected?.answer === 'string' && report?.answer === expected.answer,
    basedOnReport: report?.basedOnReport === expected?.basedOnReport,
    answerDiffersFromPrevious:
      expected?.previousAnswer == null ||
      (typeof expected.previousAnswer === 'string' &&
        report?.answer !== expected.previousAnswer),
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
  };
}

export function validateWorkReceipt(receipt, expected) {
  const checks = {
    taskId: receipt?.taskId === expected?.taskId,
    round: receipt?.round === expected?.round,
    letterId: receipt?.letterId === expected?.letterId,
    material: receipt?.material === expected?.material,
    materialVersion: receipt?.materialVersion === expected?.materialVersion,
    marker: isNonEmptyString(expected?.marker) && receipt?.marker === expected.marker,
    reportPath: receipt?.reportPath === expected?.reportPath,
    answer: typeof expected?.answer === 'string' && receipt?.answer === expected.answer,
    sessionAlias: receipt?.sessionAlias === expected?.sessionAlias,
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
  };
}

export function validateCloseAck(ack, expected) {
  const checks = {
    taskId: ack?.taskId === expected?.taskId,
    round: ack?.round === expected?.round,
    letterId: ack?.letterId === expected?.letterId,
    material: ack?.material === expected?.material,
    decision: ack?.decision === expected?.decision,
    sessionAlias: ack?.sessionAlias === expected?.sessionAlias,
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
  };
}

export function validateFinishLetter(letter, expected) {
  const normalized = normalizeEnvelope(letter);
  const checks = {
    kind: normalized.kind === 'finish',
    taskId: normalized.taskId === expected?.taskId,
    round: normalized.round === expected?.round,
    letterId: normalized.letterId === expected?.letterId,
    material: normalized.material === expected?.material,
    recipient: normalized.recipient === expected?.recipient,
    decision: normalized.decision === expected?.decision,
  };
  return {
    valid: Object.values(checks).every(Boolean),
    checks,
  };
}
