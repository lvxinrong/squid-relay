import { exactKeys, nonEmptyString } from './framing.js';
import { MODE_DISPATCH, MODE_RESUME, SIGNAL_KIND } from './signal.js';

const INBOX_TARGETS = new Set(['next-turn', 'next-step']);

function isRelaySourceFor(source, record) {
  return source !== null && typeof source === 'object'
    && source.kind === SIGNAL_KIND
    && source.mode === record.mode
    && source.dispatch_id === record.dispatch_id;
}

function matchesRecord(message, record) {
  if (message === null || typeof message !== 'object' || Array.isArray(message)) return false;
  if (message.role !== 'user' || message.id !== record.prompt_id) return false;
  return isRelaySourceFor(message.source, record);
}

function hasPromptId(message, record) {
  return message !== null && typeof message === 'object' && !Array.isArray(message)
    && message.id === record.prompt_id;
}

function inboxContains(inbox, record) {
  if (inbox === null || typeof inbox !== 'object') return false;
  for (const list of [inbox.nextTurn, inbox.nextStep]) {
    if (!Array.isArray(list)) continue;
    if (list.some(message => matchesRecord(message, record))) return true;
  }
  return false;
}

function queueContains(queues, record) {
  for (const list of [queues['next-turn'], queues['next-step']]) {
    if (list.some(message => matchesRecord(message, record))) return true;
  }
  return false;
}

function sanitizedErrorCode(error) {
  const code = error !== null && typeof error === 'object' ? error.code : undefined;
  if (typeof code === 'string' && /^[A-Za-z0-9_.-]{1,64}$/.test(code)) return code;
  return 'UNKNOWN';
}

function abortedKind(reason) {
  const kind = reason !== null && typeof reason === 'object' ? reason.reason?.kind : undefined;
  if (kind === 'user' || kind === 'parent' || kind === 'hook' || kind === 'disposed' || kind === 'legacy') {
    return kind;
  }
  return 'legacy';
}

function answerText(messageEvent) {
  const content = messageEvent?.data?.message?.content;
  if (!Array.isArray(content)) return undefined;
  const parts = [];
  for (const block of content) {
    if (block === null || typeof block !== 'object' || Array.isArray(block)) return undefined;
    if (block.type === 'text') {
      if (typeof block.text !== 'string') return undefined;
      parts.push(block.text);
    }
  }
  return parts.join('');
}

function emptyResult(record, observation, extra = {}) {
  const result = {
    dispatch_id: record.dispatch_id,
    observation,
    mode: record.mode,
    awaiting_approval: false,
    collection_blocked: false,
    ...extra,
  };
  if (result.awaiting_approval !== true) {
    delete result.approval_episode;
  }
  return result;
}

/**
 * Analyze one native DSH session log for a single delivery. This function is
 * pure: it never mutates the session, never trusts streaming frames, and only
 * returns receipt facts when a unique prompt ID maps to a closed native turn.
 */
export function analyzeDelivery(options) {
  const {
    record,
    events,
    inbox,
    live,
    awaitingApproval = false,
    approvalEpisode,
    inheritedEventCount = 0,
  } = options;
  const ownEvents = Array.isArray(events)
    ? events.filter(event => event !== null && typeof event === 'object' && event.seq >= inheritedEventCount)
    : [];
  const queues = { 'next-turn': [], 'next-step': [] };
  const turns = new Map();
  const inserted = [];
  const claims = [];
  const cancels = [];
  const committed = [];
  let currentTurn;
  let ambiguous = false;
  let historyInvalid = false;

  const findTurn = (turnNumber) => {
    if (!Number.isSafeInteger(turnNumber)) return undefined;
    let turn = turns.get(turnNumber);
    if (turn === undefined) {
      turn = {
        number: turnNumber,
        startSeq: undefined,
        endSeq: undefined,
        end: undefined,
        userMessages: [],
        assistantMessages: [],
      };
      turns.set(turnNumber, turn);
    }
    return turn;
  };

  for (const event of ownEvents) {
    const { type, seq, data } = event;
    if (type === 'turn/start') {
      if (currentTurn !== undefined || data === null || typeof data !== 'object' || !Number.isSafeInteger(data.turn)) {
        historyInvalid = true;
      } else {
        currentTurn = data.turn;
        const turn = findTurn(data.turn);
        if (turn.startSeq !== undefined) historyInvalid = true;
        turn.startSeq = seq;
      }
      continue;
    }
    if (type === 'turn/end') {
      if (currentTurn === undefined || data === null || typeof data !== 'object' || data.turn !== currentTurn) {
        historyInvalid = true;
      } else {
        const turn = findTurn(currentTurn);
        turn.endSeq = seq;
        turn.end = data.reason;
        currentTurn = undefined;
      }
      continue;
    }
    if (type === 'agent/inbox/spliced') {
      if (data === null || typeof data !== 'object' || !INBOX_TARGETS.has(data.target)
        || !Number.isSafeInteger(data.start) || data.start < 0
        || (data.removedCount !== undefined && (!Number.isSafeInteger(data.removedCount) || data.removedCount < 0))
        || !Array.isArray(data.inserted)) {
        historyInvalid = true;
        continue;
      }
      const queue = queues[data.target];
      const removedCount = data.removedCount ?? 0;
      if (data.start > queue.length || data.start + removedCount > queue.length) {
        historyInvalid = true;
        continue;
      }
      const removed = queue.splice(data.start, removedCount, ...data.inserted);
      for (const message of data.inserted) {
        if (matchesRecord(message, record)) inserted.push({ seq, turn: currentTurn });
        else if (hasPromptId(message, record)) ambiguous = true;
      }
      for (const message of removed) {
        if (matchesRecord(message, record)) {
          if (data.outcome === 'canceled') cancels.push({ seq, turn: currentTurn });
          else claims.push({ seq, turn: currentTurn });
        } else if (hasPromptId(message, record)) {
          ambiguous = true;
        }
      }
      continue;
    }
    if (type === 'user/message') {
      const message = data;
      if (message !== null && typeof message === 'object' && hasPromptId(message, record)) {
        if (matchesRecord(message, record)) committed.push({ seq, turn: currentTurn, message });
        else ambiguous = true;
      }
      if (currentTurn !== undefined && turns.has(currentTurn)) {
        turns.get(currentTurn).userMessages.push({ seq, message });
      }
      continue;
    }
    if (type === 'assistant/message') {
      if (currentTurn !== undefined && turns.has(currentTurn)) {
        turns.get(currentTurn).assistantMessages.push({ seq, event });
      }
    }
  }

  if (historyInvalid || ambiguous) {
    return emptyResult(record, 'unknown', {
      collection_blocked: true,
      reason: historyInvalid ? 'history_invalid' : 'ambiguous_prompt',
      awaiting_approval: awaitingApproval === true,
      approval_episode: approvalEpisode,
    });
  }
  if (committed.length > 1) {
    return emptyResult(record, 'unknown', {
      collection_blocked: true,
      reason: 'duplicate_prompt',
      awaiting_approval: awaitingApproval === true,
      approval_episode: approvalEpisode,
    });
  }

  let targetTurnNumber;
  if (committed.length === 1) {
    if (committed[0].turn === undefined) {
      return emptyResult(record, 'unknown', { collection_blocked: true, reason: 'prompt_outside_turn' });
    }
    targetTurnNumber = committed[0].turn;
    if (claims.filter(claim => claim.turn === targetTurnNumber).length > 1) {
      return emptyResult(record, 'unknown', {
        collection_blocked: true,
        reason: 'duplicate_prompt',
      });
    }
  } else if (claims.length === 1) {
    if (claims[0].turn === undefined) {
      return emptyResult(record, 'unknown', { collection_blocked: true, reason: 'claim_outside_turn' });
    }
    targetTurnNumber = claims[0].turn;
  } else if (cancels.length === 1) {
    return emptyResult(record, 'stopped', { awaiting_approval: awaitingApproval === true, approval_episode: approvalEpisode });
  } else if (inboxContains(inbox, record) || queueContains(queues, record)) {
    return emptyResult(record, 'received', { awaiting_approval: awaitingApproval === true, approval_episode: approvalEpisode });
  } else if (inserted.length > 0) {
    return emptyResult(record, 'unknown', {
      collection_blocked: true,
      reason: 'history_incomplete',
      awaiting_approval: awaitingApproval === true,
      approval_episode: approvalEpisode,
    });
  }

  if (targetTurnNumber === undefined) {
    if (record.status === 'not_sent') {
      return emptyResult(record, 'not_sent');
    }
    return emptyResult(record, 'unknown', {
      collection_blocked: true,
      reason: 'history_missing',
      awaiting_approval: awaitingApproval === true,
      approval_episode: approvalEpisode,
    });
  }

  const turn = turns.get(targetTurnNumber);
  if (turn === undefined) {
    return emptyResult(record, 'unknown', { collection_blocked: true, reason: 'history_missing' });
  }
  if (turn.endSeq === undefined) {
    if (!live) {
      return emptyResult(record, 'unknown', {
        collection_blocked: true,
        reason: 'history_incomplete',
        awaiting_approval: awaitingApproval === true,
        approval_episode: approvalEpisode,
      });
    }
    return emptyResult(record, 'running', {
      awaiting_approval: awaitingApproval === true,
      approval_episode: approvalEpisode,
    });
  }

  const reason = turn.end;
  const kind = reason !== null && typeof reason === 'object' ? reason.kind : undefined;
  if (kind === 'completed' || kind === 'max-tokens' || kind === 'error') {
    const base = emptyResult(record, 'completed', {
      awaiting_approval: false,
    });
    if (kind === 'completed') {
      const mixed = turn.userMessages.some(({ message }) => {
        if (message.id === record.prompt_id) return false;
        const sourceKind = message?.source?.kind;
        return sourceKind === 'user' || sourceKind === 'retry'
          || (sourceKind === SIGNAL_KIND && !matchesRecord(message, record));
      });
      if (mixed) {
        return { ...base, collection_blocked: true, reason: 'mixed_input' };
      }
      const lastAssistant = turn.assistantMessages.length > 0
        ? turn.assistantMessages[turn.assistantMessages.length - 1].event
        : undefined;
      const answer = answerText(lastAssistant);
      if (typeof answer !== 'string' || answer.length === 0) {
        return { ...base, collection_blocked: true, reason: 'missing_answer' };
      }
      return {
        ...base,
        terminal: {
          turn_id: String(targetTurnNumber),
          prompt_id: record.prompt_id,
          mode: record.mode,
          outcome: 'REPLIED',
          answer,
        },
      };
    }
    if (kind === 'max-tokens') {
      return {
        ...base,
        terminal: {
          turn_id: String(targetTurnNumber),
          prompt_id: record.prompt_id,
          mode: record.mode,
          outcome: 'ERROR',
          evidence: 'turn_end:max-tokens',
        },
      };
    }
    return {
      ...base,
      terminal: {
        turn_id: String(targetTurnNumber),
        prompt_id: record.prompt_id,
        mode: record.mode,
        outcome: 'ERROR',
        evidence: 'turn_end:error:' + sanitizedErrorCode(reason.error),
      },
    };
  }
  if (kind === 'aborted') {
    return emptyResult(record, 'stopped', {
      terminal: {
        turn_id: String(targetTurnNumber),
        prompt_id: record.prompt_id,
        mode: record.mode,
        outcome: 'INTERRUPTED',
        evidence: 'turn_end:aborted:' + abortedKind(reason),
      },
    });
  }
  if (kind === 'interrupted') {
    return emptyResult(record, 'stopped', {
      terminal: {
        turn_id: String(targetTurnNumber),
        prompt_id: record.prompt_id,
        mode: record.mode,
        outcome: 'INTERRUPTED',
        evidence: 'turn_end:interrupted',
      },
    });
  }
  if (kind === 'blocked') {
    return emptyResult(record, 'stopped', {
      collection_blocked: record.status !== 'blocked',
      reason: record.status === 'blocked' ? undefined : 'turn_blocked',
    });
  }
  if (kind === 'forked') {
    return emptyResult(record, 'stopped');
  }
  return emptyResult(record, 'unknown', { collection_blocked: true, reason: 'turn_reason_unknown' });
}

export function findTraceFromEvents(events, record) {
  let mode;
  let promptId;
  for (const event of Array.isArray(events) ? events : []) {
    const messages = [];
    if (event?.type === 'agent/inbox/spliced' && Array.isArray(event.data?.inserted)) {
      messages.push(...event.data.inserted);
    } else if (event?.type === 'user/message' && event.data !== null && typeof event.data === 'object') {
      messages.push(event.data);
    }
    for (const message of messages) {
      const source = message?.source;
      if (source?.kind !== SIGNAL_KIND || source.dispatch_id !== record.dispatch_id) continue;
      if (source.mode !== MODE_DISPATCH && source.mode !== MODE_RESUME) continue;
      if (!nonEmptyString(message.id)) continue;
      if (mode !== undefined && mode !== source.mode) return { ambiguous: true };
      if (promptId !== undefined && promptId !== message.id) return { ambiguous: true };
      mode = source.mode;
      promptId = message.id;
    }
  }
  if (mode === undefined || promptId === undefined) return undefined;
  return { mode, promptId };
}
