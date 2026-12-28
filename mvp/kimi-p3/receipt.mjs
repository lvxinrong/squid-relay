// P4: Kimi Desktop KAP receipt for a single P3 dispatch. No transcript access.
import { existsSync, linkSync, readFileSync, unlinkSync, writeFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'

const read = path => JSON.parse(readFileSync(path, 'utf8'))
function requireThat(ok, reason) {
  if (!ok) throw Error(reason)
}

export function taskFolder(id, home = homedir()) {
  requireThat(/^P3-[0-9a-f]{16}$/.test(id), 'invalid dispatch id')
  return join(home, '.squid-relay', 'probes', 'kimi-p3', id)
}

export function findReply(turns, id) {
  // KAP 2.11 puts prompt_ids on the user item, not the enclosing turn.
  const candidates = turns.filter(t => t.items?.some(item =>
    item.type === 'user_message' && item.prompt_ids?.includes(id)))
  if (!candidates.length) return null
  requireThat(candidates.length === 1, 'ambiguous turn')
  const [turn] = candidates
  const users = turn.items.filter(i => i.type === 'user_message')
  requireThat(users.length === 1 && users[0].prompt_ids.length === 1 &&
    users[0].text === '[SQUID-RELAY:DISPATCH:' + id + ']', 'mixed or unexpected input')
  if (turn.status !== 'ended') return null
  requireThat(turn.kind === 'agent' && turn.outcome === 'completed' && turn.turn_id,
    'turn did not complete successfully')
  const answers = turn.items.filter(i => i.type === 'assistant_message')
  const answer = answers[0]
  requireThat(answers.length === 1 && answer.status === 'ended' &&
    turn.items.indexOf(answer) > turn.items.indexOf(users[0]) &&
    typeof answer.text === 'string' && answer.text.trim(), 'ambiguous or empty final answer')
  return { id, turn_id: turn.turn_id, source: 'kimi-kap', status: 'pending_review', text: answer.text }
}

function publish(file, result) {
  // A second collector must not overwrite a previously published receipt.
  const tmp = file + '.' + randomUUID()
  writeFileSync(tmp, JSON.stringify(result) + '\n', { flag: 'wx', mode: 0o600 })
  try {
    linkSync(tmp, file)
  } catch (e) {
    if (e.code !== 'EEXIST') throw e
    const old = read(file)
    requireThat(old.id === result.id && old.turn_id === result.turn_id && old.text === result.text,
      'conflicting receipt')
  } finally {
    unlinkSync(tmp)
  }
  return read(file)
}

export async function collect(id, api, { home = homedir(), timeout = 60000, interval = 1200 } = {}) {
  const folder = taskFolder(id, home)
  const board = read(join(folder, 'board.json'))
  const letter = read(join(folder, 'letter.json'))
  const accepted = read(join(folder, 'accepted.json'))
  const sid = board.session_id
  requireThat(board.id === id && letter.letterId === id && letter.taskId === id &&
    letter.recipient === sid && accepted.id === id && accepted.matched === true, 'unconfirmed dispatch')
  const file = join(folder, 'receipt.json')
  if (existsSync(file)) {
    const saved = read(file)
    requireThat(saved.id === id && saved.turn_id && saved.text, 'invalid saved receipt')
    return saved
  }
  const session = await api.session(sid)
  requireThat(session.id === sid && session.cwd === board.cwd && !session.host_id &&
    session.archived === false, 'wrong or unavailable target')
  const deadline = Date.now() + timeout
  do {
    const result = findReply(await api.turns(sid), id)
    if (result) {
      const claim = read(join(folder, 'claimed.json'))
      requireThat(claim.id === id && claim.event === 'UserPromptSubmit', 'no matching plugin claim')
      return publish(file, result)
    }
    if (Date.now() >= deadline) break
    await delay(interval)
  } while (Date.now() <= deadline)
  throw Error('no completed matching turn in recent history; no resend')
}
