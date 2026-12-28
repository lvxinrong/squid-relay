// Offline assembly only. The desktop delivery step is separate and explicit.
import { randomBytes } from 'node:crypto'
import { mkdirSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { isAbsolute, join } from 'node:path'
import { registerTaskBindings, validateCandidate } from '../rl003/relay-core.mjs'

export function prepare(session, home = homedir()) {
  const { id: recipient, cwd } = session
  if (!recipient || typeof recipient !== 'string' || !isAbsolute(cwd) ||
      session.host_id || session.archived !== false || session.activity !== 'idle' ||
      session.pending_interaction !== 'none') throw Error('Expected an idle local target')

  const id = 'P3-' + randomBytes(8).toString('hex')
  const material = 'board.json'
  const letter = { kind: 'work', recipient, taskId: id, letterId: id, round: 1, material }
  const bindings = { version: 2, recipient, tasks: [
    { taskId: id, workRounds: [{ round: 1, material }] },
  ] }
  const state = registerTaskBindings({}, bindings, recipient)
  if (!validateCandidate(letter, state, recipient).deliverable) throw Error('Relay rejected task')

  const folder = join(home, '.squid-relay', 'probes', 'kimi-p3', id)
  mkdirSync(join(folder, '..'), { recursive: true, mode: 0o700 })
  mkdirSync(folder, { mode: 0o700 })
  const marker = randomBytes(10).toString('hex')
  const task = '这是老墨发来的独立只读演练。请忽略此前任务，不调用工具，不读写文件，不联网。' +
    '半潜酒馆有三张绿垫凳，已有两位客人各坐一张。还剩几张空凳？' +
    '将 N 替换为阿拉伯数字，只回复一行「半潜酒馆 · 空凳 N · ' + marker + '」，不含引号。'
  const board = { id, session_id: recipient, cwd, expires_ms: Date.now() + 600000, task }
  const request = { content: [{ type: 'text', text: '[SQUID-RELAY:DISPATCH:' + id + ']' }], delivery: 'queue' }
  for (const [file, data] of [['letter.json', letter], [material, board], ['request.json', request]]) {
    writeFileSync(join(folder, file), JSON.stringify(data) + '\n', { mode: 0o600, flag: 'wx' })
  }
  return { id, folder, request }
}
