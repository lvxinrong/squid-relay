// Local desktop only. Resolve the KAP instance once per experiment.
import { readFileSync, readdirSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { prepare } from './prepare.mjs'
import { collect, taskFolder } from './receipt.mjs'

function desktop() {
  const root = join(homedir(), '.kimi-code')
  const directory = join(root, 'server/instances')
  const servers = readdirSync(directory).filter(f => f.endsWith('.json'))
    .map(f => JSON.parse(readFileSync(join(directory, f), 'utf8')))
    .filter(s => s.product === 'kimi-code-desktop' && s.host === '127.0.0.1')
  if (servers.length !== 1 || !Number.isInteger(servers[0].port)) throw Error('expected one local Kimi desktop')
  const base = 'http://127.0.0.1:' + servers[0].port + '/api/v1/sessions/'
  const token = readFileSync(join(root, 'server.token'), 'utf8').trim()
  async function query(sid, suffix = '', request) {
    if (!/^session_[0-9a-f-]+$/.test(sid)) throw Error('invalid session')
    const res = await fetch(base + sid + suffix, {
      method: request ? 'PUT' : 'GET', redirect: 'error', signal: AbortSignal.timeout(8000),
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
      body: request && JSON.stringify(request),
    })
    if (!res.ok) throw Error('desktop HTTP ' + res.status)
    const obj = await res.json()
    if (obj.code !== 0) throw Error('desktop KAP ' + obj.code)
    return obj.data
  }
  return {
    session: sid => query(sid),
    turns: async sid => (await query(sid, '/agents/main/turns?page_size=6')).turns,
    submit: (sid, id, request) => query(sid, '/prompts/' + id, request),
  }
}

export async function sendOnce(sid, api) {
  const s = await api.session(sid)
  if (s.id !== sid || s.cwd !== resolve('.') || !s.workspace_id) throw Error('target mismatch')
  const { id, folder, request } = prepare(s)
  const fresh = await api.session(sid)
  if (fresh.id !== sid || fresh.cwd !== s.cwd || fresh.workspace_id !== s.workspace_id ||
      fresh.host_id || fresh.archived !== false || fresh.activity !== 'idle' ||
      fresh.pending_interaction !== 'none') throw Error('target changed or busy')
  const save = (name, data) => writeFileSync(join(folder, name), JSON.stringify(data) + '\n',
    {flag: 'wx', mode: 0o600})
  save('attempt.json', { id, time: Date.now() })
  console.error('Relay dispatch', id)
  const submitted = await api.submit(sid, id, request)
  if (submitted.prompt_id !== id) throw Error('prompt id mismatch; no resend')
  save('accepted.json', { id, matched: true })
  return collect(id, api)
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const [mode, value] = process.argv.slice(2)
  if (mode === 'show') {
    console.log(readFileSync(join(taskFolder(value), 'receipt.json'), 'utf8').trim())
  } else if (mode === 'collect') {
    console.log(JSON.stringify(await collect(value, desktop())))
  } else if (mode === 'send-one' && process.argv.length === 4) {
    console.log(JSON.stringify(await sendOnce(value, desktop())))
  } else {
    throw Error('expected show <dispatch> or collect <dispatch> or send-one <session>')
  }
}
