// Offline integration: real Relay envelope + actual plugin command, isolated HOME.
import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtempSync, readFileSync, existsSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { prepare } from './prepare.mjs'

const plugin = fileURLToPath(new URL('../../plugins/kimi-code/', import.meta.url))
const json = file => JSON.parse(readFileSync(file, 'utf8'))
const { hooks } = json(join(plugin, 'kimi.plugin.json'))
assert.deepEqual(hooks.map(h => h.event), ['UserPromptSubmit'])
const [hook] = hooks
const matches = new RegExp(hook.matcher)
const home = mkdtempSync(join(tmpdir(), 'relay-p3-'))
const target = { id: 'session_a', cwd: '/tmp/squid-relay', archived: false,
  activity: 'idle', pending_interaction: 'none' }
function run(payload) {
  return new Promise((resolve, reject) => {
    const p = spawn('/bin/sh', ['-c', hook.command], {cwd: plugin, timeout: hook.timeout * 1000,
      env: {HOME: home, PATH: '/usr/bin:/bin'}})
    let out = '', err = ''
    p.stdout.on('data', b => { out += b })
    p.stderr.on('data', b => { err += b })
    p.on('error', reject)
    p.on('close', code => code === 0 && !err ? resolve(out.trim()) : reject(Error(err || String(code))))
    p.stdin.end(JSON.stringify(payload))
  })
}
try {
  for (const fields of [{activity:'turn'}, {host_id:'remote'}, {pending_interaction:'approval'}, {archived:true}]) {
    assert.throws(() => prepare({...target,...fields},home))
  }
  const {id,folder,request} = prepare(target,home)
  const board = json(join(folder, 'board.json'))
  const marker = board.task.match(/[0-9a-f]{20}/)[0]
  assert.ok(!JSON.stringify([request,json(join(folder,'letter.json'))]).includes(marker))
  const signal = request.content[0].text
  assert.ok(matches.test(signal))
  for (const s of ['hello', '请解释 ' + signal, signal + ' extra', '[SQUID-RELAY:DISPATCH:../foo]']) {
    assert.ok(!matches.test(s))
  }
  console.log('PASS target preconditions, matcher, no task or marker in dispatch')
  const event = {hook_event_name:'UserPromptSubmit', session_id:target.id, cwd:target.cwd,
    agent_id:'main', is_steer:false, prompt:request.content}
  const claim = join(folder,'claimed.json')
  for (const wrong of [{session_id:'session_b'}, {cwd:'/tmp/squid-office'}, {is_steer:true},
    {agent_id:'sub'}, {hook_event_name:'SessionStart'}, {prompt:signal+'extra'},
    {prompt:[...request.content,...request.content]}, {prompt:signal.replace(id,'P3-0000000000000000')}]) {
    assert.equal(await run({...event,...wrong}), '')
  }
  assert.ok(!existsSync(claim))
  console.log('PASS wrong session, workspace, steer, agent, event, prompt, multipart and unknown ID')
  const results = await Promise.all([run(event),run(event)])
  assert.equal(results.filter(Boolean).length,1)
  assert.deepEqual(JSON.parse(results.find(Boolean)), {hookSpecificOutput:{additionalContext:board.task}})
  assert.equal(await run(event),'')
  assert.equal(json(claim).id,id)
  assert.ok(!JSON.stringify(json(claim)).includes(marker))
  console.log('PASS one context under simultaneous delivery, no replay')
  const next = prepare(target,home)
  const path = join(next.folder,'board.json')
  writeFileSync(path, JSON.stringify({...json(path), expires_ms:0}))
  assert.equal(await run({...event, prompt:next.request.content}), '')
  writeFileSync(path,'{')
  assert.equal(await run({...event, prompt:next.request.content}), '')
  assert.ok(!existsSync(join(next.folder,'claimed.json')))
  console.log('PASS expired and damaged board, no claim')
} finally {
  rmSync(home,{recursive:true,force:true})
}
