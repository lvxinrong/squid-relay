import { test } from 'node:test'
import assert from 'node:assert/strict'
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { findReply, collect } from './receipt.mjs'
import { sendOnce } from './desktop.mjs'
import { prepare } from './prepare.mjs'

const session = { id:'session_a', workspace_id:'w', cwd:process.cwd(), activity:'idle',
  pending_interaction:'none', archived:false }
const turn = id => ({kind:'agent',turn_id:'turn1',outcome:'completed',status:'ended',items:[
  {type:'user_message',prompt_ids:[id],text:'[SQUID-RELAY:DISPATCH:'+id+']'},
  {type:'reasoning',text:'PRIVATE'},
  {type:'assistant_message',status:'ended',text:'reply',debug:'PRIVATE'},
]})

test('only final text in the right turn, never reasoning, debug or most recent by default', () => {
  const t=turn('target')
  const result=findReply([t,turn('other')],'target')
  assert.equal(result.text,'reply')
  assert.ok(!JSON.stringify(result).includes('PRIVATE'))
  assert.equal(findReply([{...t,status:'running'}],'target'),null)
  assert.equal(findReply([turn('other')],'target'),null)
  assert.throws(()=>findReply([t,t],'target'))
  assert.throws(()=>findReply([{...t,outcome:'failed'}],'target'))
  assert.throws(()=>findReply([{...t,items:t.items.slice(0,2)}],'target'))
  t.items[0].prompt_ids.push('other')
  assert.throws(()=>findReply([t],'target'))
})

test('polling without resending; require exact session and hook claim; atomic receipt', async t => {
  const home=mkdtempSync(join(tmpdir(),'p4-'))
  t.after(()=>rmSync(home,{recursive:true,force:true}))
  const {id,folder}=prepare(session,home)
  const write=(f,data)=>writeFileSync(join(folder,f),JSON.stringify(data))
  const options={home,interval:1,timeout:500}
  const api={session:async()=>session,turns:async()=>[turn(id)]}
  await assert.rejects(collect(id,api,options))
  write('accepted.json',{id,matched:true})
  await assert.rejects(collect(id,{...api,session:async()=>({...session,id:'session_b'})},options))
  await assert.rejects(collect(id,api,options))
  assert.ok(!existsSync(join(folder,'receipt.json')))
  write('claimed.json',{id,event:'UserPromptSubmit'})
  await assert.rejects(collect(id,{...api,turns:async()=>[turn('other')]},{home,timeout:0}))
  let calls=0
  api.turns=async()=>++calls<=2?[]:[turn(id)]
  const [one,two]=await Promise.all([collect(id,api,options),collect(id,api,options)])
  assert.deepEqual(one,two)
  assert.equal(one.status,'pending_review')
  assert.deepEqual(await collect(id,{},options),one)
  assert.equal(JSON.parse(readFileSync(join(folder,'receipt.json'))).text,'reply')
})

test('send once then collect through the adapter using a synthetic host', async t=>{
  const home=mkdtempSync(join(tmpdir(),'p4-run-'))
  t.after(()=>rmSync(home,{recursive:true,force:true}))
  const original=process.env.HOME
  process.env.HOME=home
  t.after(()=>{process.env.HOME=original})
  let submitted=0, dispatch
  const api={ session:async()=>session, turns:async()=>[turn(dispatch)],
    submit:async(sid,id,req)=>{
      submitted++
      assert.equal(sid,session.id)
      assert.equal(req.content[0].text,'[SQUID-RELAY:DISPATCH:'+id+']')
      dispatch=id
      writeFileSync(join(home,'.squid-relay/probes/kimi-p3',id,'claimed.json'),
        JSON.stringify({id,event:'UserPromptSubmit'}))
      return {prompt_id:id}
    }}
  const result=await sendOnce(session.id,api)
  assert.equal(result.id,dispatch)
  assert.equal(submitted,1)
  assert.equal(result.text,'reply')
})
