import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import {event,onInsert,postgres} from '../postgres.mts'
import {migration,resetCursorToFloor} from '../pg-migration.mts'

const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const source=onInsert('orders',publicOrder)

class ProbeSession extends EventEmitter {
  constructor(){
    super()
    this.log=[]
    this.handler=null
  }
  async query(sql,args=[]){
    const op=sql.match(/\/\* k2:(\w+) \*\//)?.[1]??sql
    this.log.push(op)
    if(this.handler)return this.handler(op,sql,args)
    return {rows:[]}
  }
}

test('resetToFloor recusa chamada concorrente no mesmo cliente com CLIENT_BUSY',async()=>{
  const c=new ProbeSession()
  let release,started
  const entered=new Promise(r=>{started=r})
  c.handler=op=>{
    if(op==='reset')return new Promise(r=>{release=r;started()})
    if(op==='reset_result')return {rows:[{from_pos:'2',to_pos:'4',skipped:'2',reset_done:'true'}]}
    return {rows:[]}
  }
  const app=postgres(c)
  const first=app.resetToFloor(source,'billing')
  await entered
  await assert.rejects(app.resetToFloor(source,'inventory'),{code:'CLIENT_BUSY'})
  release({rows:[]})
  assert.deepEqual(await first,{group:'billing',fromPos:'2',toPos:'4',skipped:'2',reset:true})
})

test('resetToFloor falha fechado com INVALID_POSITION para contadores malformados e RESET_FAILED para resultado vazio',async()=>{
  const badRows=[
    {from_pos:null,to_pos:'4',skipped:'4',reset_done:'true'},
    {from_pos:'-1',to_pos:'4',skipped:'5',reset_done:'true'},
    {from_pos:'01',to_pos:'4',skipped:'3',reset_done:'true'},
    {from_pos:'2',to_pos:'abc',skipped:'2',reset_done:'true'},
    {from_pos:'2',to_pos:'4',skipped:'bad',reset_done:'true'}
  ]
  for(const row of badRows){
    const c=new ProbeSession()
    c.handler=op=>op==='reset_result'?{rows:[row]}:{rows:[]}
    await assert.rejects(postgres(c).resetToFloor(source,'billing'),{code:'INVALID_POSITION'})
    assert.equal(c.log.at(-1),'ROLLBACK')
    assert(!c.log.includes('COMMIT'))
  }

  const empty=new ProbeSession()
  empty.handler=()=>({rows:[]})
  await assert.rejects(postgres(empty).resetToFloor(source,'billing'),{code:'RESET_FAILED'})
  assert.equal(empty.log.at(-1),'ROLLBACK')
  assert(!empty.log.includes('COMMIT'))
})

test('resetToFloor mapeia 42P01 para NOT_INSTALLED, não vaza detalhes em RESET_UNKNOWN e rejeita sessão já perdida sem BEGIN',async()=>{
  // 1. 42P01 -> NOT_INSTALLED
  const missing=new ProbeSession()
  missing.handler=op=>{
    if(op==='reset')throw Object.assign(Error('PRIVATE_SECRET_DETAIL'),{code:'42P01'})
    return {rows:[]}
  }
  await assert.rejects(postgres(missing).resetToFloor(source,'billing'),
    e=>e.code==='NOT_INSTALLED'&&!JSON.stringify(e).includes('PRIVATE_SECRET_DETAIL'))
  assert.equal(missing.log.at(-1),'ROLLBACK')

  // 2. RESET_UNKNOWN não vaza mensagem original do erro do driver.
  const unknown=new ProbeSession()
  unknown.handler=op=>{
    if(op==='reset_result')return {rows:[{from_pos:'2',to_pos:'4',skipped:'2',reset_done:'true'}]}
    if(op==='COMMIT')throw Object.assign(Error('PRIVATE_SECRET_DETAIL'),{code:'08006'})
    return {rows:[]}
  }
  await assert.rejects(postgres(unknown).resetToFloor(source,'billing'),
    e=>e.code==='RESET_UNKNOWN'&&!String(e.message).includes('PRIVATE_SECRET_DETAIL')&&!JSON.stringify(e).includes('PRIVATE_SECRET_DETAIL'))

  // 3. Sessão já perdida falha antes de BEGIN.
  const dead=new ProbeSession()
  const app=postgres(dead)
  dead.handler=op=>{
    if(op==='reset'){dead.emit('end');throw Object.assign(Error('lost'),{code:'08006'})}
    if(op==='ROLLBACK')throw Object.assign(Error('lost'),{code:'08006'})
    return {rows:[]}
  }
  await assert.rejects(app.resetToFloor(source,'billing'),{code:'RESET_FAILED'})
  dead.log.length=0
  dead.handler=null
  await assert.rejects(app.resetToFloor(source,'billing'),{code:'SESSION_LOST'})
  assert.deepEqual(dead.log,[])
})

test('resetsColumnsCheck exige attnotnull nas colunas de resets em migration e resetCursorToFloor',()=>{
  for(const [label,sql] of [
    ['migration',migration(source)],
    ['resetCursorToFloor',resetCursorToFloor(source,'billing')]
  ]){
    assert.match(sql,/c\.relname='resets'\s+and\s+a\.attnum>0\s+and\s+not\s+a\.attisdropped\s+and\s+a\.attnotnull\s+and\s+\(/i,
      `${label}: deve exigir attnotnull nas colunas de resets`)
  }
  assert.match(resetCursorToFloor(source,'billing'),/pg_catalog\.hashtextextended\s*\(\s*lock_key\s*,\s*0\s*\)/i,
    'resetCursorToFloor deve usar seed 0 em hashtextextended igual a consume/listen')
})
