import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import {event,onInsert,postgres} from '../postgres.mts'
import {grantConsumer,migration,revokeConsumer,signature} from '../pg-migration.mts'

const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const source=onInsert('orders',publicOrder)
const ok={id:7,paid:true}

test('policies RLS e confirmAccess usam pg_has_role(..., USAGE) e nunca MEMBER (PG 16+ NOINHERIT)',async()=>{
  const ddl=migration(source)
  const calls=ddl.match(/pg_has_role\s*\([^)]+\)/gi)??[]
  assert.equal(calls.length,3,'migration deve conter 3 chamadas pg_has_role (consumers + progress USING/WITH CHECK)')
  for(const call of calls){
    assert.match(call,/'USAGE'\s*\)$/,`esperado USAGE em ${call}`)
    assert.doesNotMatch(call,/'MEMBER'/i)
  }

  let accessSql=''
  class Probe extends EventEmitter {
    async query(sql){
      if(sql.includes('k2:meta')){
        const contract=JSON.parse(signature(source));contract.splice(1,1)
        return {rows:[{contract}]}
      }
      if(sql.includes('k2:access')){
        accessSql=sql
        return {rows:[{ok:true}]}
      }
      return {rows:[{position:'0',latest:'0',pending:'0'}]}
    }
  }
  await postgres(new Probe()).status(publicOrder,'inventory')
  assert.match(accessSql,/pg_has_role\s*\([^)]*'USAGE'\s*\)/)
  assert.doesNotMatch(accessSql,/'MEMBER'/i)
})

test('grantConsumer e revokeConsumer bloqueiam o próprio dono (current_user) e serializam acesso a consumers',()=>{
  for(const fn of [grantConsumer,revokeConsumer]){
    const sql=fn(source,'inventory','svc_inventory')
    assert.match(sql,/or\s+'svc_inventory'\s*=\s*current_user/i,'deve impedir grant/revoke sobre current_user')
    assert.match(sql,/lock\s+table\s+"k2_order\.created"\.consumers\s+in\s+share\s+row\s+exclusive\s+mode/i,
      'deve serializar grant/revoke concorrentes na tabela consumers')
  }
})

test('revogação parcial durante listen ocioso revalida acesso antes de executar handler do novo lote',async()=>{
  let allowed=true
  let handlerCalls=0
  class IdleRevokeSession extends EventEmitter {
    constructor(){
      super()
      this.items=[]
      this.log=[]
      this.ready=null
    }
    async query(sql,args=[]){
      const op=sql.match(/\/\* k2:(\w+) \*\//)?.[1]??sql
      this.log.push(op)
      if(op==='meta'){
        const contract=JSON.parse(signature(source));contract.splice(1,1)
        return {rows:[{contract}]}
      }
      if(op==='access')return {rows:[{ok:allowed}]}
      if(op==='lock'||op==='unlock')return {rows:[{ok:true}]}
      if(op==='status')return {rows:[{position:'0'}]}
      if(op==='read'){
        const start=Number(args[0])
        if(this.items.length===0&&this.ready)this.ready()
        return {rows:this.items.slice(start,start+args[1]).map((payload,i)=>({id:String(i+start+1),payload}))}
      }
      return {rows:[]}
    }
  }

  const c=new IdleRevokeSession()
  const idle=new Promise(resolve=>{c.ready=resolve})
  const task=postgres(c).listen(publicOrder,'inventory.shadow',()=>{handlerCalls++})
  await idle
  // Simula revogação parcial enquanto o worker estava ocioso, seguida da chegada de um novo evento.
  allowed=false
  c.items.push(ok)
  c.emit('notification',{channel:'k2_order.created'})
  await assert.rejects(task,{code:'PERMISSION_DENIED'})
  assert.equal(handlerCalls,0,'handler não pode rodar para novo lote após revogação em repouso')
  assert(!c.log.includes('ack'))
  assert(c.log.includes('unlisten'))
  assert(c.log.includes('unlock'))
})
