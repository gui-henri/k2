import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import {checkEvolution,event,onInsert,postgres} from '../postgres.mts'
import {evolution,signature} from '../pg-migration.mts'

const publicV1=event('order.created','sales',{id:'number',paid:'boolean'})
const publicV2=event('order.created','sales',{id:'number',paid:'boolean',currency:'string'})
const sourceV1=onInsert('orders',publicV1)
const sourceV2=onInsert('orders',publicV2)

class LiveSession extends EventEmitter {
  constructor({items=[{id:1,paid:true}],sig=signature(sourceV1),canReadMeta=false}={}){
    super()
    this.items=items
    this.signature=sig
    this.canReadMeta=canReadMeta
    this.offsets=new Map()
    this.log=[]
    this.metaCalls=0
    this.onSecondMeta=null
  }
  async query(sql,args=[]){
    const op=sql.match(/\/\* k2:(\w+) \*\//)?.[1]??sql
    this.log.push(op)
    const g=args[0]
    const pos=this.offsets.get(g)??0
    if(op==='meta'){
      this.metaCalls++
      if(this.metaCalls>=2&&this.onSecondMeta)return this.onSecondMeta(this)
      if(/\.meta\b/i.test(sql)){
        if(!this.canReadMeta)throw Object.assign(Error('denied'),{code:'42501'})
        return {rows:[{signature:this.signature}]}
      }
      const contract=JSON.parse(this.signature);contract.splice(1,1)
      return {rows:[{contract}]}
    }
    if(op==='access'||op==='lock'||op==='unlock')return {rows:[{ok:true}]}
    if(op==='register'&&!this.offsets.has(g))this.offsets.set(g,0)
    if(op==='status')return {rows:[{position:String(pos),latest:String(this.items.length),pending:String(this.items.length-pos)}]}
    if(op==='read'){
      const start=Number(args[0])
      return {rows:this.items.slice(start,start+args[1]).map((payload,i)=>({id:String(i+start+1),payload}))}
    }
    if(op==='ack'&&String(pos)===args[1]){
      this.offsets.set(g,Number(args[2]))
      return {rows:[{pos:args[2]}]}
    }
    return {rows:[]}
  }
}

test('listen v1 faz refresh ao vivo de producerFields quando tópico evolui para v2 sem desconectar',async()=>{
  const c=new LiveSession({items:[{id:1,paid:true}],sig:signature(sourceV1)})
  const seen=[]
  const stop=new AbortController()
  await postgres(c).listen(publicV1,'inventory',(data,id)=>{
    seen.push({id,data})
    if(id==='1'){
      c.signature=signature(sourceV2)
      c.items.push({id:2,paid:true,currency:'USD'})
      c.emit('notification',{channel:'k2_order.created'})
    }else if(id==='2'){
      stop.abort()
    }
  },{signal:stop.signal})
  assert.deepEqual(seen,[
    {id:'1',data:{id:1,paid:true}},
    {id:'2',data:{id:2,paid:true}}
  ])
  assert.equal(c.offsets.get('inventory'),2)
  assert.equal(c.metaCalls,2)
})

test('falha de confirmSource durante refresh preserva PERMISSION_DENIED, SESSION_LOST e CONTRACT_MISMATCH sem mascarar como INVALID_PAYLOAD',async()=>{
  // 1. 42501 -> PERMISSION_DENIED
  {
    const c=new LiveSession({items:[{id:1,paid:true,currency:'USD'}],sig:signature(sourceV1)})
    c.onSecondMeta=()=>{throw Object.assign(Error('denied'),{code:'42501'})}
    await assert.rejects(postgres(c).consume(publicV1,'inventory',()=>assert.fail()),{code:'PERMISSION_DENIED'})
  }
  // 2. Perda de sessão durante refresh -> SESSION_LOST
  {
    const c=new LiveSession({items:[{id:1,paid:true,currency:'USD'}],sig:signature(sourceV1)})
    c.onSecondMeta=s=>{s.emit('end');throw Object.assign(Error('lost'),{code:'08006'})}
    await assert.rejects(postgres(c).consume(publicV1,'inventory',()=>assert.fail()),{code:'SESSION_LOST'})
  }
  // 3. Contrato incompatível no refresh -> CONTRACT_MISMATCH
  {
    const c=new LiveSession({items:[{id:1,paid:true,currency:'USD'}],sig:signature(sourceV1)})
    const broken=onInsert('orders',event('order.created','sales',{id:'number',paid:'string'}))
    c.onSecondMeta=()=>{
      const contract=JSON.parse(signature(broken));contract.splice(1,1)
      return {rows:[{contract}]}
    }
    await assert.rejects(postgres(c).consume(publicV1,'inventory',()=>assert.fail()),{code:'CONTRACT_MISMATCH'})
  }
})

test('checkEvolution detecta TABLE_MISMATCH em fontes físicas, valida checks malformados e acusa omissão de nextUnits/nextSample',()=>{
  const otherV2=onInsert('other_orders',publicV2)
  const tableReport=checkEvolution(sourceV1,otherV2,[{team:'inventory',contract:publicV1}])
  assert.equal(tableReport.compatible,false)
  assert(tableReport.issues.some(i=>i.code==='TABLE_MISMATCH'&&i.severity==='error'))

  // Checks malformados rejeitados com INVALID_SOURCE / INVALID_CONSUMER.
  const m1=event('order.created','sales',{id:'number',amount:'number'})
  const m2=event('order.created','sales',{id:'number',amount:'number',currency:'string'})
  for(const badChecks of [
    {nextUnits:'BRL.real'},
    {currentUnits:{amount:''}},
    {nextSample:'bad'},
    {currentSample:{amount:Number.NaN}},
    {nextSample:{amount:Number.POSITIVE_INFINITY}}
  ]){
    assert.throws(()=>checkEvolution(m1,m2,[],badChecks),{code:'INVALID_SOURCE'})
  }
  assert.throws(()=>checkEvolution(m1,m2,[{team:'billing',contract:m1,units:{amount:''}}]),{code:'INVALID_CONSUMER'})
  assert.throws(()=>checkEvolution(m1,m2,[{team:'billing',contract:m1,expected:{amount:Number.NaN}}]),{code:'INVALID_CONSUMER'})

  // Omissão de nextUnits ou nextSample quando expectativa foi declarada não passa silenciosamente.
  const omittedUnit=checkEvolution(m1,m2,[{team:'billing',contract:m1,units:{amount:'BRL.cent'}}],{currentUnits:{amount:'BRL.cent'}})
  assert.equal(omittedUnit.compatible,false)
  assert(omittedUnit.issues.some(i=>i.code==='UNIT_MISMATCH'&&i.field==='amount'))

  const omittedSample=checkEvolution(m1,m2,[{team:'billing',contract:m1,expected:{id:1,amount:4200}}],{currentSample:{id:1,amount:4200}})
  assert.equal(omittedSample.compatible,false)
  assert(omittedSample.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.field==='amount'))

  // Troca de unidade ou amostra no produtor é bloqueada mesmo sem consumidores listados.
  const prodOnlyUnit=checkEvolution(m1,m2,[],{currentUnits:{amount:'BRL.cent'},nextUnits:{amount:'BRL.real'}})
  assert.equal(prodOnlyUnit.compatible,false)
  assert(prodOnlyUnit.issues.some(i=>i.code==='UNIT_MISMATCH'&&i.field==='amount'))

  const prodOnlySample=checkEvolution(m1,m2,[],{currentSample:{id:1,amount:4200},nextSample:{id:1,amount:42}})
  assert.equal(prodOnlySample.compatible,false)
  assert(prodOnlySample.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.field==='amount'))
})

test('DDL de evolution trava tabela em SHARE MODE, verifica tipo dos campos e integridade completa da trigger em target',()=>{
  const sql=evolution(sourceV2)
  assert.match(sql,/lock\s+table\s+public\."orders"\s+in\s+share\s+mode\s*;/i)
  assert.match(sql,/nxt\.pair->>0\s*=\s*cur\.pair->>0\s+and\s+nxt\.pair->>1\s*=\s*cur\.pair->>1/i)
  assert.match(sql,/\bprosecdef\b/i)
  assert.match(sql,/\brelrowsecurity\b/i)
  assert.match(sql,/security_invoker=false/i)
  assert.match(sql,/join\s+pg_trigger\s+t\s+on\s+t\.tgfoid=p\.oid[\s\S]*t\.tgrelid=target[\s\S]*t\.tgdeferrable\s+and\s+t\.tginitdeferred\s+and\s+t\.tgtype=5/i)
})

test('fonte física em evolução projeta campos v1, rejeita tabela divergente e rejeita número não finito no payload',async()=>{
  const c=new LiveSession({items:[{id:1,paid:true,currency:'BRL'}],sig:signature(sourceV2),canReadMeta:true})
  const seen=[]
  assert.equal(await postgres(c).consume(sourceV1,'inventory',d=>{seen.push(d)}),true)
  assert.deepEqual(seen,[{id:1,paid:true}])

  const otherV1=onInsert('other_orders',publicV1)
  await assert.rejects(postgres(c).status(otherV1,'inventory'),{code:'CONTRACT_MISMATCH'})

  const badNum=new LiveSession({items:[{id:Number.NaN,paid:true}],sig:signature(sourceV2)})
  await assert.rejects(postgres(badNum).consume(publicV1,'inventory',()=>assert.fail()),{code:'INVALID_PAYLOAD',eventId:'1'})
})
