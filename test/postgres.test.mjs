import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import {event,onInsert,postgres} from '../postgres.mts'
import {signature} from '../pg-migration.mts'

const source=onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean'}))
const ok={id:7,paid:true}
// Stateful protocol double. PostgreSQL DDL, rollback and actual LISTEN are covered by examples/pg-demo.mjs.
class Session extends EventEmitter {
  constructor(items=[ok]){super();this.items=items;this.offsets=new Map();this.log=[];this.signature=signature(source)}
  async query(sql,args=[]){
    const op=sql.match(/\/\* k2:(\w+) \*\//)?.[1]??sql
    this.log.push(op)
    if(this.fail===op)throw Object.assign(Error('PRIVATE'),{code:this.code})
    let rows=[]
    const g=args[0]
    const pos=this.offsets.get(g)??0
    if(op==='meta'){
      if(sql.includes('.contract')){
        const contract=JSON.parse(this.signature);contract.splice(1,1);rows=[{contract}]
      }else rows=[{signature:this.signature}]
    }
    if(op==='access')rows=[{ok:true}]
    if(op==='lock')rows=[{ok:!this.busy}]
    if(op==='unlock')rows=[{ok:true}]
    if(op==='register'&&!this.offsets.has(g))this.offsets.set(g,0)
    if(op==='status')rows=[{position:String(pos),latest:String(this.items.length),pending:String(this.items.length-pos)}]
    if(op==='read'){
      const start=Number(args[0])
      rows=this.items.slice(start,start+args[1]).map((payload,i)=>({id:String(i+start+1),payload}))
    }
    if(op==='ack'&&String(pos)===args[1]&&!this.stale){
      this.offsets.set(g,Number(args[2]));rows=[{pos:args[2]}]
    }
    return {rows}
  }
}
test('recusa identificadores inseguros e conflito de contrato antes de consumir',async()=>{
  assert.throws(()=>onInsert('a;delete',event('ok','sales',{id:'number'})))
  assert.throws(()=>onInsert('orders',event('bad"','sales',{id:'number'})))
  const c=new Session();c.signature='old'
  await assert.rejects(postgres(c).consume(source,'stock',()=>{}),{code:'CONTRACT_MISMATCH'})
  assert(!c.log.includes('ack'))
})
test('erro após efeito não confirma nem expõe conteúdo, retomada pelo mesmo grupo',async()=>{
  const c=new Session(),app=postgres(c),seen=new Set(),ids=[]
  await assert.rejects(app.consume(source,'stock',async(data,id)=>{
    assert.equal(data.id,7);data.id=8;ids.push(id);seen.add(id);throw Error('PRIVATE')
  },{attempts:2,delayMs:0}),e=>e.code==='HANDLER_FAILED'&&e.eventId==='1'&&!JSON.stringify(e).includes('PRIVATE'))
  assert.deepEqual(ids,['1','1'])
  assert.equal(c.log.includes('ack'),false)
  assert.equal((await app.status(source,'stock')).pending,'1')
  assert.equal(await postgres(c).consume(source,'stock',(_,id)=>{seen.add(id)}),true)
  assert.equal(seen.size,1)
  assert.equal(await app.consume(source,'stock',()=>{}),false)
  assert.equal(await app.consume(source,'audit',()=>{}),true)
  assert.equal(c.log.filter(x=>x==='unlock').length,4)
})
test('espera handler, exclui concorrência e rejeita ACK divergente',async()=>{
  const c=new Session(),app=postgres(c)
  let release,started
  const active=new Promise(r=>{started=r})
  const task=app.consume(source,'a',()=>new Promise(r=>{release=r;started()}))
  await active
  assert.equal(c.log.includes('ack'),false)
  await assert.rejects(postgres(c).consume(source,'a',()=>{}),{code:'CLIENT_BUSY'})
  release();await task
  c.busy=true
  await assert.rejects(app.consume(source,'b',()=>{}),{code:'GROUP_BUSY'})
  c.busy=false;c.stale=true
  await assert.rejects(app.consume(source,'b',()=>{}),{code:'CURSOR_CONFLICT'})
})
test('aviso durante callback acorda nova leitura, abort confirma só o prefixo e limpa sessão',async()=>{
  const c=new Session(),a=new AbortController(),ids=[]
  await postgres(c).listen(source,'a',(_,id)=>{
    ids.push(id)
    if(id==='1'){c.items.push(ok,ok);c.emit('notification',{channel:'k2_order.created'})}
    else a.abort()
  },{signal:a.signal})
  assert.deepEqual(ids,['1','2'])
  assert.equal(c.offsets.get('a'),2)
  assert(c.log.indexOf('listen')>=0&&c.log.indexOf('listen')<c.log.indexOf('read'))
  assert(c.log.includes('unlisten'))
  assert.equal(c.listenerCount('notification'),0)
})
test('falha no meio do lote salva só o prefixo processado',async()=>{
  const c=new Session([ok,ok,ok])
  await assert.rejects(postgres(c).listen(source,'a',(_,id)=>{if(id==='2')throw Error('PRIVATE')},{attempts:1}),{code:'HANDLER_FAILED',eventId:'2'})
  assert.equal(c.offsets.get('a'),1)
})
test('payload inválido, gerador e perda da sessão não avançam',async()=>{
  const c=new Session([{id:1,paid:'PRIVATE'}]),app=postgres(c)
  await assert.rejects(app.consume(source,'a',()=>{}),{code:'INVALID_PAYLOAD'})
  c.items=[ok]
  await assert.rejects(app.consume(source,'a',function*(){},{attempts:1}),{code:'HANDLER_FAILED'})
  await assert.rejects(app.consume(source,'a',()=>{c.emit('end')}),{code:'SESSION_LOST'})
  assert(!c.log.includes('ack'))
})
test('falha de confirmação tem resultado incerto e não repete callback',async()=>{
  const c=new Session();c.fail='ack'
  let calls=0
  await assert.rejects(postgres(c).consume(source,'a',()=>{calls++}),{code:'ACK_UNKNOWN'})
  assert.equal(calls,1)
})
test('falha de migração executa rollback e oculta detalhes',async()=>{
  const c=new Session();c.fail='install';c.code='K2002'
  await assert.rejects(postgres(c).apply(source),{code:'INVALID_COLUMNS'})
  assert.equal(c.log.at(-1),'ROLLBACK')
})

test('abort durante leitura sem callback não informa que consumiu',async()=>{
  const c=new Session(),a=new AbortController(),orig=c.query.bind(c)
  c.query=async(sql,args)=>{
    const result=await orig(sql,args)
    if(sql.includes('k2:read'))a.abort()
    return result
  }
  assert.equal(await postgres(c).consume(source,'x',()=>assert.fail(),{signal:a.signal}),false)
  assert(!c.log.includes('ack'))
})
test('timeout ao adquirir lock exige descartar a sessão',async()=>{
  const c=new Session(),app=postgres(c);c.fail='lock'
  await assert.rejects(app.consume(source,'x',()=>{}),{code:'SESSION_LOST'})
  c.fail=null
  await assert.rejects(app.consume(source,'x',()=>{}),{code:'SESSION_LOST'})
})
test('consulta não aceita trocar tópico após validação',async()=>{
  const c=new Session()
  let n=0
  const fake={...source,get topic(){return ++n<=3?'order.created':'bad";--'}}
  await assert.rejects(postgres(c).status(fake,'a'),{code:'INVALID_SOURCE'})
  assert.equal(c.log.length,0)
})

const publicOrder={topic:'order.created',owner:'sales',fields:{paid:'boolean',id:'number'}}
test('contrato público funciona sem tabela e não autoriza instalação',async()=>{
  const c=new Session(),app=postgres(c),seen=[]
  assert.deepEqual(await app.status(publicOrder,'stock'),{latest:'1',position:'0',pending:'1'})
  assert(await app.consume(publicOrder,'stock',d=>{seen.push(d.id)}))
  assert.deepEqual(seen,[7])
  const stop=new AbortController()
  await app.listen(publicOrder,'second',()=>stop.abort(),{signal:stop.signal})
  assert.equal(c.offsets.get('second'),1)
  await assert.rejects(app.apply(publicOrder),{code:'INVALID_SOURCE'})
  assert(!c.log.includes('install'))
})
test('divergência pública falha antes de abrir grupo, até com check externo',async()=>{
  for(const patch of [{owner:'other'},{topic:'wrong'},{fields:{id:'number',paid:'boolean',total:'number'}},{fields:{paid:'string',id:'number'}}]){
    const c=new Session()
    await assert.rejects(postgres(c).consume({...publicOrder,...patch,check:()=>({})},'x',()=>{}),{code:'CONTRACT_MISMATCH'})
    assert(!c.log.includes('register'))
  }
})
test('mantém vínculo físico legado, valida payload localmente e congela definição da leitura',async()=>{
  const c=new Session(),app=postgres(c)
  await assert.rejects(app.status(onInsert('other_table',source),'x'),{code:'CONTRACT_MISMATCH'})
  const def={...publicOrder,fields:{...publicOrder.fields},check:()=>ok}
  c.items=[{...ok,secret:'private'}]
  const task=app.consume(def,'x',()=>assert.fail(),{attempts:1})
  def.topic='other';def.fields.secret='string'
  await assert.rejects(task,{code:'INVALID_PAYLOAD'})
  assert(!c.log.includes('ack'))
})
