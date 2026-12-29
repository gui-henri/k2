import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import {event,onInsert,postgres} from '../postgres.mts'
import {signature} from '../pg-migration.mts'

const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const source=onInsert('orders',publicOrder)
const ok={id:7,paid:true}

const TRANSIENT_CODES=[
  '08000','08001','08003','08004','08006','08007','08P01',
  '57P01','57P02','57P03',
  'ECONNRESET','ECONNREFUSED','EPIPE','ETIMEDOUT','ENOTFOUND',
  'EHOSTUNREACH','ENETUNREACH','ECONNABORTED','ERR_SOCKET_CLOSED'
]

function createCluster({events=[],floor=0n,offsets=new Map()}={}){
  return {
    events:events.map((payload,i)=>({pos:BigInt(i+1),payload})),
    floor:BigInt(floor),
    offsets:new Map([...offsets.entries()].map(([k,v])=>[k,BigInt(v)])),
    signature:signature(source),
    push(payload){
      const pos=this.events.length?this.events.at(-1).pos+1n:this.floor+1n
      this.events.push({pos,payload})
      return pos
    }
  }
}

class ReconnectSession extends EventEmitter {
  constructor(cluster,{name='db',timeline=null,hasEnd=true,endImpl=null}={}){
    super()
    this.cluster=cluster
    this.name=name
    this.timeline=timeline
    this.log=[]
    this.sqlLog=[]
    this.endCalls=0
    this.busy=false
    this.stale=false
    this.denyAccess=false
    this.fail=null
    this.failCode=null
    this.failMessage='PRIVATE_SECRET_DETAIL'
    this.onQuery=null
    this.onAckBeforeReply=null
    this.badPosition=false
    this.readHook=null
    if(hasEnd){
      this.end=async()=>{
        this.endCalls++
        this.log.push('end')
        this.timeline?.push(`${this.name}:end:start`)
        if(endImpl)await endImpl(this)
        this.timeline?.push(`${this.name}:end:done`)
      }
    }
  }
  record(op){
    this.log.push(op)
    this.timeline?.push(`${this.name}:${op}`)
  }
  async query(sql,args=[]){
    const op=sql.match(/\/\* k2:(\w+) \*\//)?.[1]??sql
    this.record(op)
    this.sqlLog.push({op,sql,args})
    if(this.onQuery){
      const override=await this.onQuery(op,this,sql,args)
      if(override!==undefined)return override
    }
    if(this.fail===op){
      throw Object.assign(Error(this.failMessage),this.failCode!==null?{code:this.failCode}:{})
    }
    const g=typeof args[0]==='string'?args[0]:undefined
    const pos=g!==undefined?(this.cluster.offsets.get(g)??0n):0n
    let rows=[]
    if(op==='meta'){
      if(/\.contract\b/i.test(sql)){
        const contract=JSON.parse(this.cluster.signature)
        contract.splice(1,1)
        rows=[{contract}]
      }else{
        rows=[{signature:this.cluster.signature}]
      }
    }else if(op==='access'){
      rows=[{ok:!this.denyAccess}]
    }else if(op==='lock'){
      rows=[{ok:!this.busy}]
    }else if(op==='unlock'){
      rows=[{ok:true}]
    }else if(op==='register'){
      if(g!==undefined&&!this.cluster.offsets.has(g))this.cluster.offsets.set(g,0n)
    }else if(op==='status'){
      if(this.badPosition){
        rows=[{position:'not-a-number'}]
      }else{
        const latest=this.cluster.events.length?this.cluster.events.at(-1).pos:this.cluster.floor
        rows=[{position:String(pos),latest:String(latest),pending:String(latest-pos)}]
      }
    }else if(op==='read'){
      if(this.readHook)await this.readHook(this,args)
      const start=BigInt(args[0])
      const limit=Number(args[1])
      const matched=this.cluster.events
        .filter(e=>e.pos>start)
        .sort((a,b)=>(a.pos<b.pos?-1:1))
        .slice(0,limit)
      if(matched.length){
        rows=matched.map(e=>({floor:String(this.cluster.floor),id:String(e.pos),payload:e.payload}))
      }else{
        rows=[{floor:String(this.cluster.floor),id:null,payload:null}]
      }
    }else if(op==='ack'){
      if(this.onAckBeforeReply){
        await this.onAckBeforeReply(this,args)
      }
      if(g!==undefined&&String(pos)===args[1]&&!this.stale){
        this.cluster.offsets.set(g,BigInt(args[2]))
        rows=[{pos:args[2]}]
      }
    }
    return {rows}
  }
}

async function withTimeout(promise,ms,label){
  let timer
  const guard=new Promise((_,reject)=>{
    timer=setTimeout(()=>reject(new Error(`TIMEOUT: ${label} (${ms}ms)`)),ms)
    timer.unref?.()
  })
  try{return await Promise.race([promise,guard])}
  finally{clearTimeout(timer)}
}

function assertCleanListeners(client,label='client'){
  assert.equal(client.listenerCount('notification'),0,`${label}: notification listeners vazaram`)
  assert.equal(client.listenerCount('error'),0,`${label}: error listeners vazaram`)
  assert.equal(client.listenerCount('end'),0,`${label}: end listeners vazaram`)
}

function assertNoLeak(err,expectedCode,secret='PRIVATE_SECRET_DETAIL'){
  assert.equal(err?.code,expectedCode)
  assert.equal(String(err?.message??'').includes(secret),false,`mensagem vazou segredo: ${err?.message}`)
  assert.equal(JSON.stringify(err).includes(secret),false,`objeto de erro vazou segredo: ${JSON.stringify(err)}`)
  return true
}

function defer(){
  let resolve,reject
  const promise=new Promise((res,rej)=>{resolve=res;reject=rej})
  return {promise,resolve,reject}
}

// ---------- Compatibilidade retroativa (sem options.reconnect) ----------

test('sem options.reconnect preserva comportamento legado: SESSION_LOST e ACK_UNKNOWN imediatos sem end() nem retry',async()=>{
  {
    const cluster=createCluster({events:[ok]})
    const c=new ReconnectSession(cluster)
    c.fail='read'
    c.failCode='08006'
    await assert.rejects(postgres(c).listen(source,'stock',()=>{}),{code:'SESSION_LOST'})
    assert.equal(c.endCalls,0)
    assertCleanListeners(c)
  }
  {
    const cluster=createCluster({events:[ok]})
    const c=new ReconnectSession(cluster)
    c.fail='ack'
    c.failCode='57P01'
    let calls=0
    await assert.rejects(postgres(c).listen(source,'stock',()=>{calls++}),{code:'ACK_UNKNOWN'})
    assert.equal(calls,1)
    assert.equal(c.endCalls,0)
    assert.equal(cluster.offsets.get('stock'),0n)
    assertCleanListeners(c)
  }
  {
    const cluster=createCluster({events:[ok]})
    const c=new ReconnectSession(cluster)
    c.busy=true
    await assert.rejects(postgres(c).listen(source,'stock',()=>{}),{code:'GROUP_BUSY'})
    assert.equal(c.endCalls,0)
    assertCleanListeners(c)
  }
})

// ---------- Validação estrita de options.reconnect ----------

test('options.reconnect rejeita não-objetos, chaves desconhecidas, campos inválidos e Infinity sem AbortSignal sem executar queries',async()=>{
  const noop=()=>assert.fail('connect não deve ser chamado em validação inválida')
  const invalidValues=[
    null,
    [],
    'x',
    123,
    true,
    {},
    {connect:null},
    {connect:'fn'},
    {connect:123},
    {connect:noop,maxRetries:3},
    {connect:noop,backoffMs:10},
    {connect:noop,extra:true},
    {connect:noop,maxAttempts:0},
    {connect:noop,maxAttempts:-1},
    {connect:noop,maxAttempts:1.5},
    {connect:noop,maxAttempts:NaN},
    {connect:noop,maxAttempts:1001},
    {connect:noop,maxAttempts:Infinity},
    {connect:noop,maxAttempts:-Infinity},
    {connect:noop,maxAttempts:'5'},
    {connect:noop,maxAttempts:null},
    {connect:noop,initialDelayMs:-1},
    {connect:noop,initialDelayMs:1.5},
    {connect:noop,initialDelayMs:NaN},
    {connect:noop,initialDelayMs:60001},
    {connect:noop,initialDelayMs:Infinity},
    {connect:noop,initialDelayMs:'10'},
    {connect:noop,initialDelayMs:null},
    {connect:noop,maxDelayMs:-1},
    {connect:noop,maxDelayMs:1.5},
    {connect:noop,maxDelayMs:NaN},
    {connect:noop,maxDelayMs:300001},
    {connect:noop,maxDelayMs:'100'},
    {connect:noop,maxDelayMs:null},
    {connect:noop,initialDelayMs:50,maxDelayMs:49},
    {connect:noop,initialDelayMs:5000,maxDelayMs:4999},
    {connect:noop,onReconnect:null},
    {connect:noop,onReconnect:'fn'},
    {connect:noop,onReconnect:{}},
    {connect:noop,onReconnect:123}
  ]

  for(const bad of invalidValues){
    const cluster=createCluster({events:[ok]})
    const c=new ReconnectSession(cluster)
    // Garante falha rápida por ERR_ASSERTION (e não timeout) se a validação estiver ausente.
    c.readHook=s=>{s.emit('end')}
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{reconnect:bad}),
      {code:'INVALID_RECONNECT'},
      `deveria rejeitar reconnect inválido: ${String(bad)}`
    )
    assert.equal(c.log.length,0,'nenhuma query deve rodar com INVALID_RECONNECT')
    assert.equal(c.endCalls,0)
  }

  // Validação deve ocorrer mesmo quando signal já está abortado.
  {
    const cluster=createCluster({events:[ok]})
    const c=new ReconnectSession(cluster)
    const ac=new AbortController()
    ac.abort()
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{signal:ac.signal,reconnect:{connect:noop,maxAttempts:0}}),
      {code:'INVALID_RECONNECT'}
    )
    assert.equal(c.log.length,0)
  }

  // maxAttempts: Infinity com signal que não é instância de AbortSignal -> INVALID_RECONNECT.
  {
    const cluster=createCluster({events:[ok]})
    const c=new ReconnectSession(cluster)
    c.readHook=s=>{s.emit('end')}
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{signal:{aborted:false},reconnect:{connect:noop,maxAttempts:Infinity}}),
      {code:'INVALID_RECONNECT'}
    )
    assert.equal(c.log.length,0)
  }
})

test('parseReconnectOptions lê cada propriedade uma única vez (getters mutáveis não burlam validação)',async()=>{
  const cluster=createCluster({events:[ok]})
  const c=new ReconnectSession(cluster)
  const reads={connect:0,maxAttempts:0,initialDelayMs:0,maxDelayMs:0,onReconnect:0}
  const ac=new AbortController()
  ac.abort()
  const reconnect={
    get connect(){return ++reads.connect===1?(()=>assert.fail('não deve conectar')):null},
    get maxAttempts(){return ++reads.maxAttempts===1?2:0},
    get initialDelayMs(){return ++reads.initialDelayMs===1?0:-1},
    get maxDelayMs(){return ++reads.maxDelayMs===1?10:-1},
    get onReconnect(){return ++reads.onReconnect===1?(()=>{}):'invalid'}
  }
  await postgres(c).listen(source,'stock',()=>{},{signal:ac.signal,reconnect})
  assert.deepEqual(reads,{connect:1,maxAttempts:1,initialDelayMs:1,maxDelayMs:1,onReconnect:1})
  assert.equal(c.log.length,0)
})

test('aceita limites válidos (maxAttempts 1 e 1000, initialDelayMs 0 e 60000, maxDelayMs === initialDelayMs e 300000, Infinity com AbortSignal)',async()=>{
  const cases=[
    {maxAttempts:1,initialDelayMs:0,maxDelayMs:0},
    {maxAttempts:1000,initialDelayMs:60000,maxDelayMs:300000},
    {maxAttempts:Infinity,initialDelayMs:10,maxDelayMs:10}
  ]
  for(const opts of cases){
    const cluster=createCluster({events:[ok]})
    const c=new ReconnectSession(cluster)
    const ac=new AbortController()
    ac.abort()
    let connected=false
    await postgres(c).listen(source,'stock',()=>{},{
      signal:ac.signal,
      reconnect:{connect:()=>{connected=true;return new ReconnectSession(cluster)},...opts}
    })
    assert.equal(connected,false)
    assert.equal(c.log.length,0)
    assert.equal(c.endCalls,0)
  }
})

// ---------- Códigos transitórios de conexão ----------

test('todos os 19 códigos transitórios disparam SESSION_LOST, fecham cliente antigo e reconectam',async()=>{
  for(const code of TRANSIENT_CODES){
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    const c2=new ReconnectSession(cluster,{name:'c2'})
    c1.fail='read'
    c1.failCode=code
    const ac=new AbortController()
    const seen=[]
    const reasons=[]
    await postgres(c1).listen(source,'stock',(_,id)=>{
      seen.push(id)
      ac.abort()
    },{
      signal:ac.signal,
      reconnect:{
        connect:()=>c2,
        initialDelayMs:0,
        maxDelayMs:10,
        onReconnect:info=>{reasons.push(info.reason)}
      }
    })
    assert.deepEqual(seen,['1'],`código transitório ${code} deve reconectar e entregar evento 1`)
    assert.deepEqual(reasons,['SESSION_LOST'],`código transitório ${code} deve reportar SESSION_LOST`)
    assert.equal(c1.endCalls,1,`código transitório ${code} deve fechar c1`)
    assert.equal(c2.endCalls,1,`código transitório ${code} deve fechar c2 ao encerrar`)
    assertCleanListeners(c1,`c1/${code}`)
    assertCleanListeners(c2,`c2/${code}`)
  }
})

test('erro não transitório em k2:read preserva STORAGE_ERROR e falha fechado sem reconectar',async()=>{
  const cluster=createCluster({events:[ok]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  c1.fail='read'
  c1.failCode='XX000'
  let connects=0
  await assert.rejects(
    postgres(c1).listen(source,'stock',()=>{},{
      reconnect:{connect:()=>{connects++;return new ReconnectSession(cluster)},initialDelayMs:0}
    }),
    err=>assertNoLeak(err,'STORAGE_ERROR')
  )
  assert.equal(connects,0)
  assert.equal(c1.endCalls,0)
  assertCleanListeners(c1,'c1')
})

// ---------- Ciclo de vida, ordem de handshake e eventos durante queda ----------

test('remove listeners e aguarda end() do cliente antigo antes do backoff e antes de connect(); reconecta com meta -> access -> lock -> listen -> register -> status -> read',async()=>{
  const timeline=[]
  const cluster=createCluster({events:[{id:1,paid:true}]})
  let c1EndFinished=false
  const c1=new ReconnectSession(cluster,{
    name:'c1',
    timeline,
    endImpl:async()=>{
      await new Promise(r=>setTimeout(r,5))
      c1EndFinished=true
    }
  })
  const c2=new ReconnectSession(cluster,{name:'c2',timeline})
  const ac=new AbortController()
  const delivered=[]
  let listenerCountDuringReconnect=null
  let c1EndDoneDuringConnect=null

  c1.readHook=async session=>{
    if(session.log.filter(x=>x==='read').length===1){
      // Simula janela de queda onde dois novos eventos são gravados sem notificação.
      cluster.push({id:2,paid:true})
      cluster.push({id:3,paid:true})
      throw Object.assign(Error('PRIVATE_DROP'),{code:'57P01'})
    }
  }

  await postgres(c1).listen(source,'stock',(data,id)=>{
    delivered.push({id,dataId:data.id})
    if(id==='3')ac.abort()
  },{
    signal:ac.signal,
    reconnect:{
      connect:()=>{
        timeline.push('connect')
        listenerCountDuringReconnect={
          notification:c1.listenerCount('notification'),
          error:c1.listenerCount('error'),
          end:c1.listenerCount('end')
        }
        c1EndDoneDuringConnect=c1EndFinished
        return c2
      },
      initialDelayMs:1,
      maxDelayMs:5,
      onReconnect:()=>{timeline.push('onReconnect')}
    }
  })

  // 1. Listeners removidos e c1.end() concluído antes de onReconnect e connect().
  assert.deepEqual(listenerCountDuringReconnect,{notification:0,error:0,end:0})
  assert.equal(c1EndDoneDuringConnect,true)
  const endStartIdx=timeline.indexOf('c1:end:start')
  const endDoneIdx=timeline.indexOf('c1:end:done')
  const onRecIdx=timeline.indexOf('onReconnect')
  const connectIdx=timeline.indexOf('connect')
  assert.ok(endStartIdx>=0&&endDoneIdx>endStartIdx,'c1.end() deve iniciar e concluir')
  assert.ok(onRecIdx>endDoneIdx,'onReconnect deve ocorrer após c1.end()')
  assert.ok(connectIdx>onRecIdx,'connect() deve ocorrer após onReconnect')

  // 2. Handshake exato em c2: meta -> access -> lock -> listen -> register -> status -> read.
  const c2Ops=c2.log.slice(0,7)
  assert.deepEqual(c2Ops,['meta','access','lock','listen','register','status','read'])
  assert.ok(c2.log.indexOf('listen')<c2.log.indexOf('read'))

  // 3. Eventos gravados durante a queda são entregues em ordem sem notificação.
  assert.deepEqual(delivered,[
    {id:'1',dataId:1},
    {id:'2',dataId:2},
    {id:'3',dataId:3}
  ])
  assert.equal(cluster.offsets.get('stock'),3n)
  assert.equal(c1.endCalls,1)
  assert.equal(c2.endCalls,1)
  assertCleanListeners(c1,'c1')
  assertCleanListeners(c2,'c2')
})

test('reconexão funciona mesmo quando cliente antigo não implementa end() ou quando end() rejeita',async()=>{
  // Sem método end()
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{hasEnd:false})
    const c2=new ReconnectSession(cluster)
    c1.fail='read'
    c1.failCode='ECONNRESET'
    const ac=new AbortController()
    const seen=[]
    await postgres(c1).listen(source,'stock',(_,id)=>{seen.push(id);ac.abort()},{
      signal:ac.signal,
      reconnect:{connect:()=>c2,initialDelayMs:0,maxDelayMs:5}
    })
    assert.deepEqual(seen,['1'])
    assert.equal(c2.endCalls,1)
  }
  // end() rejeita
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{endImpl:async()=>{throw Error('END_FAILED_SECRET')}})
    const c2=new ReconnectSession(cluster)
    c1.fail='read'
    c1.failCode='ECONNRESET'
    const ac=new AbortController()
    const seen=[]
    await postgres(c1).listen(source,'stock',(_,id)=>{seen.push(id);ac.abort()},{
      signal:ac.signal,
      reconnect:{connect:()=>c2,initialDelayMs:0,maxDelayMs:5}
    })
    assert.deepEqual(seen,['1'])
    assert.equal(c1.endCalls,1)
    assert.equal(c2.endCalls,1)
  }
})

test('queda enquanto ocioso (evento end durante espera por notificação) reconecta e entrega eventos gravados na janela',async()=>{
  const cluster=createCluster({events:[]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const c2=new ReconnectSession(cluster,{name:'c2'})
  const ac=new AbortController()
  const seen=[]

  c1.readHook=async()=>{
    setTimeout(()=>{
      cluster.push({id:99,paid:false})
      c1.emit('end')
    },5)
  }

  await postgres(c1).listen(source,'stock',(data,id)=>{
    seen.push({id,dataId:data.id})
    ac.abort()
  },{
    signal:ac.signal,
    reconnect:{connect:()=>c2,initialDelayMs:0,maxDelayMs:5}
  })

  assert.deepEqual(seen,[{id:'1',dataId:99}])
  assert.equal(cluster.offsets.get('stock'),1n)
  assert.equal(c1.endCalls,1)
  assert.equal(c2.endCalls,1)
  assertCleanListeners(c1,'c1')
  assertCleanListeners(c2,'c2')
})

// ---------- Efeito externo antes da queda (handler e ACK) ----------

test('queda durante handler (antes de k2:ack) não avança cursor; após reconectar reentrega mesmo pos e destino idempotente mantém 1 efeito',async()=>{
  const cluster=createCluster({events:[{id:10,paid:true}]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const c2=new ReconnectSession(cluster,{name:'c2'})
  const ac=new AbortController()
  const deliveries=[]
  const applied=new Set()

  await postgres(c1).listen(source,'stock',(data,id)=>{
    deliveries.push(id)
    applied.add(`${id}:${data.id}`)
    if(deliveries.length===1){
      c1.emit('error')
      return
    }
    ac.abort()
  },{
    signal:ac.signal,
    reconnect:{connect:()=>c2,initialDelayMs:0,maxDelayMs:5}
  })

  assert.deepEqual(deliveries,['1','1'])
  assert.equal(applied.size,1)
  assert.equal(c1.log.includes('ack'),false)
  assert.equal(cluster.offsets.get('stock'),1n)
  assert.equal(c1.endCalls,1)
  assert.equal(c2.endCalls,1)
})

test('queda durante k2:ack quando DB NÃO commitou: reconecta e reentrega o mesmo pos; destino idempotente mantém 1 efeito',async()=>{
  const cluster=createCluster({events:[{id:11,paid:true}]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const c2=new ReconnectSession(cluster,{name:'c2'})
  c1.fail='ack'
  c1.failCode='08006'
  const ac=new AbortController()
  const deliveries=[]
  const applied=new Set()
  const reasons=[]

  await postgres(c1).listen(source,'stock',(data,id)=>{
    deliveries.push(id)
    applied.add(`${id}:${data.id}`)
    if(deliveries.length===2)ac.abort()
  },{
    signal:ac.signal,
    reconnect:{
      connect:()=>c2,
      initialDelayMs:0,
      maxDelayMs:5,
      onReconnect:info=>{reasons.push(info.reason)}
    }
  })

  assert.deepEqual(deliveries,['1','1'])
  assert.equal(applied.size,1)
  assert.deepEqual(reasons,['ACK_UNKNOWN'])
  assert.equal(cluster.offsets.get('stock'),1n)
  assert.equal(c1.endCalls,1)
  assert.equal(c2.endCalls,1)
})

test('queda durante k2:ack quando DB COMMITOU antes de perder resposta: reconecta e retoma em pos + 1 sem reentregar pos',async()=>{
  const cluster=createCluster({events:[{id:11,paid:true},{id:12,paid:true}]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const c2=new ReconnectSession(cluster,{name:'c2'})
  const ac=new AbortController()
  const deliveries=[]

  c1.onAckBeforeReply=async(_session,args)=>{
    // DB commitou pos=2 antes de cair a conexão.
    cluster.offsets.set(args[0],BigInt(args[2]))
    c1.emit('end')
    throw Object.assign(Error('PRIVATE_ACK_DROP'),{code:'57P01'})
  }

  await postgres(c1).listen(source,'stock',(_,id)=>{
    deliveries.push(id)
    if(id==='2'){
      cluster.push({id:13,paid:true})
    }
    if(id==='3'){
      ac.abort()
    }
  },{
    signal:ac.signal,
    reconnect:{connect:()=>c2,initialDelayMs:0,maxDelayMs:5}
  })

  assert.deepEqual(deliveries,['1','2','3'])
  assert.equal(cluster.offsets.get('stock'),3n)
  assert.equal(c1.endCalls,1)
  assert.equal(c2.endCalls,1)
})

// ---------- GROUP_BUSY ----------

test('GROUP_BUSY na sessão inicial falha fechado sem chamar connect(); após queda anterior é recuperável',async()=>{
  // Inicial
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    c1.busy=true
    let connects=0
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{connect:()=>{connects++;return new ReconnectSession(cluster)},initialDelayMs:0}
      }),
      {code:'GROUP_BUSY'}
    )
    assert.equal(connects,0)
    assert.equal(c1.endCalls,0)
  }
  // Após queda anterior
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    const c2=new ReconnectSession(cluster,{name:'c2'})
    const c3=new ReconnectSession(cluster,{name:'c3'})
    c1.fail='read'
    c1.failCode='ECONNRESET'
    c2.busy=true
    const ac=new AbortController()
    const pool=[c2,c3]
    const reasons=[]
    const seen=[]
    await postgres(c1).listen(source,'stock',(_,id)=>{seen.push(id);ac.abort()},{
      signal:ac.signal,
      reconnect:{
        connect:()=>pool.shift(),
        initialDelayMs:0,
        maxDelayMs:5,
        onReconnect:info=>{reasons.push(info.reason)}
      }
    })
    assert.deepEqual(seen,['1'])
    assert.deepEqual(reasons,['SESSION_LOST','GROUP_BUSY'])
    assert.equal(c1.endCalls,1)
    assert.equal(c2.endCalls,1)
    assert.equal(c3.endCalls,1)
  }
})

// ---------- Backoff exponencial, snapshot congelado e resiliência de onReconnect ----------

test('backoff exponencial determinístico, snapshot congelado e erro lançado por onReconnect não aborta reconexão',async()=>{
  // Caso 1: initialDelayMs 2, maxDelayMs 5, maxAttempts 4 -> delays [2, 4, 5, 5]
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    c1.fail='read'
    c1.failCode='ECONNRESET'
    const infos=[]
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{
          connect:()=>{throw Error('postgres://admin:SECRET_CRED@db:5432/app')},
          maxAttempts:4,
          initialDelayMs:2,
          maxDelayMs:5,
          onReconnect:info=>{
            assert.equal(Object.isFrozen(info),true,'info de onReconnect deve ser congelado')
            infos.push({...info})
            throw Error('ON_RECONNECT_BOOM')
          }
        }
      }),
      err=>{
        assert.equal(err.code,'RECONNECT_EXHAUSTED')
        assert.equal(err.topic,'order.created')
        assert.equal(err.group,'stock')
        assert.equal(err.attempts,4)
        assert.equal(err.lastCode,'CONNECT_FAILED')
        assert.equal(String(err.message).includes('SECRET_CRED'),false)
        assert.equal(JSON.stringify(err).includes('SECRET_CRED'),false)
        return true
      }
    )
    assert.deepEqual(infos,[
      {topic:'order.created',group:'stock',attempt:1,delayMs:2,reason:'SESSION_LOST'},
      {topic:'order.created',group:'stock',attempt:2,delayMs:4,reason:'CONNECT_FAILED'},
      {topic:'order.created',group:'stock',attempt:3,delayMs:5,reason:'CONNECT_FAILED'},
      {topic:'order.created',group:'stock',attempt:4,delayMs:5,reason:'CONNECT_FAILED'}
    ])
  }

  // Caso 2: initialDelayMs 0 -> delays sempre 0
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    c1.fail='read'
    c1.failCode='08006'
    const delays=[]
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{
          connect:()=>{throw Error('CONNECT_FAIL_SECRET')},
          maxAttempts:3,
          initialDelayMs:0,
          maxDelayMs:10,
          onReconnect:info=>{delays.push(info.delayMs)}
        }
      }),
      {code:'RECONNECT_EXHAUSTED',attempts:3,lastCode:'CONNECT_FAILED'}
    )
    assert.deepEqual(delays,[0,0,0])
  }
})

// ---------- Reset de reconnectAttempt somente após sessão saudável ----------

test('reconnectAttempt não reseta quando reconexão cai na primeira k2:read; reseta após sessão saudável',async()=>{
  // Nunca fica saudável (cai na primeira k2:read de cada sessão reconectada) -> esgota maxAttempts: 3
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    const c2=new ReconnectSession(cluster,{name:'c2'})
    const c3=new ReconnectSession(cluster,{name:'c3'})
    const c4=new ReconnectSession(cluster,{name:'c4'})
    for(const c of [c1,c2,c3,c4]){c.fail='read';c.failCode='57P01'}
    const pool=[c2,c3,c4]
    const attempts=[]
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{
          connect:()=>pool.shift(),
          maxAttempts:3,
          initialDelayMs:0,
          maxDelayMs:5,
          onReconnect:info=>{attempts.push(info.attempt)}
        }
      }),
      {code:'RECONNECT_EXHAUSTED',topic:'order.created',group:'stock',attempts:3,lastCode:'SESSION_LOST'}
    )
    assert.deepEqual(attempts,[1,2,3])
    assert.equal(c1.endCalls,1)
    assert.equal(c2.endCalls,1)
    assert.equal(c3.endCalls,1)
    assert.equal(c4.endCalls,1)
  }

  // Fica saudável ao drenar até ocioso -> segunda queda recomeça em attempt: 1
  {
    const cluster=createCluster({events:[]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    const c2=new ReconnectSession(cluster,{name:'c2'})
    const c3=new ReconnectSession(cluster,{name:'c3'})
    c1.fail='read';c1.failCode='08006'
    c2.readHook=async()=>{
      setTimeout(()=>{
        cluster.push({id:5,paid:true})
        c2.emit('end')
      },5)
    }
    const pool=[c2,c3]
    const attempts=[]
    const ac=new AbortController()
    const seen=[]
    await postgres(c1).listen(source,'stock',(_,id)=>{seen.push(id);ac.abort()},{
      signal:ac.signal,
      reconnect:{
        connect:()=>pool.shift(),
        maxAttempts:1,
        initialDelayMs:0,
        maxDelayMs:5,
        onReconnect:info=>{attempts.push(info.attempt)}
      }
    })
    assert.deepEqual(seen,['1'])
    assert.deepEqual(attempts,[1,1])
  }

  // Fica saudável ao confirmar avanço de cursor -> segunda queda recomeça em attempt: 1
  {
    const cluster=createCluster({events:[{id:1,paid:true},{id:2,paid:true}]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    const c2=new ReconnectSession(cluster,{name:'c2'})
    const c3=new ReconnectSession(cluster,{name:'c3'})
    c1.fail='read';c1.failCode='08006'
    let droppedC2=false
    c2.onAckBeforeReply=async(_session,args)=>{
      if(!droppedC2){
        droppedC2=true
        cluster.offsets.set(args[0],BigInt(args[2]))
        // Após confirmar evento 2 (cursor avançado), agenda queda na próxima leitura e acorda o loop.
        c2.fail='read';c2.failCode='57P01'
        setTimeout(()=>c2.emit('notification',{channel:'k2_order.created'}),5)
      }
    }
    const pool=[c2,c3]
    const attempts=[]
    const ac=new AbortController()
    const seen=[]
    await postgres(c1).listen(source,'stock',(_,id)=>{
      seen.push(id)
      if(id==='2')cluster.push({id:3,paid:true})
      if(id==='3')ac.abort()
    },{
      signal:ac.signal,
      reconnect:{
        connect:()=>pool.shift(),
        maxAttempts:1,
        initialDelayMs:0,
        maxDelayMs:5,
        onReconnect:info=>{attempts.push(info.attempt)}
      }
    })
    assert.deepEqual(seen,['1','2','3'])
    assert.deepEqual(attempts,[1,1])
  }
})

// ---------- Erros não recuperáveis ----------

test('erros não recuperáveis falham fechado sem retry, fecham cliente reconectado e preservam metadados',async()=>{
  const makeCase=(name,setup,checkErr)=>{
    return {name,setup,checkErr}
  }
  const cases=[
    makeCase('CONTRACT_MISMATCH',c=>{c.cluster={...c.cluster,signature:'old'}},err=>err.code==='CONTRACT_MISMATCH'),
    makeCase('PERMISSION_DENIED',c=>{c.denyAccess=true},err=>err.code==='PERMISSION_DENIED'),
    makeCase('RETENTION_GAP',c=>{c.cluster.floor=5n},err=>
      err.code==='RETENTION_GAP'&&err.topic==='order.created'&&err.group==='stock'&&err.position==='0'&&err.floor==='5'
    ),
    makeCase('INVALID_PAYLOAD',c=>{c.cluster.events=[{pos:1n,payload:{id:1,paid:'PRIVATE'}}]},err=>
      err.code==='INVALID_PAYLOAD'&&err.eventId==='1'
    ),
    makeCase('NOT_INSTALLED',c=>{c.fail='meta';c.failCode='3F000'},err=>err.code==='NOT_INSTALLED'),
    makeCase('CURSOR_GAP',c=>{c.cluster.events=[{pos:2n,payload:ok}]},err=>err.code==='CURSOR_GAP'&&err.eventId==='2'),
    makeCase('CURSOR_CONFLICT',c=>{c.stale=true},err=>err.code==='CURSOR_CONFLICT'),
    makeCase('INVALID_POSITION',c=>{c.badPosition=true},err=>err.code==='INVALID_POSITION'),
    makeCase('STORAGE_ERROR',c=>{c.fail='read';c.failCode='XX000'},err=>err.code==='STORAGE_ERROR'),
    makeCase('ACK_UNKNOWN_NO_DROP',c=>{c.fail='ack';c.failCode='XX000'},err=>err.code==='ACK_UNKNOWN')
  ]

  for(const tc of cases){
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    const c2=new ReconnectSession(cluster,{name:'c2'})
    c1.fail='read'
    c1.failCode='08006'
    tc.setup(c2)
    let connects=0
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{
          connect:()=>{connects++;return c2},
          maxAttempts:5,
          initialDelayMs:0,
          maxDelayMs:5
        }
      }),
      err=>{
        assert.ok(tc.checkErr(err),`${tc.name}: erro inesperado ${err?.code} ${JSON.stringify(err)}`)
        return true
      }
    )
    assert.equal(connects,1,`${tc.name}: não deve entrar em retry`)
    assert.equal(c1.endCalls,1,`${tc.name}: deve fechar c1`)
    assert.equal(c2.endCalls,1,`${tc.name}: deve fechar c2`)
    assert.equal(cluster.offsets.get('stock')??0n,0n,`${tc.name}: não deve avançar cursor`)
    assertCleanListeners(c1,`c1/${tc.name}`)
    assertCleanListeners(c2,`c2/${tc.name}`)
  }

  // HANDLER_FAILED também falha fechado sem reconectar e fecha c2.
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    const c2=new ReconnectSession(cluster,{name:'c2'})
    c1.fail='read'
    c1.failCode='08006'
    let connects=0
    let calls=0
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{calls++;throw Error('HANDLER_SECRET')},{
        attempts:1,
        delayMs:0,
        reconnect:{connect:()=>{connects++;return c2},maxAttempts:5,initialDelayMs:0}
      }),
      err=>assertNoLeak(err,'HANDLER_FAILED','HANDLER_SECRET')
    )
    assert.equal(connects,1)
    assert.equal(calls,1)
    assert.equal(c2.endCalls,1)
    assert.equal(cluster.offsets.get('stock')??0n,0n)
  }
})

test('connect() retornando objeto inválido ou cliente já invalidado falha com INVALID_CLIENT sem retry',async()=>{
  // Objetos inválidos
  for(const bad of [null,undefined,'db',{},{query:async()=>({rows:[]})}]){
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    c1.fail='read'
    c1.failCode='08006'
    let connects=0
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{connect:()=>{connects++;return bad},maxAttempts:3,initialDelayMs:0}
      }),
      {code:'INVALID_CLIENT'}
    )
    assert.equal(connects,1)
    assert.equal(c1.endCalls,1)
  }

  // Cliente já invalidado por uma queda anterior
  {
    const cluster=createCluster({events:[ok]})
    const staleClient=new ReconnectSession(cluster,{name:'stale'})
    staleClient.fail='read'
    staleClient.failCode='08006'
    await assert.rejects(postgres(staleClient).consume(source,'other',()=>{}),{code:'SESSION_LOST'})
    staleClient.fail=null

    const c1=new ReconnectSession(cluster,{name:'c1'})
    c1.fail='read'
    c1.failCode='08006'
    let connects=0
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{connect:()=>{connects++;return staleClient},maxAttempts:3,initialDelayMs:0}
      }),
      {code:'INVALID_CLIENT'}
    )
    assert.equal(connects,1)
    assert.equal(staleClient.endCalls,0)
  }
})

test('connect() retornando o mesmo db ou cliente já em uso falha com CLIENT_BUSY sem fechar o cliente ocupado',async()=>{
  // Mesmo db
  {
    const cluster=createCluster({events:[ok]})
    const c1=new ReconnectSession(cluster,{name:'c1'})
    c1.fail='read'
    c1.failCode='08006'
    let connects=0
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{connect:()=>{connects++;return c1},maxAttempts:3,initialDelayMs:0}
      }),
      {code:'CLIENT_BUSY'}
    )
    assert.equal(connects,1)
    // c1.end() foi chamado 1x ao cair antes de connect(); NÃO deve ser chamado de novo ao detectar CLIENT_BUSY.
    assert.equal(c1.endCalls,1)
  }

  // Outro cliente ocupado em paralelo
  {
    const cluster=createCluster({events:[ok]})
    const other=new ReconnectSession(cluster,{name:'other'})
    const started=defer()
    const release=defer()
    const busyTask=postgres(other).consume(source,'other-group',async()=>{
      started.resolve()
      await release.promise
    })
    await started.promise

    const c1=new ReconnectSession(cluster,{name:'c1'})
    c1.fail='read'
    c1.failCode='08006'
    let connects=0
    await assert.rejects(
      postgres(c1).listen(source,'stock',()=>{},{
        reconnect:{connect:()=>{connects++;return other},maxAttempts:3,initialDelayMs:0}
      }),
      {code:'CLIENT_BUSY'}
    )
    assert.equal(connects,1)
    assert.equal(other.endCalls,0,'não deve fechar cliente ocupado pertencente a outra sessão')
    release.resolve()
    await busyTask
  }
})

// ---------- Cancelamento via AbortSignal ----------

test('AbortSignal já abortado retorna sem queries e sem connect(); cliente inicial não é fechado',async()=>{
  const cluster=createCluster({events:[ok]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const ac=new AbortController()
  ac.abort()
  let connects=0
  await postgres(c1).listen(source,'stock',()=>assert.fail('não deve invocar handler'),{
    signal:ac.signal,
    reconnect:{connect:()=>{connects++;return new ReconnectSession(cluster)},initialDelayMs:100}
  })
  assert.equal(connects,0)
  assert.equal(c1.log.length,0)
  assert.equal(c1.endCalls,0)
})

test('abort durante sleep de backoff longo (60000ms) resolve rápido (< 500ms) sem chamar connect()',async()=>{
  const cluster=createCluster({events:[ok]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  c1.fail='read'
  c1.failCode='08006'
  const ac=new AbortController()
  let connects=0

  const task=postgres(c1).listen(source,'stock',()=>{},{
    signal:ac.signal,
    reconnect:{
      connect:()=>{connects++;return new ReconnectSession(cluster)},
      initialDelayMs:60000,
      maxDelayMs:60000,
      onReconnect:()=>{setTimeout(()=>ac.abort(),10)}
    }
  })

  await withTimeout(task,500,'abort durante backoff de 60000ms')
  assert.equal(connects,0)
  assert.equal(c1.endCalls,1)
  assertCleanListeners(c1,'c1')
})

test('abort enquanto connect() está pendente fecha cliente retornado sem executar queries nele',async()=>{
  const cluster=createCluster({events:[ok]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const c2=new ReconnectSession(cluster,{name:'c2'})
  c1.fail='read'
  c1.failCode='08006'
  const ac=new AbortController()
  const connectStarted=defer()
  const connectGate=defer()
  let receivedSignal=null

  const task=postgres(c1).listen(source,'stock',()=>{},{
    signal:ac.signal,
    reconnect:{
      connect:async sig=>{
        receivedSignal=sig
        connectStarted.resolve()
        await connectGate.promise
        return c2
      },
      initialDelayMs:0,
      maxDelayMs:5
    }
  })

  const started=await Promise.race([
    connectStarted.promise.then(()=>true),
    task.then(()=>false)
  ])
  assert.equal(started,true,'connect() deveria ter sido chamado antes do encerramento')
  assert.equal(receivedSignal,ac.signal)
  ac.abort()
  connectGate.resolve()
  await withTimeout(task,500,'abort com connect() pendente')
  assert.equal(c2.endCalls,1,'cliente retornado após abort deve ser fechado')
  assert.deepEqual(c2.log,['end'],'nenhuma query deve rodar no cliente retornado após abort')
  assertCleanListeners(c1,'c1')
  assertCleanListeners(c2,'c2')
})

test('maxAttempts: Infinity com AbortSignal permite mais que o limite padrão e encerra limpo ao abortar',async()=>{
  const cluster=createCluster({events:[]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  c1.fail='read'
  c1.failCode='08006'
  const ac=new AbortController()
  let attempts=0
  let finalClient=null
  await withTimeout(
    postgres(c1).listen(source,'stock',()=>{},{
      signal:ac.signal,
      reconnect:{
        connect:()=>{
          attempts++
          if(attempts<7)throw Error('STILL_DOWN')
          ac.abort()
          finalClient=new ReconnectSession(cluster,{name:'c-final'})
          return finalClient
        },
        maxAttempts:Infinity,
        initialDelayMs:0,
        maxDelayMs:5
      }
    }),
    500,
    'maxAttempts Infinity com AbortSignal'
  )
  assert.equal(attempts,7)
  assert.equal(c1.endCalls,1)
  assert.equal(finalClient.endCalls,1)
  assert.deepEqual(finalClient.log,['end'])
})

// ---------- Concorrência e cleanup final ----------

test('chamada paralela no mesmo app durante backoff e durante sessão reconectada rejeita com CLIENT_BUSY',async()=>{
  const cluster=createCluster({events:[ok]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const c2=new ReconnectSession(cluster,{name:'c2'})
  c1.fail='read'
  c1.failCode='08006'
  const app=postgres(c1)
  const ac=new AbortController()

  const inConnect=defer()
  const releaseConnect=defer()
  const inHandler=defer()
  const releaseHandler=defer()

  const task=app.listen(source,'stock',async()=>{
    inHandler.resolve()
    await releaseHandler.promise
    ac.abort()
  },{
    signal:ac.signal,
    reconnect:{
      connect:async()=>{
        inConnect.resolve()
        await releaseConnect.promise
        return c2
      },
      initialDelayMs:0,
      maxDelayMs:5
    }
  })

  // Durante backoff / connect() pendente
  const enteredConnect=await Promise.race([
    inConnect.promise.then(()=>true),
    task.then(()=>false)
  ])
  assert.equal(enteredConnect,true,'connect() deveria ter sido chamado após queda de c1')
  await assert.rejects(app.status(source,'stock'),{code:'CLIENT_BUSY'})
  await assert.rejects(postgres(c1).status(source,'stock'),{code:'CLIENT_BUSY'})

  // Durante sessão reconectada ativa em c2
  releaseConnect.resolve()
  const enteredHandler=await Promise.race([
    inHandler.promise.then(()=>true),
    task.then(()=>false)
  ])
  assert.equal(enteredHandler,true,'handler deveria executar na sessão reconectada c2')
  await assert.rejects(app.status(source,'stock'),{code:'CLIENT_BUSY'})
  await assert.rejects(postgres(c2).status(source,'stock'),{code:'CLIENT_BUSY'})

  releaseHandler.resolve()
  await task
  assert.equal(c1.endCalls,1)
  assert.equal(c2.endCalls,1)
  assertCleanListeners(c1,'c1')
  assertCleanListeners(c2,'c2')
})

test('cliente inicial db que nunca caiu não é fechado por listen()',async()=>{
  const cluster=createCluster({events:[ok]})
  const c1=new ReconnectSession(cluster,{name:'c1'})
  const ac=new AbortController()
  const seen=[]
  await postgres(c1).listen(source,'stock',(_,id)=>{
    seen.push(id)
    ac.abort()
  },{
    signal:ac.signal,
    reconnect:{
      connect:()=>assert.fail('não deve reconectar sem queda'),
      initialDelayMs:0,
      maxDelayMs:5
    }
  })
  assert.deepEqual(seen,['1'])
  assert.equal(c1.endCalls,0)
  assertCleanListeners(c1,'c1')
})
