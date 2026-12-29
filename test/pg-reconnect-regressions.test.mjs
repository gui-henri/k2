import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import {event,onInsert,postgres} from '../postgres.mts'
import {signature} from '../pg-migration.mts'

const source=onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean'}))
const ok={id:7,paid:true}

function createCluster({events=[],floor=0n,offsets=new Map()}={}){
  return {
    events:events.map((payload,i)=>({pos:BigInt(i+1),payload})),
    floor:BigInt(floor),
    offsets:new Map([...offsets.entries()].map(([k,v])=>[k,BigInt(v)])),
    signature:signature(source)
  }
}

class Session extends EventEmitter {
  constructor(cluster,{name='db',endImpl=null}={}){
    super()
    this.cluster=cluster
    this.name=name
    this.log=[]
    this.endCalls=0
    this.denyAccess=false
    this.unlockResult={ok:true}
    this.onOp=null
    this.end=async()=>{
      this.endCalls++
      this.log.push('end')
      if(endImpl)await endImpl(this)
    }
  }
  async query(sql,args=[]){
    const op=sql.match(/\/\* k2:(\w+) \*\//)?.[1]??sql
    this.log.push(op)
    if(this.onOp){
      const res=await this.onOp(op,this,sql,args)
      if(res!==undefined)return res
    }
    const g=typeof args[0]==='string'?args[0]:undefined
    const pos=g!==undefined?(this.cluster.offsets.get(g)??0n):0n
    let rows=[]
    if(op==='meta'){
      rows=[{signature:this.cluster.signature}]
    }else if(op==='access'){
      rows=[{ok:!this.denyAccess}]
    }else if(op==='lock'){
      rows=[{ok:true}]
    }else if(op==='unlock'){
      rows=[this.unlockResult]
    }else if(op==='register'){
      if(g!==undefined&&!this.cluster.offsets.has(g))this.cluster.offsets.set(g,0n)
    }else if(op==='status'){
      const latest=this.cluster.events.length?this.cluster.events.at(-1).pos:this.cluster.floor
      rows=[{position:String(pos),latest:String(latest),pending:String(latest-pos)}]
    }else if(op==='read'){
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
      if(g!==undefined&&String(pos)===args[1]){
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

// 1. Erro assíncrono durante closeClient() (end())
test('erro assíncrono emitido durante closeClient() não causa uncaughtException e remove listener error (troca de sessão e finally final)',async()=>{
  const uncaught=[]
  const onUncaught=err=>{uncaught.push(err)}
  process.on('uncaughtException',onUncaught)
  try{
    // Caso 1a: troca de sessão após 57P01 em k2:read; c1 emite 'error' via setTimeout durante end().
    // Caso 1b: finally final após erro não recuperável (PERMISSION_DENIED) em c2; c2 emite 'error' durante end().
    {
      const cluster=createCluster({events:[ok]})
      let c1Emitted=false
      let c2Emitted=false
      const c1=new Session(cluster,{
        name:'c1',
        endImpl:async session=>{
          await new Promise(resolve=>{
            setTimeout(()=>{
              c1Emitted=true
              session.emit('error',new Error('ASYNC_END_ERROR_C1'))
              resolve()
            },5)
          })
        }
      })
      c1.onOp=op=>{
        if(op==='read')throw Object.assign(Error('PRIVATE_DROP'),{code:'57P01'})
      }
      const c2=new Session(cluster,{
        name:'c2',
        endImpl:async session=>{
          await new Promise(resolve=>{
            setTimeout(()=>{
              c2Emitted=true
              session.emit('error',new Error('ASYNC_END_ERROR_C2'))
              resolve()
            },5)
          })
        }
      })
      c2.denyAccess=true

      await assert.rejects(
        postgres(c1).listen(source,'stock',()=>{},{
          reconnect:{connect:()=>c2,initialDelayMs:0,maxDelayMs:5}
        }),
        {code:'PERMISSION_DENIED'}
      )
      assert.equal(c1Emitted,true)
      assert.equal(c2Emitted,true)
      assert.equal(c1.endCalls,1)
      assert.equal(c2.endCalls,1)
      assertCleanListeners(c1,'c1')
      assertCleanListeners(c2,'c2')
    }

    // Caso 1c: finally final após abort limpo; c2 emite 'error' via setTimeout durante end().
    {
      const cluster=createCluster({events:[ok]})
      const c1=new Session(cluster,{name:'c1'})
      c1.onOp=op=>{
        if(op==='read')throw Object.assign(Error('PRIVATE_DROP'),{code:'57P01'})
      }
      let c2Emitted=false
      const c2=new Session(cluster,{
        name:'c2',
        endImpl:async session=>{
          await new Promise(resolve=>{
            setTimeout(()=>{
              c2Emitted=true
              session.emit('error',new Error('ASYNC_END_ERROR_ABORT'))
              resolve()
            },5)
          })
        }
      })
      const ac=new AbortController()
      const seen=[]
      await postgres(c1).listen(source,'stock',(_,id)=>{
        seen.push(id)
        ac.abort()
      },{
        signal:ac.signal,
        reconnect:{connect:()=>c2,initialDelayMs:0,maxDelayMs:5}
      })
      assert.deepEqual(seen,['1'])
      assert.equal(c2Emitted,true)
      assert.equal(c1.endCalls,1)
      assert.equal(c2.endCalls,1)
      assertCleanListeners(c1,'c1')
      assertCleanListeners(c2,'c2')
    }

    assert.equal(uncaught.length,0,`ocorreram uncaughtExceptions: ${uncaught.map(e=>e.message).join(', ')}`)
  }finally{
    process.removeListener('uncaughtException',onUncaught)
  }
})

// 2. Preservação de erro não recuperável no finally de runSession()
test('RETENTION_GAP, INVALID_PAYLOAD, PERMISSION_DENIED e HANDLER_FAILED são preservados quando UNLISTEN/UNLOCK falham no finally',async()=>{
  const cleanupModes=[
    {name:'unlisten_57P01',onCleanup:(op,c)=>{if(op==='unlisten')throw Object.assign(Error('PRIVATE'),{code:'57P01'})}},
    {name:'unlock_57P01',onCleanup:(op,c)=>{if(op==='unlock')throw Object.assign(Error('PRIVATE'),{code:'57P01'})}},
    {name:'unlock_false',onCleanup:(op,c)=>{if(op==='unlock')c.unlockResult={ok:false}}}
  ]

  const errorCases=[
    {
      name:'RETENTION_GAP',
      cluster:()=>createCluster({events:[ok],floor:5n}),
      setup:()=>{},
      handler:null,
      expected:{code:'RETENTION_GAP',topic:'order.created',group:'stock',position:'0',floor:'5'},
      expectedCalls:0
    },
    {
      name:'INVALID_PAYLOAD',
      cluster:()=>createCluster({events:[{id:1,paid:'BAD'}]}),
      setup:()=>{},
      handler:null,
      expected:{code:'INVALID_PAYLOAD',eventId:'1'},
      expectedCalls:0
    },
    {
      name:'PERMISSION_DENIED',
      cluster:()=>createCluster({events:[ok]}),
      // Permissão revogada após abrir sessão (na segunda chamada k2:access ou em k2:read) para que listening === true.
      setup:c=>{
        c.onOp=op=>{
          if(op==='read')throw Object.assign(Error('PRIVATE'),{code:'42501'})
        }
      },
      handler:null,
      expected:{code:'PERMISSION_DENIED'},
      expectedCalls:0
    },
    {
      name:'HANDLER_FAILED',
      cluster:()=>createCluster({events:[ok]}),
      setup:()=>{},
      handler:()=>{throw Error('PRIVATE_HANDLER')},
      expected:{code:'HANDLER_FAILED',topic:'order.created',group:'stock',eventId:'1',attempts:1},
      expectedCalls:1
    }
  ]

  for(const ec of errorCases){
    for(const cm of cleanupModes){
      const cluster=ec.cluster()
      const c=new Session(cluster,{name:`${ec.name}_${cm.name}`})
      ec.setup(c)
      const prevOnOp=c.onOp
      c.onOp=(op,session,sql,args)=>{
        const cleanupOut=cm.onCleanup(op,session)
        if(cleanupOut!==undefined)return cleanupOut
        return prevOnOp?.(op,session,sql,args)
      }
      let connects=0
      let calls=0
      await assert.rejects(
        postgres(c).listen(source,'stock',()=>{
          calls++
          if(ec.handler)ec.handler()
        },{
          attempts:1,
          delayMs:0,
          reconnect:{
            connect:()=>{connects++;return new Session(cluster)},
            initialDelayMs:0,
            maxDelayMs:5
          }
        }),
        ec.expected,
        `${ec.name} com ${cm.name} deve preservar erro original`
      )
      assert.equal(connects,0,`${ec.name} com ${cm.name} não deve chamar connect()`)
      assert.equal(calls,ec.expectedCalls,`${ec.name} com ${cm.name} não deve reexecutar handler`)
      assertCleanListeners(c,`${ec.name}/${cm.name}`)
    }
  }
})

// 3. UNLISTEN falhando com 57P01 não executa k2:unlock na mesma conexão já invalidada
test('UNLISTEN falhando com 57P01 não executa k2:unlock na mesma conexão invalidada',async()=>{
  // Caso 3a: durante saída por erro não recuperável (RETENTION_GAP)
  {
    const cluster=createCluster({events:[ok],floor:5n})
    const c=new Session(cluster,{name:'c1'})
    c.onOp=op=>{
      if(op==='unlisten')throw Object.assign(Error('PRIVATE'),{code:'57P01'})
    }
    let connects=0
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{
        reconnect:{connect:()=>{connects++;return new Session(cluster)},initialDelayMs:0}
      }),
      {code:'RETENTION_GAP',topic:'order.created',group:'stock',position:'0',floor:'5'}
    )
    assert.equal(connects,0)
    assert.equal(c.log.includes('unlisten'),true)
    assert.equal(c.log.includes('unlock'),false,'não deve executar k2:unlock após UNLISTEN falhar com 57P01')
    assertCleanListeners(c,'c1')
  }

  // Caso 3b: durante saída limpa por abort
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster,{name:'c1'})
    c.onOp=op=>{
      if(op==='unlisten')throw Object.assign(Error('PRIVATE'),{code:'57P01'})
    }
    const ac=new AbortController()
    let connects=0
    await postgres(c).listen(source,'stock',()=>{ac.abort()},{
      signal:ac.signal,
      reconnect:{connect:()=>{connects++;return new Session(cluster)},initialDelayMs:0}
    })
    assert.equal(connects,0)
    assert.equal(c.log.includes('unlisten'),true)
    assert.equal(c.log.includes('unlock'),false,'não deve executar k2:unlock após UNLISTEN falhar com 57P01')
    assertCleanListeners(c,'c1')
  }
})

// 4. signal.aborted concorrente com erro não recuperável vs SESSION_LOST
test('signal.aborted concorrente preserva HANDLER_FAILED, PERMISSION_DENIED e ACK_UNKNOWN sem perda de conexão, e encerra limpo em SESSION_LOST',async()=>{
  // HANDLER_FAILED com abort concorrente
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster)
    const ac=new AbortController()
    let connects=0
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{
        ac.abort()
        throw Error('PRIVATE_HANDLER')
      },{
        signal:ac.signal,
        attempts:1,
        delayMs:0,
        reconnect:{connect:()=>{connects++;return new Session(cluster)},initialDelayMs:0}
      }),
      {code:'HANDLER_FAILED',topic:'order.created',group:'stock',eventId:'1',attempts:1}
    )
    assert.equal(connects,0)
    assertCleanListeners(c)
  }

  // PERMISSION_DENIED com abort concorrente
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster)
    const ac=new AbortController()
    c.onOp=op=>{
      if(op==='access'){
        ac.abort()
        throw Object.assign(Error('PRIVATE'),{code:'42501'})
      }
    }
    let connects=0
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{
        signal:ac.signal,
        reconnect:{connect:()=>{connects++;return new Session(cluster)},initialDelayMs:0}
      }),
      {code:'PERMISSION_DENIED'}
    )
    assert.equal(connects,0)
    assertCleanListeners(c)
  }

  // ACK_UNKNOWN (sem perda de conexão) com abort concorrente
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster)
    const ac=new AbortController()
    c.onOp=op=>{
      if(op==='ack'){
        ac.abort()
        throw Object.assign(Error('PRIVATE'),{code:'XX000'})
      }
    }
    let connects=0
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{
        signal:ac.signal,
        reconnect:{connect:()=>{connects++;return new Session(cluster)},initialDelayMs:0}
      }),
      {code:'ACK_UNKNOWN'}
    )
    assert.equal(connects,0)
    assertCleanListeners(c)
  }

  // SESSION_LOST com abort concorrente -> encerra limpo sem connect()
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster)
    const ac=new AbortController()
    c.onOp=op=>{
      if(op==='read'){
        ac.abort()
        throw Object.assign(Error('PRIVATE'),{code:'57P01'})
      }
    }
    let connects=0
    await postgres(c).listen(source,'stock',()=>{},{
      signal:ac.signal,
      reconnect:{connect:()=>{connects++;return new Session(cluster)},initialDelayMs:0}
    })
    assert.equal(connects,0)
    assertCleanListeners(c)
  }
})

// 5. parseReconnectOptions com protótipo customizado e getter que lança exceção
test('parseReconnectOptions rejeita protótipo customizado e getters que lançam exceção sem vazar detalhes',async()=>{
  // Protótipo customizado (connect herdado)
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster)
    c.onOp=op=>{if(op==='read')c.emit('end')}
    const protoOpts=Object.create({connect:()=>assert.fail('não deve aceitar connect herdado')})
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{reconnect:protoOpts}),
      {code:'INVALID_RECONNECT'}
    )
    assert.equal(c.log.length,0)
  }

  // Getter em connect que lança Error('GETTER_SECRET')
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster)
    c.onOp=op=>{if(op==='read')c.emit('end')}
    const badConnectGetter={}
    Object.defineProperty(badConnectGetter,'connect',{
      enumerable:true,
      get(){throw Error('GETTER_SECRET')}
    })
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{reconnect:badConnectGetter}),
      err=>{
        assert.equal(err.code,'INVALID_RECONNECT')
        assert.equal(String(err.message).includes('GETTER_SECRET'),false)
        assert.equal(JSON.stringify(err).includes('GETTER_SECRET'),false)
        return true
      }
    )
    assert.equal(c.log.length,0)
  }

  // Getter em maxAttempts que lança Error('GETTER_SECRET')
  {
    const cluster=createCluster({events:[ok]})
    const c=new Session(cluster)
    c.onOp=op=>{if(op==='read')c.emit('end')}
    const badMaxAttemptsGetter={connect:()=>assert.fail('não deve chamar connect')}
    Object.defineProperty(badMaxAttemptsGetter,'maxAttempts',{
      enumerable:true,
      get(){throw Error('GETTER_SECRET')}
    })
    await assert.rejects(
      postgres(c).listen(source,'stock',()=>{},{reconnect:badMaxAttemptsGetter}),
      err=>{
        assert.equal(err.code,'INVALID_RECONNECT')
        assert.equal(String(err.message).includes('GETTER_SECRET'),false)
        assert.equal(JSON.stringify(err).includes('GETTER_SECRET'),false)
        return true
      }
    )
    assert.equal(c.log.length,0)
  }
})

// 6. Abort durante sleepAbortable: não chama connect() e não fecha activeDb !== db já fechado duas vezes
test('abort durante sleepAbortable após queda de cliente reconectado não chama connect() nem fecha activeDb duas vezes',async()=>{
  const cluster=createCluster({events:[ok]})
  const c1=new Session(cluster,{name:'c1'})
  const c2=new Session(cluster,{name:'c2'})
  c1.onOp=op=>{if(op==='read')throw Object.assign(Error('PRIVATE'),{code:'57P01'})}
  c2.onOp=op=>{if(op==='read')throw Object.assign(Error('PRIVATE'),{code:'57P01'})}
  const ac=new AbortController()
  let connects=0
  let notices=0
  const task=postgres(c1).listen(source,'stock',()=>{},{
    signal:ac.signal,
    reconnect:{
      connect:()=>{connects++;return c2},
      // 1ª queda aguarda 30ms; 2ª queda (c2 já fechado) entraria em 60ms e é abortada aos 5ms.
      initialDelayMs:30,
      maxDelayMs:60000,
      onReconnect:()=>{
        notices++
        if(notices===2)setTimeout(()=>ac.abort(),5)
      }
    }
  })
  await withTimeout(task,500,'abort durante sleepAbortable de c2')
  assert.equal(notices,2)
  assert.equal(connects,1,'não deve chamar connect() após abort durante sleepAbortable')
  assert.equal(c1.endCalls,1)
  assert.equal(c2.endCalls,1,'activeDb !== db já fechado não pode ser fechado duas vezes')
  assertCleanListeners(c1,'c1')
  assertCleanListeners(c2,'c2')
})
