import {event as define} from './kit.mts'
import {migration,signature,publicSignature} from './pg-migration.mts'

type Fields=Record<string,'string'|'number'|'boolean'>
export function event<const F extends Fields>(topic:string,owner:string,fields:F){
  const {fields:shape,check}=define(topic,owner,fields)
  return Object.freeze({topic,owner,fields:shape,check})
}
export type Contract<F extends Fields=Fields>={readonly topic:string,readonly owner:string,readonly fields:Readonly<F>}
type Source=Contract & {readonly table:string}
type Kind={string:string,number:number,boolean:boolean}
type Payload<S extends Contract>={[K in keyof S['fields']]:Kind[S['fields'][K]]}
type Handler<S extends Contract>=(data:Payload<S>,id:string)=>void|Promise<void>
type Options={attempts?:number,delayMs?:number,signal?:AbortSignal}
type Row=Record<string,unknown>
// A connected, idle pg.Client. A pool cannot pin LISTEN and locks to one session.
type Client={
  query(sql:string,values?:unknown[]):Promise<{rows:Row[]}>
  on(name:'notification',fn:(msg:{channel:string})=>void):unknown
  on(name:'error'|'end',fn:()=>void):unknown
  removeListener(name:'notification',fn:(msg:{channel:string})=>void):unknown
  removeListener(name:'error'|'end',fn:()=>void):unknown
}
const clients=new WeakSet<Client>()
const invalid=new WeakSet<Client>()
function fail(code:string,info:Row={}){
  return Object.assign(Error(code),{code,...info})
}
function nameOK(value:string){
  return typeof value==='string'&&/^[a-z][a-z0-9_]{0,62}$/.test(value)
}
function validate(s:Source){
  if(!nameOK(s.table)||typeof s.topic!=='string'||s.topic.length>48||
     !/^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$/.test(s.topic)||
     !Object.keys(s.fields).every(nameOK)||Object.keys(s.fields).length>50)
    throw fail('INVALID_SOURCE')
}
const sources=new WeakSet<Contract>()
function isSource(s:Contract):s is Source{return sources.has(s)}
function snapshot<F extends Fields>(input:Contract<F>){
  if(!input||typeof input!=='object'||('table' in input&&!isSource(input)))throw fail('INVALID_SOURCE')
  try{
    const {topic,owner,fields}=input
    if(!fields||typeof fields!=='object'||Array.isArray(fields))throw fail('INVALID_SOURCE')
    const local=event(topic,owner,{...fields})
    publicSignature(local)
    return local
  }catch{throw fail('INVALID_SOURCE')}
}
export function onInsert<const F extends Fields>(table:string,definition:Contract<F>){
  const s=Object.freeze({...snapshot(definition),table})
  validate(s)
  signature(s)
  sources.add(s)
  return s
}
export function preview(s:Source){
  if(!sources.has(s))throw fail('INVALID_SOURCE')
  return 'BEGIN;\n'+migration(s)+'\nCOMMIT;'
}
function groupName(group:string){
  if(typeof group!=='string'||!/^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$/.test(group))
    throw fail('INVALID_GROUP')
}
function decimal(n:unknown){
  if(typeof n!=='string'||!/^(0|[1-9][0-9]*)$/.test(n))throw fail('INVALID_POSITION')
  return n
}
function notifier(){
  let pending=false,release:(()=>void)|undefined
  function send(){pending=true;release?.()}
  async function wait(){
    if(!pending)await new Promise<void>(resolve=>{
      const timer=setTimeout(resolve,5000)
      release=()=>{clearTimeout(timer);resolve()}
    })
    release=undefined
    pending=false
  }
  return {send,wait}
}

export function postgres(db:Client){
  async function query(sql:string,args:unknown[]=[],fallback='STORAGE_ERROR'){
    try{return (await db.query(sql,args)).rows}
    catch(e){
      if(fallback==='INSTALL_FAILED'){
        const code=(e as {code?:string})?.code
        if(code==='K2001')throw fail('INVALID_TABLE')
        if(code==='K2002')throw fail('INVALID_COLUMNS')
        if(code==='K2003')throw fail('CONTRACT_MISMATCH')
      }
      if((e as {code?:string})?.code==='3F000'||(e as {code?:string})?.code==='42P01')
        throw fail('NOT_INSTALLED')
      throw fail(fallback)
    }
  }
  async function session<T>(s:Contract,run:(schema:string,wake:ReturnType<typeof notifier>,check:()=>void)=>Promise<T>){
    if(clients.has(db))throw fail('CLIENT_BUSY')
    if(invalid.has(db))throw fail('SESSION_LOST')
    clients.add(db)
    const wake=notifier()
    function lost(){invalid.add(db);wake.send()}
    function check(){if(invalid.has(db))throw fail('SESSION_LOST')}
    db.on('end',lost);db.on('error',lost)
    try{
      const result=await run('"k2_'+s.topic+'"',wake,check)
      check()
      return result
    }finally{
      db.removeListener('end',lost);db.removeListener('error',lost)
      clients.delete(db)
    }
  }
  async function confirmSource(schema:string,s:Contract){
    const physical=isSource(s)
    const select=physical?'signature':'(signature::jsonb - 1) as contract'
    const rows=await query(`/* k2:meta */ select ${select} from ${schema}.meta`)
    const actual=physical?rows[0]?.signature:JSON.stringify(rows[0]?.contract)
    const expected=physical?signature(s):publicSignature(s)
    if(rows.length!==1||actual!==expected)throw fail('CONTRACT_MISMATCH')
  }
  async function apply(s:Source){
    if(!sources.has(s))throw fail('INVALID_SOURCE')
    return session(s,async()=>{
      const sql=migration(s)
      await query('BEGIN')
      try{
        await query('/* k2:install */ '+sql,[],'INSTALL_FAILED')
        await query('COMMIT',[],'INSTALL_UNKNOWN')
      }catch(e){
        try{await query('ROLLBACK')}catch{invalid.add(db)}
        throw e
      }
    })
  }
  async function status(input:Contract,group:string){
    const s=isSource(input)?input:snapshot(input)
    groupName(group)
    return session(s,async schema=>{
      await confirmSource(schema,s)
      const [r]=await query(`/* k2:status */ select coalesce(p.pos,0)::text as position,
        h.pos::text as latest,(h.pos-coalesce(p.pos,0))::text as pending
        from ${schema}.head h left join ${schema}.progress p on p.name=$1`,[group])
      return {position:decimal(r?.position),latest:decimal(r?.latest),pending:decimal(r?.pending)}
    })
  }
  async function run<S extends Contract>(input:S,group:string,handler:Handler<S>,live:boolean,
      {attempts=3,delayMs=25,signal}:Options){
    groupName(group)
    if(typeof handler!=='function'||!Number.isSafeInteger(attempts)||attempts<1||attempts>10||
       !Number.isSafeInteger(delayMs)||delayMs<0||delayMs>60000)throw fail('INVALID_CONSUMER')
    const contract=snapshot(input)
    const s=isSource(input)?input:contract
    if(signal?.aborted)return false
    return session(s,async(schema,wake,check)=>{
      const channel='k2_'+s.topic
      const notice=(msg:{channel:string})=>{if(msg.channel===channel)wake.send()}
      const key=JSON.stringify([s.topic,group])
      await confirmSource(schema,s)
      const lock='pg_catalog.hashtextextended($1::text,0)'
      const [acquired]=await query(`/* k2:lock */ select pg_catalog.pg_try_advisory_lock(${lock}) as ok`,[key])
        .catch(()=>{invalid.add(db);throw fail('SESSION_LOST')})
      if(acquired?.ok!==true)throw fail('GROUP_BUSY')
      let listening=false
      try{
        if(live){
          db.on('notification',notice)
          signal?.addEventListener('abort',wake.send)
          await query('/* k2:listen */ LISTEN '+schema)
          listening=true
        }
        await query(`/* k2:register */ insert into ${schema}.progress(name,pos) values($1,0)
          on conflict(name) do nothing`,[group])
        const [row]=await query(`/* k2:status */ select pos::text as position from ${schema}.progress where name=$1`,[group])
        let position=decimal(row?.position)
        const limit=live?100:1
        while(!signal?.aborted){
          check()
          const rows=await query(`/* k2:read */ select pos::text as id,payload from ${schema}.events
            where pos>$1::bigint order by pos limit $2`,[position,limit])
          const before=position
          let last=position
          try{
            for(const r of rows){
              if(signal?.aborted)break
              check()
              const id=decimal(r.id)
              if(BigInt(id)!==BigInt(last)+1n)throw fail('CURSOR_GAP',{eventId:id})
              let data:Payload<S>
              try{data=contract.check(r.payload) as Payload<S>}
              catch{throw fail('INVALID_PAYLOAD',{eventId:id})}
              for(let attempt=1;;attempt++){
                check()
                try{
                  const result:unknown=await handler({...data},id)
                  if(typeof (result as {next?:unknown}|null)?.next==='function')throw fail('ITERATOR')
                  break
                }catch{
                  if(attempt===attempts||signal?.aborted)throw fail('HANDLER_FAILED',
                    {topic:s.topic,group,eventId:id,attempts:attempt})
                  if(delayMs)await new Promise(resolve=>setTimeout(resolve,delayMs))
                  if(signal?.aborted)throw fail('HANDLER_FAILED',{topic:s.topic,group,eventId:id,attempts:attempt})
                }
              }
              check()
              last=id
            }
          }finally{
            // Only the contiguous successful prefix is eligible for acknowledgment.
            if(last!==position){
              check()
              const ack=await query(`/* k2:ack */ update ${schema}.progress set pos=$3::bigint
                where name=$1 and pos=$2::bigint returning pos::text`,[group,position,last],'ACK_UNKNOWN')
              if(ack.length!==1||ack[0].pos!==last)throw fail('CURSOR_CONFLICT')
              position=last
            }
          }
          if(!live)return position!==before
          check()
          if(rows.length<limit&&!signal?.aborted)await wake.wait()
        }
        return false
      }finally{
        if(live){
          signal?.removeEventListener('abort',wake.send)
          db.removeListener('notification',notice)
        }
        if(!invalid.has(db)){
          try{
            if(listening)await query('/* k2:unlisten */ UNLISTEN '+schema)
          }finally{
            try{
              const [unlocked]=await query(`/* k2:unlock */ select pg_catalog.pg_advisory_unlock(${lock}) as ok`,[key])
              if(!unlocked?.ok)throw fail('SESSION_LOST')
            }catch{invalid.add(db);throw fail('SESSION_LOST')}
          }
        }
      }
    })
  }
  return Object.freeze({apply,status,
    consume<S extends Contract>(s:S,group:string,handler:Handler<S>,options:Options={}){
      return run(s,group,handler,false,options)
    },
    async listen<S extends Contract>(s:S,group:string,handler:Handler<S>,options:Options={}){
      await run(s,group,handler,true,options)
    }
  })
}

