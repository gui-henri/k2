import {evolution,grantConsumer,migration,pruneEvents,publicSignature,resetCursorToFloor,revokeConsumer,signature,type CaptureOperation,type PruneOptions} from './pg-migration.mts'
export type {CaptureOperation,PruneOptions}
export type ResetResult = {
  readonly group:string
  readonly fromPos:string
  readonly toPos:string
  readonly skipped:string
  readonly reset:boolean
}

type FieldType='string'|'number'|'boolean'|'bigint'|'numeric'
type Fields=Record<string,FieldType>
type Kind={string:string,number:number,boolean:boolean,bigint:string,numeric:string}
const fieldKinds=new Set<string>(['string','number','boolean','bigint','numeric'])
const MIN_INT8=-9223372036854775808n
const MAX_INT8=9223372036854775807n
function isBigIntValue(value:unknown):value is string{
  if(typeof value!=='string'||value.length>20||!/^(0|-?[1-9][0-9]*)$/.test(value))return false
  const n=BigInt(value)
  return n>=MIN_INT8&&n<=MAX_INT8
}
function isNumericValue(value:unknown):value is string{
  return typeof value==='string'&&/^-?(0|[1-9][0-9]*)(\.[0-9]+)?$/.test(value)&&!/^-0(\.0+)?$/.test(value)
}
function isFieldValue(kind:FieldType,value:unknown){
  if(kind==='bigint')return isBigIntValue(value)
  if(kind==='numeric')return isNumericValue(value)
  if(kind==='number')return typeof value==='number'&&Number.isFinite(value)
  return typeof value===kind
}
export function event<const F extends Fields>(topic:string,owner:string,fields:F){
  if(typeof owner!=='string'||!owner.trim()||!plainRecord(fields)){
    throw new TypeError('Contrato inválido')
  }
  const entries=Object.entries(fields)
  if(!entries.length||entries.some(([,v])=>typeof v!=='string'||!fieldKinds.has(v))){
    throw new TypeError('Contrato inválido')
  }
  const schema=Object.freeze({...fields})
  function check(data:unknown,strict=true):{[K in keyof F]:Kind[F[K]]}{
    if(!plainRecord(data))throw new TypeError(topic)
    const rec=data as Record<string,unknown>
    const out:Record<string,unknown>={}
    for(const [key,kind] of Object.entries(schema)){
      if(!Object.hasOwn(rec,key)||!Object.prototype.propertyIsEnumerable.call(rec,key)){
        throw new TypeError([topic,owner,key,kind].join(' / '))
      }
      const value=rec[key]
      if(!isFieldValue(kind,value)){
        throw new TypeError([topic,owner,key,kind].join(' / '))
      }
      out[key]=value
    }
    const keys=Object.keys(rec)
    if(strict){
      if(keys.some(k=>!Object.hasOwn(schema,k)))throw new TypeError('Campo inesperado')
    }else{
      for(const k of keys){
        if(!Object.hasOwn(schema,k))out[k]=rec[k]
      }
    }
    return out as {[K in keyof F]:Kind[F[K]]}
  }
  return Object.freeze({topic,owner,fields:schema,check})
}
export type Contract<F extends Fields=Fields>={readonly topic:string,readonly owner:string,readonly fields:Readonly<F>}
type Source=Contract & {readonly table:string,readonly operation:CaptureOperation}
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
export type ReconnectClient = Client & { end?(): unknown }
export type ReconnectInfo = {
  readonly topic: string
  readonly group: string
  readonly attempt: number
  readonly delayMs: number
  readonly reason: string
}
export type ReconnectOptions = {
  readonly connect: (signal?: AbortSignal) => ReconnectClient | Promise<ReconnectClient>
  readonly maxAttempts?: number
  readonly initialDelayMs?: number
  readonly maxDelayMs?: number
  readonly onReconnect?: (info: ReconnectInfo) => void
}
export type ListenOptions = Options & { readonly reconnect?: ReconnectOptions }
const clients=new WeakSet<Client>()
const invalid=new WeakSet<Client>()
const allowedReconnectKeys=new Set(['connect','maxAttempts','initialDelayMs','maxDelayMs','onReconnect'])
const transientPgCodes=new Set([
  '08000','08001','08003','08004','08006','08007','08P01',
  '57P01','57P02','57P03',
  'ECONNRESET','ECONNREFUSED','EPIPE','ETIMEDOUT','ENOTFOUND',
  'EHOSTUNREACH','ENETUNREACH','ECONNABORTED','ERR_SOCKET_CLOSED'
])
function isClient(value:unknown):value is ReconnectClient{
  if(!value||typeof value!=='object')return false
  const c=value as Record<string,unknown>
  return typeof c.query==='function'&&typeof c.on==='function'&&
    typeof c.removeListener==='function'&&(c.end===undefined||typeof c.end==='function')
}
function parseReconnectOptions(raw:unknown,signal?:AbortSignal){
  if(raw===undefined)return undefined
  if(!plainRecord(raw))throw fail('INVALID_RECONNECT')
  const proto=Object.getPrototypeOf(raw)
  if(proto!==Object.prototype&&proto!==null)throw fail('INVALID_RECONNECT')
  const obj=raw as Record<string,unknown>
  for(const k of Object.keys(obj)){
    if(!allowedReconnectKeys.has(k))throw fail('INVALID_RECONNECT')
  }
  const read=(k:string)=>Object.hasOwn(obj,k)?obj[k]:undefined
  let connect:unknown,rawMaxAttempts:unknown,rawInitialDelayMs:unknown,rawMaxDelayMs:unknown,onReconnect:unknown
  try{
    connect=read('connect')
    rawMaxAttempts=read('maxAttempts')
    rawInitialDelayMs=read('initialDelayMs')
    rawMaxDelayMs=read('maxDelayMs')
    onReconnect=read('onReconnect')
  }catch{throw fail('INVALID_RECONNECT')}
  if(typeof connect!=='function')throw fail('INVALID_RECONNECT')
  const maxAttempts=rawMaxAttempts===undefined?5:rawMaxAttempts
  const validMaxAttempts=(typeof maxAttempts==='number'&&Number.isSafeInteger(maxAttempts)&&maxAttempts>=1&&maxAttempts<=1000)||
    (maxAttempts===Infinity&&signal instanceof AbortSignal)
  if(!validMaxAttempts)throw fail('INVALID_RECONNECT')
  const initialDelayMs=rawInitialDelayMs===undefined?100:rawInitialDelayMs
  if(typeof initialDelayMs!=='number'||!Number.isSafeInteger(initialDelayMs)||initialDelayMs<0||initialDelayMs>60000)
    throw fail('INVALID_RECONNECT')
  const maxDelayMs=rawMaxDelayMs===undefined?Math.max(initialDelayMs,5000):rawMaxDelayMs
  if(typeof maxDelayMs!=='number'||!Number.isSafeInteger(maxDelayMs)||maxDelayMs<initialDelayMs||maxDelayMs>300000)
    throw fail('INVALID_RECONNECT')
  if(onReconnect!==undefined&&typeof onReconnect!=='function')throw fail('INVALID_RECONNECT')
  return {
    connect:connect as ReconnectOptions['connect'],
    maxAttempts:maxAttempts as number,
    initialDelayMs,
    maxDelayMs,
    onReconnect:onReconnect as ReconnectOptions['onReconnect']
  }
}
function backoffDelay(attempt:number,initialDelayMs:number,maxDelayMs:number){
  if(initialDelayMs===0)return 0
  return Math.min(maxDelayMs,initialDelayMs*(2**Math.min(attempt-1,30)))
}
async function sleepAbortable(ms:number,signal?:AbortSignal){
  if(signal?.aborted||ms<=0)return
  await new Promise<void>(resolve=>{
    const done=()=>{clearTimeout(timer);signal?.removeEventListener('abort',done);resolve()}
    const timer=setTimeout(done,ms)
    signal?.addEventListener('abort',done,{once:true})
  })
}
async function closeClient(target:ReconnectClient){
  if(typeof target.end==='function'){
    const noop=()=>{}
    target.on('error',noop)
    try{await target.end()}catch{}
    finally{target.removeListener('error',noop)}
  }
}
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
  if(!input||typeof input!=='object')throw fail('INVALID_SOURCE')
  try{
    if(('table' in input||'operation' in input)&&!isSource(input))throw fail('INVALID_SOURCE')
    const {topic,owner,fields}=input
    if(!fields||typeof fields!=='object'||Array.isArray(fields))throw fail('INVALID_SOURCE')
    const local=event(topic,owner,{...fields})
    publicSignature(local)
    return local
  }catch{throw fail('INVALID_SOURCE')}
}
function createSource<const F extends Fields>(operation:CaptureOperation,table:string,definition:Contract<F>){
  const s=Object.freeze({...snapshot(definition),table,operation})
  validate(s)
  signature(s)
  sources.add(s)
  return s
}
export function onInsert<const F extends Fields>(table:string,definition:Contract<F>){
  return createSource('insert',table,definition)
}
export function onUpdate<const F extends Fields>(table:string,definition:Contract<F>){
  return createSource('update',table,definition)
}
export function onDelete<const F extends Fields>(table:string,definition:Contract<F>){
  return createSource('delete',table,definition)
}
export function preview(s:Source){
  if(!sources.has(s))throw fail('INVALID_SOURCE')
  return 'BEGIN;\n'+migration(s)+'\nCOMMIT;'
}
export function previewEvolve(s:Source){
  if(!sources.has(s))throw fail('INVALID_SOURCE')
  return 'BEGIN;\n'+evolution(s)+'\nCOMMIT;'
}
export function previewPrune(s:Source,options?:PruneOptions){
  if(!sources.has(s))throw fail('INVALID_SOURCE')
  return 'BEGIN;\n'+pruneEvents(s,options)+'\nCOMMIT;'
}
export function previewResetToFloor(s:Source,group:string){
  if(!sources.has(s))throw fail('INVALID_SOURCE')
  groupName(group)
  return 'BEGIN;\n'+resetCursorToFloor(s,group)+'\nCOMMIT;'
}
const reservedRoles=new Set(['public','current_user','session_user','current_role','none'])
function roleName(role:string){
  if(typeof role!=='string'||!nameOK(role)||reservedRoles.has(role))
    throw fail('INVALID_ROLE')
}
export function previewGrant(s:Source,group:string,role:string){
  if(!sources.has(s))throw fail('INVALID_SOURCE')
  groupName(group);roleName(role)
  return 'BEGIN;\n'+grantConsumer(s,group,role)+'\nCOMMIT;'
}
export function previewRevoke(s:Source,group:string,role:string){
  if(!sources.has(s))throw fail('INVALID_SOURCE')
  groupName(group);roleName(role)
  return 'BEGIN;\n'+revokeConsumer(s,group,role)+'\nCOMMIT;'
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

type SampleMap=Readonly<Record<string,string|number|boolean>>
type UnitMap=Readonly<Record<string,string>>
export type ConsumerSpec={
  readonly team:string
  readonly contract:Contract
  readonly units?:UnitMap
  readonly expected?:SampleMap
}
export type EvolutionChecks={
  readonly currentUnits?:UnitMap
  readonly nextUnits?:UnitMap
  readonly currentSample?:SampleMap
  readonly nextSample?:SampleMap
}
export type EvolutionIssue={
  readonly code:'TABLE_MISMATCH'|'TOPIC_MISMATCH'|'OWNER_MISMATCH'|'OPERATION_MISMATCH'|'FIELD_REMOVED'|'FIELD_MISSING'|'TYPE_MISMATCH'|'UNIT_MISMATCH'|'EXAMPLE_MISMATCH'|'DEPLOY_ORDER'
  readonly severity:'error'|'warning'
  readonly scope:'producer'|'consumer'
  readonly field?:string
  readonly team?:string
  readonly teams?:readonly string[]
  readonly migration:string
}
function plainRecord(value:unknown){
  return Boolean(value)&&typeof value==='object'&&!Array.isArray(value)
}
function isPlainObject(value:unknown){
  if(!plainRecord(value))return false
  const proto=Object.getPrototypeOf(value)
  return proto===Object.prototype||proto===null
}
function checkUnitsMap(value:unknown,code:string):UnitMap|undefined{
  if(value===undefined)return undefined
  if(!isPlainObject(value))throw fail(code)
  const out:Record<string,string>={}
  try{
    const rec=value as Record<string,unknown>
    for(const k of Object.keys(rec)){
      const v=rec[k]
      if(!nameOK(k)||typeof v!=='string'||!v.trim())throw fail(code)
      out[k]=v
    }
  }catch{throw fail(code)}
  return out
}
function checkSampleMap(value:unknown,code:string,fields?:Record<string,FieldType>):SampleMap|undefined{
  if(value===undefined)return undefined
  if(!isPlainObject(value))throw fail(code)
  const out:Record<string,string|number|boolean>={}
  try{
    const rec=value as Record<string,unknown>
    for(const k of Object.keys(rec)){
      const v=rec[k]
      if(!nameOK(k))throw fail(code)
      const t=typeof v
      if(t!=='string'&&t!=='boolean'&&(t!=='number'||!Number.isFinite(v)))throw fail(code)
      if(fields&&Object.hasOwn(fields,k)&&!isFieldValue(fields[k],v))throw fail(code)
      out[k]=v as string|number|boolean
    }
  }catch{throw fail(code)}
  return out
}
function parseProducerFields(list:unknown):Record<string,FieldType>|null{
  if(!Array.isArray(list)||list.length<1||list.length>50)return null
  const out:Record<string,FieldType>={}
  for(const item of list){
    if(!Array.isArray(item)||item.length!==2)return null
    const [name,kind]=item
    if(typeof name!=='string'||!nameOK(name)||Object.hasOwn(out,name))return null
    if(typeof kind!=='string'||!fieldKinds.has(kind))return null
    out[name]=kind as FieldType
  }
  return out
}
function parseSignature(raw:unknown,physical:boolean){
  if(!Array.isArray(raw))return null
  const format=raw[0]
  if(format===1){
    if(raw.length!==(physical?5:4))return null
    const table=physical?raw[1]:undefined
    const topic=raw[physical?2:1]
    const owner=raw[physical?3:2]
    const fields=parseProducerFields(raw[physical?4:3])
    if((physical&&typeof table!=='string')||typeof topic!=='string'||typeof owner!=='string'||!fields)return null
    return {table,topic,owner,fields,operation:'insert' as CaptureOperation}
  }
  if(format===2){
    if(raw.length!==(physical?6:5))return null
    const table=physical?raw[1]:undefined
    const topic=raw[physical?2:1]
    const owner=raw[physical?3:2]
    const fields=parseProducerFields(raw[physical?4:3])
    const op=raw[raw.length-1]
    if((physical&&typeof table!=='string')||typeof topic!=='string'||typeof owner!=='string'||!fields)return null
    if(op!=='update'&&op!=='delete')return null
    return {table,topic,owner,fields,operation:op as CaptureOperation}
  }
  return null
}
function projectPayload<S extends Contract>(
  raw:unknown,
  consumer:ReturnType<typeof event>,
  producerFields:Record<string,FieldType>
):Payload<S>{
  if(!plainRecord(raw))throw fail('INVALID_PAYLOAD')
  const record=raw as Record<string,unknown>
  const snap:Record<string,unknown>={}
  for(const key of Object.keys(record)){
    if(!Object.hasOwn(producerFields,key))throw fail('INVALID_PAYLOAD')
    const value=record[key]
    if(!isFieldValue(producerFields[key],value))throw fail('INVALID_PAYLOAD')
    snap[key]=value
  }
  consumer.check(snap,false)
  const projected:Record<string,unknown>={}
  for(const key of Object.keys(consumer.fields))projected[key]=snap[key]
  return projected as Payload<S>
}
export function checkEvolution(
  current:Contract,
  next:Contract,
  consumers:readonly ConsumerSpec[]=[],
  checks:EvolutionChecks={}
){
  const cur=snapshot(current)
  const nxt=snapshot(next)
  if(!Array.isArray(consumers))throw fail('INVALID_CONSUMER')
  if(!plainRecord(checks))throw fail('INVALID_SOURCE')
  let rawCurrentUnits:unknown,rawNextUnits:unknown,rawCurrentSample:unknown,rawNextSample:unknown
  try{
    rawCurrentUnits=checks.currentUnits
    rawNextUnits=checks.nextUnits
    rawCurrentSample=checks.currentSample
    rawNextSample=checks.nextSample
  }catch{throw fail('INVALID_SOURCE')}
  const currentUnits=checkUnitsMap(rawCurrentUnits,'INVALID_SOURCE')
  const nextUnits=checkUnitsMap(rawNextUnits,'INVALID_SOURCE')
  const currentSample=checkSampleMap(rawCurrentSample,'INVALID_SOURCE',cur.fields)
  const nextSample=checkSampleMap(rawNextSample,'INVALID_SOURCE',nxt.fields)
  const seenTeams=new Set<string>()
  const parsedConsumers:{team:string,contract:ReturnType<typeof event>,units?:UnitMap,expected?:SampleMap,sourceOperation?:CaptureOperation}[]=[]
  for(const item of consumers){
    if(!plainRecord(item))throw fail('INVALID_CONSUMER')
    let rawTeam:unknown,rawUnits:unknown,rawExpected:unknown,rawContract:unknown
    try{
      rawTeam=item.team
      rawUnits=item.units
      rawExpected=item.expected
      rawContract=item.contract
    }catch{throw fail('INVALID_CONSUMER')}
    const team=rawTeam as string
    groupName(team)
    if(seenTeams.has(team))throw fail('INVALID_CONSUMER')
    seenTeams.add(team)
    const units=checkUnitsMap(rawUnits,'INVALID_CONSUMER')
    const expected=checkSampleMap(rawExpected,'INVALID_CONSUMER')
    const sourceOperation=plainRecord(rawContract)&&isSource(rawContract as Contract)?(rawContract as Source).operation:undefined
    const contract=snapshot(rawContract as Contract)
    checkSampleMap(expected,'INVALID_CONSUMER',contract.fields)
    parsedConsumers.push({team,contract,units,expected,sourceOperation})
  }
  const issues:EvolutionIssue[]=[]
  const affected=(field:string)=>parsedConsumers.filter(c=>Object.hasOwn(c.contract.fields,field)).map(c=>c.team)
  const teamRef=(teams:string[])=>teams.length===1?{team:teams[0],teams:Object.freeze(teams)}:{teams:Object.freeze(teams)}

  if(isSource(current)&&isSource(next)&&current.table!==next.table){
    issues.push(Object.freeze({code:'TABLE_MISMATCH',severity:'error',scope:'producer',
      migration:'Crie um novo tópico para monitorar outra tabela física.'}))
  }
  if(isSource(current)&&isSource(next)&&current.operation!==next.operation){
    issues.push(Object.freeze({code:'OPERATION_MISMATCH',severity:'error',scope:'producer',
      migration:'Crie um novo tópico para capturar outra operação (INSERT, UPDATE ou DELETE).'}))
  }
  if(cur.topic!==nxt.topic){
    issues.push(Object.freeze({code:'TOPIC_MISMATCH',severity:'error',scope:'producer',
      migration:'Crie um novo tópico em vez de alterar o nome do tópico existente.'}))
  }
  if(cur.owner!==nxt.owner){
    issues.push(Object.freeze({code:'OWNER_MISMATCH',severity:'error',scope:'producer',
      migration:'Preserve o proprietário declarado do tópico instalado.'}))
  }
  for(const [field,kind] of Object.entries(cur.fields)){
    if(!Object.hasOwn(nxt.fields,field)){
      issues.push(Object.freeze({code:'FIELD_REMOVED',severity:'error',scope:'producer',field,...teamRef(affected(field)),
        migration:'Preserve o campo existente; remova apenas após migrar consumidores para outro tópico.'}))
    }else if(nxt.fields[field]!==kind){
      issues.push(Object.freeze({code:'TYPE_MISMATCH',severity:'error',scope:'producer',field,...teamRef(affected(field)),
        migration:'Mantenha o campo atual e publique o novo tipo em outro campo.'}))
    }else{
      if(currentUnits&&Object.hasOwn(currentUnits,field)&&
         (!nextUnits||!Object.hasOwn(nextUnits,field)||currentUnits[field]!==nextUnits[field])){
        issues.push(Object.freeze({code:'UNIT_MISMATCH',severity:'error',scope:'producer',field,...teamRef(affected(field)),
          migration:'Preserve a unidade antiga e publique a nova unidade em outro campo.'}))
      }
      if(currentSample&&Object.hasOwn(currentSample,field)&&
         (!nextSample||!Object.hasOwn(nextSample,field)||!Object.is(currentSample[field],nextSample[field]))){
        issues.push(Object.freeze({code:'EXAMPLE_MISMATCH',severity:'error',scope:'producer',field,...teamRef(affected(field)),
          migration:'Confira a conversão do valor para o mesmo registro sintético antes de evoluir.'}))
      }
    }
  }
  for(const {team,contract:c,units,expected,sourceOperation} of parsedConsumers){
    if(isSource(next)&&sourceOperation&&sourceOperation!==next.operation){
      issues.push(Object.freeze({code:'OPERATION_MISMATCH',severity:'error',scope:'consumer',team,
        migration:'Alinhe a operação declarada pelo consumidor à operação capturada pelo produtor.'}))
    }
    if(c.topic!==nxt.topic){
      issues.push(Object.freeze({code:'TOPIC_MISMATCH',severity:'error',scope:'consumer',team,
        migration:'Alinhe o tópico declarado pelo consumidor ao do produtor.'}))
    }
    if(c.owner!==nxt.owner){
      issues.push(Object.freeze({code:'OWNER_MISMATCH',severity:'error',scope:'consumer',team,
        migration:'Alinhe o proprietário declarado pelo consumidor ao do produtor.'}))
    }
    for(const [field,kind] of Object.entries(c.fields)){
      if(!Object.hasOwn(nxt.fields,field)){
        if(!Object.hasOwn(cur.fields,field)){
          issues.push(Object.freeze({code:'FIELD_MISSING',severity:'error',scope:'consumer',team,field,
            migration:'Publique o campo no produtor antes de exigi-lo no consumidor.'}))
        }
        continue
      }
      if(nxt.fields[field]!==kind){
        issues.push(Object.freeze({code:'TYPE_MISMATCH',severity:'error',scope:'consumer',team,field,
          migration:'Alinhe o tipo esperado pelo consumidor ao contrato do produtor.'}))
        continue
      }
      if(!Object.hasOwn(cur.fields,field)){
        issues.push(Object.freeze({code:'DEPLOY_ORDER',severity:'warning',scope:'consumer',team,field,
          migration:'Aplique evolve no produtor antes de subir este consumidor; eventos anteriores à evolução não contêm este campo.'}))
      }
      if(units&&Object.hasOwn(units,field)&&
         (!nextUnits||!Object.hasOwn(nextUnits,field)||units[field]!==nextUnits[field])){
        issues.push(Object.freeze({code:'UNIT_MISMATCH',severity:'error',scope:'consumer',team,field,
          migration:'Alinhe a unidade esperada pelo consumidor à unidade publicada pelo produtor.'}))
      }
      if(expected&&Object.hasOwn(expected,field)&&
         (!nextSample||!Object.hasOwn(nextSample,field)||!Object.is(expected[field],nextSample[field]))){
        issues.push(Object.freeze({code:'EXAMPLE_MISMATCH',severity:'error',scope:'consumer',team,field,
          migration:'Corrija a expectativa do consumidor ou a conversão do produtor para o mesmo registro sintético.'}))
      }
    }
  }
  return Object.freeze({compatible:!issues.some(i=>i.severity==='error'),issues:Object.freeze(issues)})
}

export function postgres(db:Client){
  function clientOps(activeDb:Client){
    async function query(sql:string,args:unknown[]=[],fallback='STORAGE_ERROR'){
      try{return (await activeDb.query(sql,args)).rows}
      catch(e){
        const code=(e as {code?:string})?.code
        if(code==='42501')throw fail('PERMISSION_DENIED')
        if(fallback==='INSTALL_FAILED'||fallback==='EVOLVE_FAILED'){
          if(code==='K2001')throw fail('INVALID_TABLE')
          if(code==='K2002')throw fail('INVALID_COLUMNS')
          if(code==='K2003')throw fail('CONTRACT_MISMATCH')
          if(code==='K2005')throw fail('BREAKING_CHANGE')
        }
        if(fallback==='GRANT_FAILED'||fallback==='REVOKE_FAILED'){
          if(code==='K2003')throw fail('CONTRACT_MISMATCH')
          if(code==='K2004')throw fail('INVALID_ROLE')
        }
        if(fallback==='PRUNE_FAILED'){
          if(code==='K2003')throw fail('CONTRACT_MISMATCH')
        }
        if(fallback==='RESET_FAILED'){
          if(code==='K2003')throw fail('CONTRACT_MISMATCH')
          if(code==='K2006')throw fail('GROUP_BUSY')
          if(code==='K2007')throw fail('UNKNOWN_GROUP')
        }
        if(code==='3F000'||code==='42P01')
          throw fail('NOT_INSTALLED')
        if(invalid.has(activeDb)||(typeof code==='string'&&transientPgCodes.has(code))){
          invalid.add(activeDb)
          throw fail(fallback==='STORAGE_ERROR'?'SESSION_LOST':fallback)
        }
        throw fail(fallback)
      }
    }
    async function confirmSource(schema:string,s:Contract){
      const physical=isSource(s)
      const rows=physical
        ?await query(`/* k2:meta */ select signature from ${schema}.meta`)
        :await query(`/* k2:meta */ select contract from ${schema}.contract`)
      if(rows.length!==1)throw fail('CONTRACT_MISMATCH')
      let raw:unknown
      try{raw=physical?JSON.parse(String(rows[0].signature)):rows[0].contract}
      catch{throw fail('CONTRACT_MISMATCH')}
      const parsed=parseSignature(raw,physical)
      if(!parsed||parsed.topic!==s.topic||parsed.owner!==s.owner||(physical&&(parsed.table!==s.table||parsed.operation!==(s as Source).operation)))
        throw fail('CONTRACT_MISMATCH')
      for(const [field,kind] of Object.entries(s.fields)){
        if(!Object.hasOwn(parsed.fields,field)||parsed.fields[field]!==kind)throw fail('CONTRACT_MISMATCH')
      }
      return parsed.fields
    }
    async function confirmAccess(schema:string,topic:string,group:string){
      const rows=await query(`/* k2:access */ select (
        pg_catalog.pg_has_role(current_user,n.nspowner,'USAGE')
        or exists(select 1 from ${schema}.consumers c where c.group_name=$1)
      ) as ok from pg_catalog.pg_namespace n where n.nspname=$2`,[group,'k2_'+topic])
      if(rows[0]?.ok!==true)throw fail('PERMISSION_DENIED')
    }
    return {query,confirmSource,confirmAccess}
  }
  const {query,confirmSource,confirmAccess}=clientOps(db)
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
  async function execDDL(s:Source,tag:string,sql:string,failed:string,unknown:string){
    return session(s,async()=>{
      await query('BEGIN')
      try{
        await query(`/* k2:${tag} */ `+sql,[],failed)
        await query('COMMIT',[],unknown)
      }catch(e){
        try{await query('ROLLBACK')}catch{invalid.add(db)}
        throw e
      }
    })
  }
  async function apply(s:Source){
    if(!sources.has(s))throw fail('INVALID_SOURCE')
    return execDDL(s,'install',migration(s),'INSTALL_FAILED','INSTALL_UNKNOWN')
  }
  async function evolve(s:Source){
    if(!sources.has(s))throw fail('INVALID_SOURCE')
    return execDDL(s,'evolve',evolution(s),'EVOLVE_FAILED','EVOLVE_UNKNOWN')
  }
  async function grant(s:Source,group:string,role:string){
    if(!sources.has(s))throw fail('INVALID_SOURCE')
    groupName(group);roleName(role)
    return execDDL(s,'grant',grantConsumer(s,group,role),'GRANT_FAILED','GRANT_UNKNOWN')
  }
  async function revoke(s:Source,group:string,role:string){
    if(!sources.has(s))throw fail('INVALID_SOURCE')
    groupName(group);roleName(role)
    return execDDL(s,'revoke',revokeConsumer(s,group,role),'REVOKE_FAILED','REVOKE_UNKNOWN')
  }
  async function prune(s:Source,options?:PruneOptions){
    if(!sources.has(s))throw fail('INVALID_SOURCE')
    const sql=pruneEvents(s,options)
    return session(s,async schema=>{
      await query('BEGIN')
      try{
        await query('/* k2:prune */ '+sql,[],'PRUNE_FAILED')
        const [r]=await query(`/* k2:prune_result */ select
          coalesce(nullif(pg_catalog.current_setting('k2.pruned',true),''),'0') as deleted,
          floor::text as floor,pos::text as latest,(pos-floor)::text as retained
          from ${schema}.head`,[],'PRUNE_FAILED')
        const result={
          deleted:decimal(r?.deleted),floor:decimal(r?.floor),
          latest:decimal(r?.latest),retained:decimal(r?.retained)
        }
        await query('COMMIT',[],'PRUNE_UNKNOWN')
        return result
      }catch(e){
        try{await query('ROLLBACK')}catch{invalid.add(db)}
        throw e
      }
    })
  }
  async function resetToFloor(s:Source,group:string):Promise<ResetResult>{
    if(!sources.has(s))throw fail('INVALID_SOURCE')
    groupName(group)
    const sql=resetCursorToFloor(s,group)
    return session(s,async()=>{
      await query('BEGIN')
      try{
        await query('/* k2:reset */ '+sql,[],'RESET_FAILED')
        const [r]=await query(`/* k2:reset_result */ select
          nullif(pg_catalog.current_setting('k2.reset_from',true),'') as from_pos,
          nullif(pg_catalog.current_setting('k2.reset_to',true),'') as to_pos,
          nullif(pg_catalog.current_setting('k2.reset_skipped',true),'') as skipped,
          nullif(pg_catalog.current_setting('k2.reset_done',true),'') as reset_done`,[],'RESET_FAILED')
        if(r?.reset_done!=='true'&&r?.reset_done!=='false')throw fail('RESET_FAILED')
        const result:ResetResult={
          group,
          fromPos:decimal(r.from_pos),
          toPos:decimal(r.to_pos),
          skipped:decimal(r.skipped),
          reset:r.reset_done==='true'
        }
        await query('COMMIT',[],'RESET_UNKNOWN')
        return result
      }catch(e){
        try{await query('ROLLBACK')}catch{invalid.add(db)}
        throw e
      }
    })
  }
  function retention(input:Contract):Promise<{floor:string,latest:string,retained:string}>
  function retention(input:Contract,group:string):Promise<{floor:string,latest:string,retained:string,position:string,expired:string}>
  async function retention(input:Contract,group?:string){
    const s=isSource(input)?input:snapshot(input)
    if(group!==undefined)groupName(group)
    return session(s,async schema=>{
      await confirmSource(schema,s)
      if(group===undefined){
        const [r]=await query(`/* k2:retention */ select floor::text as floor,
          pos::text as latest,(pos-floor)::text as retained from ${schema}.head`)
        return {floor:decimal(r?.floor),latest:decimal(r?.latest),retained:decimal(r?.retained)}
      }
      await confirmAccess(schema,s.topic,group)
      const [r]=await query(`/* k2:retention */ select h.floor::text as floor,
        h.pos::text as latest,(h.pos-h.floor)::text as retained,
        coalesce(p.pos,0)::text as position,
        greatest(0::bigint,h.floor-coalesce(p.pos,0))::text as expired
        from ${schema}.head h left join ${schema}.progress p on p.name=$1`,[group])
      return {
        floor:decimal(r?.floor),latest:decimal(r?.latest),retained:decimal(r?.retained),
        position:decimal(r?.position),expired:decimal(r?.expired)
      }
    })
  }
  async function status(input:Contract,group:string){
    const s=isSource(input)?input:snapshot(input)
    groupName(group)
    return session(s,async schema=>{
      await confirmSource(schema,s)
      await confirmAccess(schema,s.topic,group)
      const [r]=await query(`/* k2:status */ select coalesce(p.pos,0)::text as position,
        h.pos::text as latest,(h.pos-coalesce(p.pos,0))::text as pending
        from ${schema}.head h left join ${schema}.progress p on p.name=$1`,[group])
      return {position:decimal(r?.position),latest:decimal(r?.latest),pending:decimal(r?.pending)}
    })
  }
  async function runSession<S extends Contract>(
    activeDb:Client,
    schema:string,
    s:Contract,
    contract:ReturnType<typeof event>,
    group:string,
    handler:Handler<S>,
    live:boolean,
    {attempts=3,delayMs=25,signal}:Options,
    wake:ReturnType<typeof notifier>,
    check:()=>void,
    onHealthy?:()=>void
  ){
    const {query,confirmSource,confirmAccess}=clientOps(activeDb)
    const channel='k2_'+s.topic
    const notice=(msg:{channel:string})=>{if(msg.channel===channel)wake.send()}
    const key=JSON.stringify([s.topic,group])
    let producerFields=await confirmSource(schema,s)
    await confirmAccess(schema,s.topic,group)
    const lock='pg_catalog.hashtextextended($1::text,0)'
    const [acquired]=await query(`/* k2:lock */ select pg_catalog.pg_try_advisory_lock(${lock}) as ok`,[key])
      .catch(()=>{invalid.add(activeDb);throw fail('SESSION_LOST')})
    if(acquired?.ok!==true)throw fail('GROUP_BUSY')
    let listening=false
    let failed=false
    try{
      if(live){
        activeDb.on('notification',notice)
        signal?.addEventListener('abort',wake.send)
        await query('/* k2:listen */ LISTEN '+schema)
        listening=true
      }
      await query(`/* k2:register */ insert into ${schema}.progress(name,pos) values($1,0)
        on conflict(name) do nothing`,[group])
      const [row]=await query(`/* k2:status */ select pos::text as position from ${schema}.progress where name=$1`,[group])
      let position=decimal(row?.position)
      const limit=live?100:1
      let accessFresh=true
      while(!signal?.aborted){
        check()
        const rows=await query(`/* k2:read */ select h.floor::text as floor,e.pos::text as id,e.payload
          from ${schema}.head h
          left join lateral (
            select pos,payload from ${schema}.events where pos>$1::bigint order by pos limit $2
          ) e on true order by e.pos`,[position,limit])
        const floor=rows[0]?.floor!==undefined?decimal(rows[0].floor):'0'
        if(BigInt(position)<BigInt(floor))throw fail('RETENTION_GAP',{topic:s.topic,group,position,floor})
        const events=rows.filter(r=>r.id!==null&&r.id!==undefined)
        if(events.length&&!accessFresh){
          await confirmAccess(schema,s.topic,group)
          accessFresh=true
        }
        const before=position
        let last=position
        try{
          for(const r of events){
            if(signal?.aborted)break
            check()
            const id=decimal(r.id)
            if(BigInt(id)!==BigInt(last)+1n)throw fail('CURSOR_GAP',{eventId:id})
            let data:Payload<S>
            try{data=projectPayload<S>(r.payload,contract,producerFields)}
            catch{
              // Refresh producer metadata once in case the topic evolved while this session was open.
              try{producerFields=await confirmSource(schema,s)}
              catch(e){check();throw e}
              check()
              try{data=projectPayload<S>(r.payload,contract,producerFields)}
              catch{throw fail('INVALID_PAYLOAD',{eventId:id})}
            }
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
            if(!invalid.has(activeDb))onHealthy?.()
          }
        }
        if(!live)return position!==before
        check()
        if(events.length<limit&&!signal?.aborted){
          onHealthy?.()
          await wake.wait()
          accessFresh=false
        }
      }
      return false
    }catch(err){
      failed=true
      throw err
    }finally{
      if(live){
        signal?.removeEventListener('abort',wake.send)
        activeDb.removeListener('notification',notice)
      }
      if(!invalid.has(activeDb)){
        try{
          if(listening)await query('/* k2:unlisten */ UNLISTEN '+schema)
        }catch{
          invalid.add(activeDb)
          if(!failed)throw fail('SESSION_LOST')
        }
        if(!invalid.has(activeDb)){
          try{
            const [unlocked]=await query(`/* k2:unlock */ select pg_catalog.pg_advisory_unlock(${lock}) as ok`,[key])
            if(!unlocked?.ok)throw fail('SESSION_LOST')
          }catch{
            invalid.add(activeDb)
            if(!failed)throw fail('SESSION_LOST')
          }
        }
      }
    }
  }
  async function runOn<S extends Contract>(
    activeDb:Client,
    s:Contract,
    contract:ReturnType<typeof event>,
    group:string,
    handler:Handler<S>,
    options:Options,
    onHealthy?:()=>void
  ){
    const wake=notifier()
    function lost(){invalid.add(activeDb);wake.send()}
    function check(){if(invalid.has(activeDb))throw fail('SESSION_LOST')}
    activeDb.on('end',lost);activeDb.on('error',lost)
    try{
      await runSession(activeDb,'"k2_'+s.topic+'"',s,contract,group,handler,true,options,wake,check,onHealthy)
      check()
    }finally{
      activeDb.removeListener('end',lost);activeDb.removeListener('error',lost)
    }
  }
  async function listenWithReconnect<S extends Contract>(
    s:Contract,
    contract:ReturnType<typeof event>,
    group:string,
    handler:Handler<S>,
    options:Options,
    reconnect:NonNullable<ReturnType<typeof parseReconnectOptions>>
  ){
    const {signal}=options
    if(clients.has(db))throw fail('CLIENT_BUSY')
    if(invalid.has(db))throw fail('SESSION_LOST')
    clients.add(db)
    let activeDb:ReconnectClient|null=db
    let hasDropped=false
    let reconnectAttempt=0
    const markHealthy=()=>{reconnectAttempt=0}
    try{
      for(;;){
        const current:ReconnectClient|null=activeDb
        if(current===null)break
        try{
          await runOn(current,s,contract,group,handler,options,markHealthy)
          return
        }catch(err){
          const code=(err as {code?:string})?.code
          const recoverable=code==='SESSION_LOST'||
            (code==='ACK_UNKNOWN'&&invalid.has(current))||
            (code==='GROUP_BUSY'&&hasDropped)
          if(!recoverable)throw err
          if(signal?.aborted)return
          hasDropped=true
          let reason=code as string
          invalid.add(current)
          activeDb=null
          await closeClient(current)
          if(current!==db)clients.delete(current)
          if(signal?.aborted)return
          for(;;){
            reconnectAttempt++
            if(reconnectAttempt>reconnect.maxAttempts){
              throw fail('RECONNECT_EXHAUSTED',{
                topic:s.topic,group,attempts:reconnect.maxAttempts,lastCode:reason
              })
            }
            const waitMs=backoffDelay(reconnectAttempt,reconnect.initialDelayMs,reconnect.maxDelayMs)
            try{
              reconnect.onReconnect?.(Object.freeze({
                topic:s.topic,group,attempt:reconnectAttempt,delayMs:waitMs,reason
              }))
            }catch{}
            await sleepAbortable(waitMs,signal)
            if(signal?.aborted)return
            let nextDb:unknown
            try{nextDb=await reconnect.connect(signal)}
            catch{
              reason='CONNECT_FAILED'
              if(signal?.aborted)return
              continue
            }
            if(signal?.aborted){
              if(isClient(nextDb)&&nextDb!==db&&!clients.has(nextDb))await closeClient(nextDb)
              return
            }
            if(!isClient(nextDb))throw fail('INVALID_CLIENT')
            if(nextDb===db||clients.has(nextDb))throw fail('CLIENT_BUSY')
            if(invalid.has(nextDb))throw fail('INVALID_CLIENT')
            clients.add(nextDb)
            activeDb=nextDb
            break
          }
        }
      }
    }finally{
      if(activeDb!==null&&activeDb!==db){
        await closeClient(activeDb)
        clients.delete(activeDb)
      }
      clients.delete(db)
    }
  }
  async function run<S extends Contract>(input:S,group:string,handler:Handler<S>,live:boolean,
      {attempts=3,delayMs=25,signal}:Options){
    groupName(group)
    if(typeof handler!=='function'||!Number.isSafeInteger(attempts)||attempts<1||attempts>10||
       !Number.isSafeInteger(delayMs)||delayMs<0||delayMs>60000)throw fail('INVALID_CONSUMER')
    const contract=snapshot(input)
    const s=isSource(input)?input:contract
    if(signal?.aborted)return false
    return session(s,(schema,wake,check)=>
      runSession(db,schema,s,contract,group,handler,live,{attempts,delayMs,signal},wake,check))
  }
  return Object.freeze({apply,evolve,grant,revoke,prune,resetToFloor,retention,status,
    consume<S extends Contract>(s:S,group:string,handler:Handler<S>,options:Options={}){
      return run(s,group,handler,false,options)
    },
    async listen<S extends Contract>(input:S,group:string,handler:Handler<S>,options:ListenOptions={}){
      const {attempts=3,delayMs=25,signal,reconnect:rawReconnect}=options
      groupName(group)
      if(typeof handler!=='function'||!Number.isSafeInteger(attempts)||attempts<1||attempts>10||
         !Number.isSafeInteger(delayMs)||delayMs<0||delayMs>60000)throw fail('INVALID_CONSUMER')
      const contract=snapshot(input)
      const s=isSource(input)?input:contract
      const reconnect=parseReconnectOptions(rawReconnect,signal)
      if(signal?.aborted)return
      if(!reconnect){
        await run(input,group,handler,true,{attempts,delayMs,signal})
        return
      }
      await listenWithReconnect(s,contract,group,handler,{attempts,delayMs,signal},reconnect)
    }
  })
}

