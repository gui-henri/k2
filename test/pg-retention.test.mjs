import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {event,onInsert,postgres}=pg
const {migration,evolution,signature}=pgMigration

const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const source=onInsert('orders',publicOrder)
const ok={id:7,paid:true}

function hex(text){
  return Buffer.from(text,'utf8').toString('hex')
}

function okSync(fn,label){
  try{return fn()}
  catch(e){assert.fail(`${label}: lançou ${e?.code??e?.message??e}`)}
}

async function okRun(promise,label){
  try{return await promise}
  catch(e){assert.fail(`${label}: rejeitou com ${e?.code??e?.message??e}`)}
}

class RetentionSession extends EventEmitter {
  constructor({
    events=[],
    floor=0n,
    latest=null,
    offsets=new Map(),
    allowedGroups=['billing','inventory'],
    canReadMeta=false,
    pruneResult=null,
    onRead=null
  }={}){
    super()
    this.events=events.map(e=>({pos:BigInt(e.pos),payload:e.payload}))
    this.floor=BigInt(floor)
    const maxPos=this.events.reduce((m,e)=>e.pos>m?e.pos:m,0n)
    this.latest=latest===null?(maxPos>this.floor?maxPos:this.floor):BigInt(latest)
    this.offsets=new Map([...offsets.entries()].map(([k,v])=>[k,BigInt(v)]))
    this.allowedGroups=new Set(allowedGroups)
    this.canReadMeta=canReadMeta
    this.pruneResult=pruneResult
    this.onRead=onRead
    this.signature=signature(source)
    this.log=[]
    this.sqlLog=[]
    this.fail=null
    this.code=null
    this.failMessage='PRIVATE_SECRET_DETAIL'
    this.failRollback=false
    this.accessRows=null
    this.readCount=0
  }
  async query(sql,args=[]){
    const tag=sql.match(/\/\* k2:(\w+) \*\//)?.[1]
    const op=tag??(sql==='BEGIN'||sql==='COMMIT'||sql==='ROLLBACK'?sql:sql)
    this.log.push(op)
    this.sqlLog.push({op,sql,args})
    if(op==='ROLLBACK'&&this.failRollback)throw Object.assign(Error(this.failMessage),{code:'08006'})
    if(this.fail===op)throw Object.assign(Error(this.failMessage),{code:this.code})
    let rows=[]
    const g=typeof args[0]==='string'?args[0]:undefined
    const pos=g!==undefined?(this.offsets.get(g)??0n):0n
    if(op==='meta'){
      if(/\.meta\b/i.test(sql)){
        if(!this.canReadMeta)throw Object.assign(Error('permission denied for table meta PRIVATE_SECRET_DETAIL'),{code:'42501'})
        rows=[{signature:this.signature}]
      }else if(/\.contract\b/i.test(sql)){
        const contract=JSON.parse(this.signature)
        contract.splice(1,1)
        rows=[{contract}]
      }
    }
    if(op==='access'){
      rows=this.accessRows??[{ok:this.allowedGroups.has(g)}]
    }
    if(op==='lock')rows=[{ok:true}]
    if(op==='unlock')rows=[{ok:true}]
    if(op==='register'){
      if(!this.allowedGroups.has(g))throw Object.assign(Error('new row violates row-level security policy PRIVATE_SECRET_DETAIL'),{code:'42501'})
      if(!this.offsets.has(g))this.offsets.set(g,0n)
    }
    if(op==='status'){
      rows=[{position:String(pos),latest:String(this.latest),pending:String(this.latest-pos)}]
    }
    if(op==='retention'){
      const retained=this.latest-this.floor
      if(g!==undefined){
        const expired=this.floor>pos?this.floor-pos:0n
        rows=[{
          floor:String(this.floor),
          latest:String(this.latest),
          retained:String(retained),
          position:String(pos),
          expired:String(expired)
        }]
      }else{
        rows=[{
          floor:String(this.floor),
          latest:String(this.latest),
          retained:String(retained)
        }]
      }
    }
    if(op==='prune_result'){
      const r=this.pruneResult??{deleted:'0',floor:String(this.floor),latest:String(this.latest),retained:String(this.latest-this.floor)}
      rows=[{
        deleted:String(r.deleted),
        floor:String(r.floor),
        latest:String(r.latest),
        retained:String(r.retained??(BigInt(r.latest)-BigInt(r.floor)))
      }]
    }
    if(op==='read'){
      this.readCount++
      if(this.onRead)this.onRead(this.readCount,this)
      const start=BigInt(args[0])
      const limit=Number(args[1])
      const matched=this.events.filter(e=>e.pos>start).sort((a,b)=>a.pos<b.pos?-1:1).slice(0,limit)
      if(matched.length){
        rows=matched.map(e=>({floor:String(this.floor),id:String(e.pos),payload:e.payload}))
      }else{
        rows=[{floor:String(this.floor),id:null,payload:null}]
      }
    }
    if(op==='ack'){
      if(this.allowedGroups.has(g)&&String(pos)===args[1]){
        this.offsets.set(g,BigInt(args[2]))
        rows=[{pos:args[2]}]
      }
    }
    return {rows}
  }
}

test('exports esperados de retenção existem em pg-migration.mts e postgres.mts',()=>{
  assert.equal(typeof pgMigration.migration,'function')
  assert.equal(typeof pgMigration.evolution,'function')
  assert.equal(typeof pgMigration.pruneEvents,'function')
  assert.equal(typeof pg.previewPrune,'function')
  const app=postgres(new RetentionSession())
  assert.equal(typeof app.prune,'function')
  assert.equal(typeof app.retention,'function')
})

test('DDL de migration cria head.floor com check e inicialização (0,0) e valida floor na idempotência; evolution também valida floor em head',()=>{
  const migSql=okSync(()=>migration(source),'migration(source)')

  // 1. Tabela head declara floor bigint not null default 0 com check(floor>=0 e floor<=pos) e inicializa (0,0).
  const headMatch=migSql.match(/create\s+table\s+"k2_order\.created"\.head\s*\(([\s\S]*?)\)\s*;/i)
  assert(headMatch,'create table head ausente em migration')
  const headSql=headMatch[1]
  assert.match(headSql,/\bfloor\s+bigint\s+not\s+null\s+default\s+0\b/i,'head deve declarar coluna floor bigint not null default 0')
  assert.match(headSql,/\bcheck\s*\(/i,'head deve ter constraint check para floor')
  assert.match(headSql,/\bfloor\s*>=\s*0\b/i,'head deve validar floor >= 0')
  assert.match(headSql,/\bfloor\s*<=\s*pos\b/i,'head deve validar floor <= pos')
  assert.match(migSql,/insert\s+into\s+"k2_order\.created"\.head(?:\s*\([^)]*\))?\s+values\s*\(\s*0\s*,\s*0\s*\)\s*;/i,
    'head deve ser inicializada com (0,0)')

  // 2. Ramo de idempotência em migration exige presença da coluna floor em head (K2003).
  const idempMatch=migSql.match(/if\s+exists\s*\(\s*select\s+from\s+pg_namespace[\s\S]*?\breturn\s*;/i)
  assert(idempMatch,'ramo de idempotência ausente em migration')
  const idempSql=idempMatch[0]
  assert.match(idempSql,/\bpg_attribute\b/i,'idempotência de migration deve inspecionar pg_attribute para coluna floor')
  assert.match(idempSql,/'head'/,'idempotência de migration deve verificar tabela head')
  assert.match(idempSql,/'floor'/,'idempotência de migration deve verificar coluna floor')
  assert(idempSql.includes('K2003'))

  // 3. evolution também exige presença da coluna floor em head (K2003) antes da evolução.
  const evoSql=okSync(()=>evolution(source),'evolution(source)')
  const evoIntegrity=evoSql.split(/lock\s+table\s+"k2_order\.created"\.meta\s+in\s+exclusive\s+mode/i)[0]??''
  assert.match(evoIntegrity,/\bpg_attribute\b[\s\S]*'floor'|'floor'[\s\S]*\bpg_attribute\b/i,
    'evolution deve validar coluna floor via pg_attribute antes de evoluir')
  assert.match(evoIntegrity,/'head'[\s\S]*'floor'|'floor'[\s\S]*'head'/,
    'evolution deve vincular validação de floor à tabela head')
  assert(evoIntegrity.includes('K2003'),'evolution deve levantar K2003 se head.floor estiver ausente')
})

test('DDL de pruneEvents no modo seguro valida integridade, adquire locks em ordem segura, considera progress e consumers e atualiza floor com segurança',()=>{
  assert.equal(typeof pgMigration.pruneEvents,'function')
  const sql=okSync(()=>pgMigration.pruneEvents(source),'pruneEvents(source)')

  // 1. search_path seguro e validações 3F000 / K2003 (dono, 5 tabelas, coluna floor, assinatura em meta).
  assert.match(sql,/set\s+local\s+search_path\s*=\s*pg_catalog\s*,\s*pg_temp\s*;/i)
  assert(sql.includes('3F000'),'pruneEvents deve verificar schema instalado com 3F000')
  assert(sql.includes('K2003'),'pruneEvents deve verificar integridade e assinatura com K2003')
  assert.match(sql,/pg_get_userbyid\s*\([^)]*\)\s*=\s*current_user/i,'pruneEvents deve exigir dono do schema')
  for(const tbl of ['meta','head','events','progress','consumers']){
    assert(sql.includes(`'${tbl}'`),`pruneEvents deve verificar presença da tabela ${tbl}`)
  }
  assert.match(sql,/\bpg_attribute\b/i,'pruneEvents deve validar coluna floor em head via pg_attribute')
  assert.match(sql,/'floor'/,'pruneEvents deve validar existência da coluna floor')
  assert.match(sql,/select\s+signature\s+from\s+"k2_order\.created"\.meta\b/i)
  assert(sql.includes(hex(signature(source))),'pruneEvents deve comparar assinatura codificada em hex')

  // 2. Ordem segura dos locks: meta SHARE -> consumers SHARE -> head FOR UPDATE.
  const metaLock=sql.match(/lock\s+table\s+"k2_order\.created"\.meta\s+in\s+share\s+mode\s*;/i)
  const consumersLock=sql.match(/lock\s+table\s+"k2_order\.created"\.consumers\s+in\s+share\s+mode\s*;/i)
  const headForUpdate=sql.match(/select\s+[^;]*\bpos\b[^;]*\bfloor\b[^;]*from\s+"k2_order\.created"\.head\b[^;]*\bfor\s+update\b/i)
    ??sql.match(/select\s+[^;]*\bfloor\b[^;]*\bpos\b[^;]*from\s+"k2_order\.created"\.head\b[^;]*\bfor\s+update\b/i)
  assert(metaLock,'pruneEvents deve adquirir LOCK TABLE meta IN SHARE MODE')
  assert(consumersLock,'pruneEvents seguro deve adquirir LOCK TABLE consumers IN SHARE MODE')
  assert(headForUpdate,'pruneEvents deve travar head com SELECT pos, floor ... FOR UPDATE')
  assert(metaLock.index<consumersLock.index,'LOCK TABLE meta deve preceder LOCK TABLE consumers')
  assert(consumersLock.index<headForUpdate.index,'LOCK TABLE consumers deve preceder SELECT ... FROM head FOR UPDATE')

  // 3. Cálculo do limite seguro considera tanto progress quanto consumers (posição efetiva 0 sem linha em progress) e não apaga se não houver grupo.
  const afterHeadLock=sql.slice(headForUpdate.index)
  assert.match(afterHeadLock,/"k2_order\.created"\.progress\b/i,'modo seguro deve considerar posições de progress')
  assert.match(afterHeadLock,/"k2_order\.created"\.consumers\b/i,'modo seguro deve considerar grupos autorizados em consumers')
  assert.match(afterHeadLock,/\bcoalesce\s*\([^)]*,\s*0(?:::bigint)?\s*\)/i,
    'modo seguro deve tratar grupos em consumers sem linha em progress como posição 0')
  assert.match(afterHeadLock,/\bmin\s*\(/i,'modo seguro deve calcular o mínimo entre os grupos')
  assert.match(afterHeadLock,/\bis\s+null\b/i,'modo seguro deve tratar ausência total de grupos sem apagar eventos')

  // 4. Remove apenas events no intervalo (floor, target], atualiza head.floor e registra contagem local em k2.pruned.
  assert.match(afterHeadLock,/delete\s+from\s+"k2_order\.created"\.events\s+where\s+[^;]*\bpos\s*>[^;]*\band\b[^;]*\bpos\s*<=/i,
    'pruneEvents deve deletar de events com intervalo pos > ... and pos <= ...')
  assert.match(afterHeadLock,/update\s+"k2_order\.created"\.head\s+set\s+floor\s*=/i,
    'pruneEvents deve atualizar head.floor')
  assert.match(afterHeadLock,/set_config\s*\(\s*'k2\.pruned'\s*,[\s\S]*?,\s*true\s*\)/i,
    'pruneEvents deve registrar contagem local via set_config(\'k2.pruned\', ..., true)')

  // 5. Proibe operações destrutivas fora de events.
  assert.doesNotMatch(sql,/\bdrop\b|\btruncate\b/i)
  assert.doesNotMatch(sql,/delete\s+from\s+"k2_order\.created"\.(?:progress|consumers|meta|head)\b/i)
  assert.doesNotMatch(sql,/update\s+"k2_order\.created"\.(?:progress|consumers|meta|events)\b/i)
  assert.doesNotMatch(sql,/\bgrant\b|\brevoke\b|\balter\s+table\b|\bcreate\s+(?:table|schema|view|function|policy)\b/i)

  // 6. Owner especial não injeta SQL e getter mutável em source.table é lido uma única vez.
  const trickyOwner=onInsert('orders',event('order.created',"ops' $prune$; drop table orders; --",{id:'number',paid:'boolean'}))
  const ownerSql=okSync(()=>pgMigration.pruneEvents(trickyOwner),'pruneEvents com owner especial')
  assert(!ownerSql.includes('drop table orders'))
  assert(ownerSql.includes(hex(signature(trickyOwner))))

  let reads=0
  const snapSql=okSync(()=>pgMigration.pruneEvents({
    topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean'},
    get table(){return ++reads===1?'orders':'evil";--'}
  }),'pruneEvents com getter mutável')
  assert.equal(snapSql,sql)
})

test('DDL de pruneEvents no modo forçado dispensa limite de consumidores, respeita keep/before e previewPrune envolve em transação',()=>{
  assert.equal(typeof pgMigration.pruneEvents,'function')
  assert.equal(typeof pg.previewPrune,'function')

  const forceKeepSql=okSync(()=>pgMigration.pruneEvents(source,{force:true,keep:10}),'pruneEvents force keep')
  const forceBeforeSql=okSync(()=>pgMigration.pruneEvents(source,{force:true,before:'50'}),'pruneEvents force before')

  for(const [label,sql,marker] of [
    ['force keep:10',forceKeepSql,'10'],
    ['force before:"50"',forceBeforeSql,'50']
  ]){
    assert(sql.includes('3F000'),`${label}: deve validar 3F000`)
    assert(sql.includes('K2003'),`${label}: deve validar K2003`)
    const metaLock=sql.match(/lock\s+table\s+"k2_order\.created"\.meta\s+in\s+share\s+mode\s*;/i)
    const headForUpdate=sql.match(/select\s+[^;]*\bfrom\s+"k2_order\.created"\.head\b[^;]*\bfor\s+update\b/i)
    assert(metaLock,`${label}: deve adquirir LOCK TABLE meta IN SHARE MODE`)
    assert(headForUpdate,`${label}: deve travar head com FOR UPDATE`)
    assert(metaLock.index<headForUpdate.index,`${label}: meta lock deve preceder head FOR UPDATE`)

    const body=sql.slice(headForUpdate.index)
    assert.doesNotMatch(body,/\b(?:from|join)\s+"k2_order\.created"\.(?:progress|consumers)\b/i,
      `${label}: modo forçado não pode depender de safe_limit em progress/consumers`)
    assert(body.includes(marker),`${label}: deve aplicar limite ${marker}`)
    assert.match(body,/delete\s+from\s+"k2_order\.created"\.events\s+where\s+[^;]*\bpos\s*>[^;]*\band\b[^;]*\bpos\s*<=/i)
    assert.match(body,/update\s+"k2_order\.created"\.head\s+set\s+floor\s*=/i)
    assert.match(body,/set_config\s*\(\s*'k2\.pruned'\s*,[\s\S]*?,\s*true\s*\)/i)
    assert.doesNotMatch(sql,/\bdrop\b|\btruncate\b/i)
    assert.doesNotMatch(sql,/delete\s+from\s+"k2_order\.created"\.(?:progress|consumers|meta|head)\b/i)
  }

  // Modo seguro com keep/before continua respeitando progress e consumers além de aplicar o limite informado.
  const safeBounded=okSync(()=>pgMigration.pruneEvents(source,{keep:10,before:'50'}),'pruneEvents seguro com keep e before')
  assert.match(safeBounded,/"k2_order\.created"\.progress\b/i)
  assert.match(safeBounded,/"k2_order\.created"\.consumers\b/i)
  assert(safeBounded.includes('10'))
  assert(safeBounded.includes('50'))

  // previewPrune envolve pruneEvents em BEGIN;\n...\nCOMMIT;.
  const safeSql=okSync(()=>pgMigration.pruneEvents(source),'pruneEvents(source)')
  const previewSafe=okSync(()=>pg.previewPrune(source),'previewPrune(source)')
  assert(previewSafe.startsWith('BEGIN;\n')&&previewSafe.endsWith('\nCOMMIT;'))
  assert(previewSafe.includes(safeSql))

  const previewForced=okSync(()=>pg.previewPrune(source,{force:true,keep:10}),'previewPrune force')
  assert(previewForced.startsWith('BEGIN;\n')&&previewForced.endsWith('\nCOMMIT;'))
  assert(previewForced.includes(forceKeepSql))
})

test('pruneEvents, previewPrune e app.prune rejeitam fontes e opções inválidas sem executar SQL e aceitam inteiros, bigint e strings decimais',async()=>{
  assert.equal(typeof pgMigration.pruneEvents,'function')
  assert.equal(typeof pg.previewPrune,'function')
  const c=new RetentionSession({canReadMeta:true}),app=postgres(c)
  assert.equal(typeof app.prune,'function')

  // 1. Fontes inválidas / contrato público -> INVALID_SOURCE.
  for(const badSource of [
    publicOrder,
    {topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean'}},
    {...source},
    null,
    undefined
  ]){
    assert.throws(()=>pg.previewPrune(badSource),{code:'INVALID_SOURCE'})
    await assert.rejects(app.prune(badSource),{code:'INVALID_SOURCE'})
  }
  for(const badMigSource of [
    publicOrder,
    {...source,table:'orders;--'},
    {...source,topic:'bad";--'},
    {...source,owner:' '},
    {...source,fields:{}},
    null
  ]){
    assert.throws(()=>pgMigration.pruneEvents(badMigSource),
      e=>e.code==='INVALID_SOURCE'||/INVALID_SOURCE/.test(e.message))
  }

  // 2. Opções inválidas -> INVALID_PRUNE sem executar SQL.
  const badOptions=[
    {force:true},
    {force:true,keep:undefined,before:undefined},
    {force:'yes',keep:1},
    {force:1,keep:1},
    {keep:-1},
    {keep:-1n},
    {keep:1.5},
    {keep:NaN},
    {keep:Infinity},
    {keep:'-5'},
    {keep:'abc'},
    {keep:''},
    {keep:'9223372036854775808'},
    {keep:9223372036854775808n},
    {keep:null},
    {before:-1},
    {before:-1n},
    {before:1.5},
    {before:NaN},
    {before:'-1'},
    {before:'abc'},
    {before:'9223372036854775808'},
    {before:9223372036854775808n},
    {before:null},
    null,
    [],
    '10',
    10
  ]
  for(const opts of badOptions){
    assert.throws(()=>pgMigration.pruneEvents(source,opts),
      e=>e.code==='INVALID_PRUNE'||/INVALID_PRUNE/.test(e.message),
      `pruneEvents aceitou opção inválida: ${String(opts)}`)
    assert.throws(()=>pg.previewPrune(source,opts),{code:'INVALID_PRUNE'},
      `previewPrune aceitou opção inválida: ${String(opts)}`)
    await assert.rejects(app.prune(source,opts),{code:'INVALID_PRUNE'},
      `app.prune aceitou opção inválida: ${String(opts)}`)
  }
  assert.equal(c.log.length,0,'nenhuma query pode ser executada para source ou options inválidos')

  // 3. Opções válidas: 0, número inteiro, bigint e string decimal (inclusive limite int8 max).
  const validOptions=[
    undefined,
    {},
    {force:false},
    {keep:0},
    {keep:10},
    {keep:10n},
    {keep:'100'},
    {keep:'9223372036854775807'},
    {before:0},
    {before:50},
    {before:50n},
    {before:'100'},
    {before:9223372036854775807n},
    {keep:10,before:'100'},
    {force:true,keep:0},
    {force:true,keep:10n},
    {force:true,before:0},
    {force:true,before:'100'},
    {force:true,keep:'5',before:50n}
  ]
  for(const opts of validOptions){
    const sql=okSync(()=>pgMigration.pruneEvents(source,opts),`pruneEvents válido`)
    const prev=okSync(()=>pg.previewPrune(source,opts),`previewPrune válido`)
    assert(prev.includes(sql))
  }
})

test('app.prune executa BEGIN -> k2:prune -> k2:prune_result -> COMMIT, retorna métricas decimais, faz ROLLBACK e mapeia erros sem vazar detalhes',async()=>{
  assert.equal(typeof pgMigration.pruneEvents,'function')

  // 1. Caminho feliz padrão e com opções válidas (bigint / string).
  {
    const c=new RetentionSession({
      canReadMeta:true,
      pruneResult:{deleted:'4',floor:'4',latest:'10',retained:'6'}
    })
    const app=postgres(c)
    assert.equal(typeof app.prune,'function')

    const res=await okRun(app.prune(source),'app.prune(source)')
    assert.deepEqual(res,{deleted:'4',floor:'4',latest:'10',retained:'6'})
    assert.deepEqual(c.log,['BEGIN','prune','prune_result','COMMIT'])

    const pruneQuery=c.sqlLog.find(e=>e.op==='prune')
    assert(pruneQuery&&pruneQuery.sql.includes(pgMigration.pruneEvents(source)))
    const resQuery=c.sqlLog.find(e=>e.op==='prune_result')
    assert(resQuery,'query k2:prune_result ausente')
    assert.match(resQuery.sql,/k2\.pruned/i,'k2:prune_result deve ler k2.pruned')
    assert.match(resQuery.sql,/"k2_order\.created"\.head\b/i,'k2:prune_result deve consultar head')
  }

  {
    const c=new RetentionSession({
      canReadMeta:true,
      pruneResult:{deleted:'5',floor:'5',latest:'5',retained:'0'}
    })
    const res=await okRun(postgres(c).prune(source,{force:true,keep:0n}),'app.prune force keep:0n')
    assert.deepEqual(res,{deleted:'5',floor:'5',latest:'5',retained:'0'})
    assert.deepEqual(c.log,['BEGIN','prune','prune_result','COMMIT'])
  }

  // 2. Erros fazem ROLLBACK e mapeiam códigos sem vazar PRIVATE_SECRET_DETAIL.
  const noLeak=expected=>err=>err.code===expected
    &&!String(err.message).includes('PRIVATE_SECRET_DETAIL')
    &&!JSON.stringify(err).includes('PRIVATE_SECRET_DETAIL')

  const cases=[
    ['prune','K2003','CONTRACT_MISMATCH'],
    ['prune','42501','PERMISSION_DENIED'],
    ['prune','3F000','NOT_INSTALLED'],
    ['prune','XX000','PRUNE_FAILED'],
    ['prune_result','42501','PERMISSION_DENIED'],
    ['prune_result','XX000','PRUNE_FAILED'],
    ['COMMIT','08006','PRUNE_UNKNOWN']
  ]
  for(const [failOp,pgCode,expected] of cases){
    const c=new RetentionSession({canReadMeta:true})
    c.fail=failOp
    c.code=pgCode
    await assert.rejects(postgres(c).prune(source),noLeak(expected),
      `erro ${pgCode} em ${failOp} deve mapear para ${expected} sem vazar detalhes`)
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    if(failOp!=='COMMIT')assert(!c.log.includes('COMMIT'))
  }

  // 3. Falha no ROLLBACK invalida a sessão para chamadas seguintes.
  const broken=new RetentionSession({canReadMeta:true})
  broken.fail='prune'
  broken.code='XX000'
  broken.failRollback=true
  const brokenApp=postgres(broken)
  await assert.rejects(brokenApp.prune(source),{code:'PRUNE_FAILED'})
  broken.fail=null
  broken.failRollback=false
  await assert.rejects(brokenApp.prune(source),{code:'SESSION_LOST'})
})

test('app.retention consulta métricas globais sem k2:access, métricas por grupo com k2:access e expired correto, e valida entradas e erros',async()=>{
  // 1. Sem group (contrato público): k2:meta via contract (nunca meta), sem k2:access, retorna {floor, latest, retained}.
  {
    const c=new RetentionSession({floor:5,latest:12,canReadMeta:false})
    const app=postgres(c)
    assert.equal(typeof app.retention,'function')
    const res=await okRun(app.retention(publicOrder),'retention global com contrato público')
    assert.deepEqual(res,{floor:'5',latest:'12',retained:'7'})
    assert.deepEqual(c.log,['meta','retention'])
    assert(!c.log.includes('access'),'retention sem group não deve chamar k2:access')
    const metaSql=c.sqlLog.find(e=>e.op==='meta').sql
    assert.match(metaSql,/"k2_order\.created"\.contract\b/i)
    assert.doesNotMatch(metaSql,/"k2_order\.created"\.meta\b/i)
    assert.doesNotMatch(metaSql,/\borders\b/i)
  }

  // 2. Com group em dia (position >= floor): expired === '0'; com group atrasado (position < floor): expired === floor - position.
  {
    const c=new RetentionSession({
      floor:5,
      latest:12,
      offsets:new Map([['inventory',8],['exact',5],['billing',2]]),
      allowedGroups:['inventory','exact','billing','fresh'],
      canReadMeta:false
    })
    const app=postgres(c)

    assert.deepEqual(await okRun(app.retention(publicOrder,'inventory'),'retention em dia'),
      {floor:'5',latest:'12',retained:'7',position:'8',expired:'0'})
    assert.deepEqual(c.log,['meta','access','retention'])

    c.log.length=0
    assert.deepEqual(await okRun(app.retention(publicOrder,'exact'),'retention igual ao floor'),
      {floor:'5',latest:'12',retained:'7',position:'5',expired:'0'})

    assert.deepEqual(await okRun(app.retention(publicOrder,'billing'),'retention atrasado'),
      {floor:'5',latest:'12',retained:'7',position:'2',expired:'3'})

    assert.deepEqual(await okRun(app.retention(publicOrder,'fresh'),'retention grupo sem progress'),
      {floor:'5',latest:'12',retained:'7',position:'0',expired:'5'})
  }

  // 3. Comparação com inteiros > 9 (evita bug de string) e BigInt > MAX_SAFE_INTEGER.
  {
    const c=new RetentionSession({
      floor:10n,
      latest:15n,
      offsets:new Map([['billing',9n]]),
      allowedGroups:['billing']
    })
    assert.deepEqual(await okRun(postgres(c).retention(publicOrder,'billing'),'retention 9 < 10'),
      {floor:'10',latest:'15',retained:'5',position:'9',expired:'1'})
  }
  {
    const c=new RetentionSession({
      floor:9007199254740995n,
      latest:9007199254741000n,
      offsets:new Map([['billing',9007199254740992n]]),
      allowedGroups:['billing']
    })
    assert.deepEqual(await okRun(postgres(c).retention(publicOrder,'billing'),'retention BigInt'),
      {floor:'9007199254740995',latest:'9007199254741000',retained:'5',position:'9007199254740992',expired:'3'})
  }

  // 4. Acesso negado em k2:access falha com PERMISSION_DENIED antes de k2:retention.
  for(const deniedRows of [null,[{ok:false}],[]]){
    const c=new RetentionSession({floor:5,latest:12,allowedGroups:['inventory']})
    c.accessRows=deniedRows
    await assert.rejects(postgres(c).retention(publicOrder,'billing'),{code:'PERMISSION_DENIED'})
    assert.deepEqual(c.log,['meta','access'])
    assert(!c.log.includes('retention'))
  }

  // 5. Grupo inválido -> INVALID_GROUP; contrato inválido -> INVALID_SOURCE (sem SQL).
  {
    const c=new RetentionSession()
    const app=postgres(c)
    for(const badGroup of ['',' ','.bad','-bad','bad group',"bad';--",'g'.repeat(97),null,123]){
      await assert.rejects(app.retention(publicOrder,badGroup),{code:'INVALID_GROUP'},
        `retention aceitou group inválido: ${String(badGroup)}`)
    }
    await assert.rejects(app.retention(null),{code:'INVALID_SOURCE'})
    assert.equal(c.log.length,0,'nenhuma query deve rodar para group ou contrato inválidos')
  }

  // 6. Erro 42501 e 3F000 mapeiam sem vazar detalhes.
  {
    const c=new RetentionSession({allowedGroups:['billing']})
    c.fail='retention';c.code='42501'
    await assert.rejects(postgres(c).retention(publicOrder,'billing'),
      err=>err.code==='PERMISSION_DENIED'&&!String(err.message).includes('PRIVATE_SECRET_DETAIL'))
  }
  {
    const c=new RetentionSession()
    c.fail='meta';c.code='3F000'
    await assert.rejects(postgres(c).retention(publicOrder),{code:'NOT_INSTALLED'})
  }
})

test('consume e listen leem head.floor via left join lateral e falham fechado com RETENTION_GAP quando atrasados (com eventos restantes ou events vazia)',async()=>{
  const scenarios=[
    ['com eventos restantes (pos 6 e 7)',[{pos:6,payload:ok},{pos:7,payload:ok}],2n,5n],
    ['com events completamente vazia',[],2n,5n],
    ['com posição 0 e floor 1 (events vazia)',[],0n,1n],
    ['com posição 9 e floor 10 (evita comparação lexicográfica)',[{pos:11,payload:ok}],9n,10n]
  ]

  for(const [label,events,position,floor] of scenarios){
    for(const mode of ['consume','listen']){
      const c=new RetentionSession({
        events,
        floor,
        latest:events.length?events.at(-1).pos:floor,
        offsets:new Map([['billing',position]]),
        allowedGroups:['billing']
      })
      const app=postgres(c)
      let called=false
      const task=mode==='consume'
        ?app.consume(publicOrder,'billing',()=>{called=true})
        :app.listen(publicOrder,'billing',()=>{called=true})
      await assert.rejects(task,{
        code:'RETENTION_GAP',
        topic:'order.created',
        group:'billing',
        position:String(position),
        floor:String(floor)
      },`${mode} (${label}) deve falhar fechado com RETENTION_GAP`)

      assert.equal(called,false,`${mode} (${label}) não pode chamar handler`)
      assert.equal(c.offsets.get('billing'),position,`${mode} (${label}) não pode avançar cursor`)
      assert(!c.log.includes('ack'),`${mode} (${label}) não pode executar ack`)
      assert(c.log.includes('unlock'),`${mode} (${label}) deve liberar advisory lock`)
      if(mode==='listen'){
        assert.equal(c.listenerCount('notification'),0)
        assert(c.log.includes('unlisten'),`listen (${label}) deve executar unlisten`)
      }

      const readEntry=c.sqlLog.find(e=>e.op==='read')
      assert(readEntry,'query k2:read ausente')
      assert.match(readEntry.sql,/"k2_order\.created"\.head\b/i,'k2:read deve ler floor de head')
      assert.match(readEntry.sql,/\bleft\s+join\s+lateral\b/i,'k2:read deve usar left join lateral')
      assert.match(readEntry.sql,/"k2_order\.created"\.events\b/i,'k2:read deve ler events no lateral join')
      assert.match(readEntry.sql,/\bfloor\b/i,'k2:read deve projetar floor')
    }
  }
})

test('consume e listen operam normalmente quando position === floor (events vazia e novo evento) e preservam CURSOR_GAP com floor 0',async()=>{
  // 1. position === floor (5 === 5) com events vazia: consume retorna false sem erro; quando chega evento 6, lê e confirma 6.
  {
    const c=new RetentionSession({
      events:[],
      floor:5,
      latest:5,
      offsets:new Map([['billing',5]]),
      allowedGroups:['billing']
    })
    const app=postgres(c)
    let called=false
    assert.equal(await okRun(app.consume(publicOrder,'billing',()=>{called=true}),'consume em dia com events vazia'),false)
    assert.equal(called,false)
    assert.equal(c.offsets.get('billing'),5n)
    assert(!c.log.includes('ack'))

    c.events.push({pos:6n,payload:ok})
    c.latest=6n
    const seen=[]
    assert.equal(await okRun(app.consume(publicOrder,'billing',(data,id)=>{seen.push({id,data})}),'consume evento 6'),true)
    assert.deepEqual(seen,[{id:'6',data:ok}])
    assert.equal(c.offsets.get('billing'),6n)
  }

  // 2. listen com position === floor (5 === 5): inicia ocioso com events vazia, recebe evento 6 via notificação e confirma 6.
  {
    const seen=[]
    const stop=new AbortController()
    const c=new RetentionSession({
      events:[],
      floor:5,
      latest:5,
      offsets:new Map([['billing',5]]),
      allowedGroups:['billing'],
      onRead(count,session){
        if(count===1){
          setTimeout(()=>{
            session.events.push({pos:6n,payload:ok})
            session.latest=6n
            session.emit('notification',{channel:'k2_order.created'})
          },5)
        }
      }
    })
    await okRun(postgres(c).listen(publicOrder,'billing',(data,id)=>{
      seen.push({id,data})
      stop.abort()
    },{signal:stop.signal}),'listen em dia aguardando evento 6')
    assert.deepEqual(seen,[{id:'6',data:ok}])
    assert.equal(c.offsets.get('billing'),6n)
    assert(c.log.includes('unlisten'))
    assert(c.log.includes('unlock'))
  }

  // 3. CURSOR_GAP preservado quando floor = 0, position = 0 e primeiro evento tem id = '2' (não confundido com RETENTION_GAP).
  for(const mode of ['consume','listen']){
    const c=new RetentionSession({
      events:[{pos:2,payload:ok}],
      floor:0,
      latest:2,
      offsets:new Map([['billing',0]]),
      allowedGroups:['billing']
    })
    let called=false
    const task=mode==='consume'
      ?postgres(c).consume(publicOrder,'billing',()=>{called=true})
      :postgres(c).listen(publicOrder,'billing',()=>{called=true})
    await assert.rejects(task,{code:'CURSOR_GAP',eventId:'2'},
      `${mode} deve disparar CURSOR_GAP e não RETENTION_GAP quando floor === 0 e primeiro evento é 2`)
    assert.equal(called,false)
    assert.equal(c.offsets.get('billing'),0n)
    assert(!c.log.includes('ack'))
  }
})

test('listen detecta RETENTION_GAP após acordar de repouso quando expurgo forçado avança floor além da posição do grupo',async()=>{
  const seen=[]
  const c=new RetentionSession({
    events:[{pos:1,payload:ok},{pos:2,payload:ok}],
    floor:0,
    latest:2,
    offsets:new Map([['billing',0]]),
    allowedGroups:['billing'],
    onRead(count,session){
      if(count===1){
        // Após entregar 1 e 2 e entrar em repouso, ocorre prune forçado até pos 5 deixando events vazia.
        setTimeout(()=>{
          session.events=[]
          session.floor=5n
          session.latest=5n
          session.emit('notification',{channel:'k2_order.created'})
        },10)
      }
    }
  })

  await assert.rejects(postgres(c).listen(publicOrder,'billing',(_,id)=>{
    seen.push(id)
  }),{
    code:'RETENTION_GAP',
    topic:'order.created',
    group:'billing',
    position:'2',
    floor:'5'
  })

  assert.deepEqual(seen,['1','2'])
  assert.equal(c.offsets.get('billing'),2n)
  assert.equal(c.listenerCount('notification'),0)
  assert(c.log.includes('unlisten'))
  assert(c.log.includes('unlock'))
})
