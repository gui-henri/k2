import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {event,onInsert,postgres}=pg
const {signature}=pgMigration

const publicV1=event('order.created','sales',{id:'number',paid:'boolean'})
const publicV2=event('order.created','sales',{id:'number',paid:'boolean',currency:'string'})
const sourceV1=onInsert('orders',publicV1)
const sourceV2=onInsert('orders',publicV2)

const legacyItem={id:1,paid:true}
const evolvedItem={id:2,paid:true,currency:'BRL'}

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

function namesTeam(issue,team){
  return issue?.team===team||(Array.isArray(issue?.teams)&&issue.teams.includes(team))
}

class EvolutionSession extends EventEmitter {
  constructor({items=[legacyItem,evolvedItem],sig=signature(sourceV2),allowedGroups=['inventory','billing','audit'],offsets=new Map(),canReadMeta=false}={}){
    super()
    this.items=items
    this.signature=sig
    this.allowedGroups=new Set(allowedGroups)
    this.offsets=new Map(offsets)
    this.canReadMeta=canReadMeta
    this.log=[]
    this.sqlLog=[]
    this.fail=null
    this.code=null
    this.failMessage='PRIVATE_SECRET_DETAIL'
    this.failRollback=false
  }
  async query(sql,args=[]){
    const tag=sql.match(/\/\* k2:(\w+) \*\//)?.[1]
    const op=tag??(sql==='BEGIN'||sql==='COMMIT'||sql==='ROLLBACK'?sql:sql)
    this.log.push(op)
    this.sqlLog.push({op,sql,args})
    if(op==='ROLLBACK'&&this.failRollback)throw Object.assign(Error(this.failMessage),{code:'08006'})
    if(this.fail===op)throw Object.assign(Error(this.failMessage),{code:this.code})
    let rows=[]
    const g=args[0]
    const pos=this.offsets.get(g)??0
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
    if(op==='access')rows=[{ok:this.allowedGroups.has(g)}]
    if(op==='lock')rows=[{ok:true}]
    if(op==='unlock')rows=[{ok:true}]
    if(op==='register'&&!this.offsets.has(g))this.offsets.set(g,0)
    if(op==='status'){
      rows=[{position:String(pos),latest:String(this.items.length),pending:String(this.items.length-pos)}]
    }
    if(op==='read'){
      const start=Number(args[0])
      rows=this.items.slice(start,start+args[1]).map((payload,i)=>({id:String(i+start+1),payload}))
    }
    if(op==='ack'&&this.allowedGroups.has(g)&&String(pos)===args[1]){
      this.offsets.set(g,Number(args[2]))
      rows=[{pos:args[2]}]
    }
    return {rows}
  }
}

test('exports esperados de evolução existem em pg-migration.mts e postgres.mts',()=>{
  assert.equal(typeof pgMigration.evolution,'function')
  assert.equal(typeof pg.previewEvolve,'function')
  assert.equal(typeof pg.checkEvolution,'function')
  const app=postgres(new EvolutionSession())
  assert.equal(typeof app.evolve,'function')
})

test('DDL de evolution valida tabela, colunas NOT NULL, schema, integridade, compatibilidade aditiva via jsonb_array_elements e atualiza capture e meta com segurança',()=>{
  assert.equal(typeof pgMigration.evolution,'function')
  assert.equal(typeof pg.previewEvolve,'function')
  const sql=okSync(()=>pgMigration.evolution(sourceV2),'evolution(sourceV2)')

  // 1. Valida tabela (K2001), colunas NOT NULL (K2002), schema instalado (3F000), integridade/dono (K2003) e compatibilidade aditiva (K2005 / BREAKING_CHANGE).
  assert.match(sql,/to_regclass\s*\(\s*'public\."orders"'\s*\)/i)
  assert.match(sql,/relkind\s*=\s*'r'/i)
  assert.match(sql,/relpersistence\s*=\s*'p'/i)
  assert.match(sql,/not\s+relispartition/i)
  assert.match(sql,/attnotnull/i)
  for(const code of ['K2001','K2002','3F000','K2003','K2005']){
    assert(sql.includes(code),`DDL de evolution deve conter código ${code}`)
  }
  assert(sql.includes('BREAKING_CHANGE'),'DDL de evolution deve sinalizar BREAKING_CHANGE em K2005')
  assert.match(sql,/pg_get_userbyid\s*\([^)]*\)\s*=\s*current_user/i)

  // 2. Serializa evolução concorrente com lock exclusivo em meta.
  assert.match(sql,/lock\s+table\s+"k2_order\.created"\.meta\s+in\s+exclusive\s+mode\s*;/i)

  // 3. Compara campos existentes exatamente via jsonb_array_elements (nunca apenas @> sobre array de campos JSONB).
  assert.match(sql,/\bjsonb_array_elements\s*\(/i)
  const containsUses=[...sql.matchAll(/[^\n;]*@>[^\n;]*/g)].map(m=>m[0])
  for(const use of containsUses){
    assert.match(use,/\b(?:proconfig|reloptions)\b/i,
      `operador @> não deve ser usado para comparar campos da assinatura JSONB: ${use}`)
  }

  // Campos chamados "string"/"number"/"boolean" são aceitos e continuam usando jsonb_array_elements.
  const tricky=onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean',string:'string',number:'number',boolean:'boolean'}))
  const trickySql=okSync(()=>pgMigration.evolution(tricky),'evolution com nomes de campo iguais a tipos')
  assert.match(trickySql,/\bjsonb_array_elements\s*\(/i)
  assert.match(trickySql,/NEW\."string"/i)

  // 4. Atualiza capture() com create or replace function SECURITY DEFINER set search_path = pg_catalog (sem pg_temp) e reafirma REVOKE EXECUTE FROM PUBLIC.
  const fnMatch=sql.match(/create\s+or\s+replace\s+function\s+"k2_order\.created"\.capture\(\)[\s\S]*?as\s+(\$[a-z0-9_]*\$)[\s\S]*?\1\s*;/i)
  assert(fnMatch,'create or replace function capture() ausente no DDL de evolution')
  const fnSql=fnMatch[0]
  assert.match(fnSql,/\bsecurity\s+definer\b/i)
  assert.match(fnSql,/\bset\s+search_path\s*=\s*pg_catalog\b/i)
  assert.doesNotMatch(fnSql,/\bset\s+search_path\s*=\s*pg_catalog\s*,/i,'search_path de capture() deve conter apenas pg_catalog')
  assert.doesNotMatch(fnSql,/\bpg_temp\b/i,'capture() SECURITY DEFINER não pode incluir pg_temp')
  assert.deepEqual((fnSql.match(/new\."[^"]+"/gi)??[]).map(x=>x.toLowerCase()).sort(),
    ['new."currency"','new."id"','new."paid"'])
  assert.doesNotMatch(fnSql,/to_jsonb\(new\)|row_to_json\(new\)/i)
  assert.match(sql,/revoke\s+execute\s+on\s+function\s+"k2_order\.created"\.capture\(\)\s+from\s+public\s*;/i)

  // 5. Atualiza meta via update set signature = expected sem DROP, TRUNCATE, DELETE ou alterações em progress/consumers/grants.
  assert.match(sql,/update\s+"k2_order\.created"\.meta\s+set\s+signature\s*=\s*expected\s*;/i)
  assert.doesNotMatch(sql,/\bdrop\b|\btruncate\b|\bdelete\b/i)
  assert.doesNotMatch(sql,/\bgrant\b|\balter\s+table\b|\bcreate\s+table\b|\bcreate\s+schema\b|\bcreate\s+view\b|\bcreate\s+policy\b/i)
  const outsideCapture=sql.replace(fnSql,'')
  assert.doesNotMatch(outsideCapture,/\b(?:insert\s+into|update)\s+"k2_order\.created"\.(?:progress|consumers|events|head)\b/i)

  // 6. previewEvolve envolve em BEGIN;\n...\nCOMMIT; e owner não injeta SQL.
  const previewSql=okSync(()=>pg.previewEvolve(sourceV2),'previewEvolve(sourceV2)')
  assert(previewSql.startsWith('BEGIN;\n')&&previewSql.endsWith('\nCOMMIT;'))
  assert(previewSql.includes(sql))

  const owner="equipe' $evolve$; drop table users; --"
  const trickyOwner=onInsert('orders',event('order.created',owner,{id:'number',paid:'boolean',currency:'string'}))
  const ownerSql=okSync(()=>pgMigration.evolution(trickyOwner),'evolution com owner especial')
  assert(!ownerSql.includes('drop table users'))
  assert(ownerSql.includes(hex(signature(trickyOwner))))

  // Getter mutável em source.table é lido uma única vez (snapshot).
  let reads=0
  const snapSql=okSync(()=>pgMigration.evolution({
    topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean',currency:'string'},
    get table(){return ++reads===1?'orders':'evil";--'}
  }),'evolution com getter mutável')
  assert.equal(snapSql,sql)
})

test('evolution, previewEvolve e app.evolve rejeitam contrato público e fontes inválidas com INVALID_SOURCE sem executar SQL',async()=>{
  assert.equal(typeof pgMigration.evolution,'function')
  assert.equal(typeof pg.previewEvolve,'function')
  const c=new EvolutionSession({canReadMeta:true}),app=postgres(c)
  assert.equal(typeof app.evolve,'function')

  for(const bad of [
    publicV2,
    {topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean',currency:'string'}},
    {...sourceV2},
    null,
    undefined
  ]){
    assert.throws(()=>pg.previewEvolve(bad),{code:'INVALID_SOURCE'})
    await assert.rejects(app.evolve(bad),{code:'INVALID_SOURCE'})
  }

  for(const badMigrationSource of [
    publicV2,
    {...sourceV2,table:'orders;--'},
    {...sourceV2,table:'public.orders'},
    {...sourceV2,topic:'bad";--'},
    {...sourceV2,owner:' '},
    {...sourceV2,fields:{}},
    {...sourceV2,fields:{id:'date'}},
    {...sourceV2,fields:Object.fromEntries(Array.from({length:51},(_,i)=>['f'+i,'number']))},
    null
  ]){
    assert.throws(()=>pgMigration.evolution(badMigrationSource),
      e=>e.code==='INVALID_SOURCE'||/INVALID_SOURCE/.test(e.message))
  }

  assert.equal(c.log.length,0,'nenhuma query pode ser executada para fonte inválida')
})

test('app.evolve executa em transação BEGIN -> /* k2:evolve */ -> COMMIT, faz ROLLBACK em erros e mapeia todos os códigos sem vazar detalhes',async()=>{
  assert.equal(typeof pgMigration.evolution,'function')
  const okSession=new EvolutionSession({canReadMeta:true}),okApp=postgres(okSession)
  assert.equal(typeof okApp.evolve,'function')

  await okRun(okApp.evolve(sourceV2),'app.evolve(sourceV2)')
  assert.deepEqual(okSession.log,['BEGIN','evolve','COMMIT'])
  const evolveQuery=okSession.sqlLog.find(entry=>entry.op==='evolve')
  assert(evolveQuery,'query k2:evolve ausente')
  assert(evolveQuery.sql.includes('/* k2:evolve */'))
  assert(evolveQuery.sql.includes(pgMigration.evolution(sourceV2)))

  const noLeak=expected=>err=>err.code===expected
    &&!String(err.message).includes('PRIVATE_SECRET_DETAIL')
    &&!JSON.stringify(err).includes('PRIVATE_SECRET_DETAIL')

  const cases=[
    ['evolve','K2001','INVALID_TABLE'],
    ['evolve','K2002','INVALID_COLUMNS'],
    ['evolve','K2003','CONTRACT_MISMATCH'],
    ['evolve','K2005','BREAKING_CHANGE'],
    ['evolve','42501','PERMISSION_DENIED'],
    ['evolve','3F000','NOT_INSTALLED'],
    ['evolve','XX000','EVOLVE_FAILED'],
    ['COMMIT','08006','EVOLVE_UNKNOWN']
  ]
  for(const [failOp,pgCode,expected] of cases){
    const c=new EvolutionSession({canReadMeta:true})
    c.fail=failOp
    c.code=pgCode
    await assert.rejects(postgres(c).evolve(sourceV2),noLeak(expected),
      `erro ${pgCode} em ${failOp} deve mapear para ${expected} sem vazar detalhes`)
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    if(failOp!=='COMMIT')assert(!c.log.includes('COMMIT'))
  }

  // Falha no ROLLBACK invalida a sessão para usos posteriores.
  const broken=new EvolutionSession({canReadMeta:true})
  broken.fail='evolve'
  broken.code='K2005'
  broken.failRollback=true
  const brokenApp=postgres(broken)
  await assert.rejects(brokenApp.evolve(sourceV2),{code:'BREAKING_CHANGE'})
  broken.fail=null
  broken.failRollback=false
  await assert.rejects(brokenApp.evolve(sourceV2),{code:'SESSION_LOST'})
})

test('produtor v2 + consumidor v1 público: status, consume e listen passam e projetam exatamente {id, paid} em eventos v1 e v2',async()=>{
  const c=new EvolutionSession({
    items:[legacyItem,evolvedItem],
    sig:signature(sourceV2),
    allowedGroups:['inventory','audit']
  })
  const app=postgres(c)

  assert.deepEqual(
    await okRun(app.status(publicV1,'inventory'),'status v1 contra produtor v2'),
    {position:'0',latest:'2',pending:'2'}
  )

  const consumed=[]
  assert.equal(await okRun(app.consume(publicV1,'inventory',(data,id)=>{
    assert.deepEqual(Object.keys(data).sort(),['id','paid'])
    assert.equal('currency' in data,false)
    consumed.push({id,data})
  }),'consume v1 evento legado'),true)
  assert.equal(await okRun(app.consume(publicV1,'inventory',(data,id)=>{
    assert.deepEqual(Object.keys(data).sort(),['id','paid'])
    assert.equal('currency' in data,false)
    consumed.push({id,data})
  }),'consume v1 evento evoluído'),true)
  assert.deepEqual(consumed,[
    {id:'1',data:{id:1,paid:true}},
    {id:'2',data:{id:2,paid:true}}
  ])
  assert.equal(c.offsets.get('inventory'),2)

  // listen com consumidor v1 também projeta estritamente ambos os eventos (v1 legado e v2 evoluído).
  const listened=[]
  const stop=new AbortController()
  await okRun(app.listen(publicV1,'audit',(data,id)=>{
    assert.deepEqual(Object.keys(data).sort(),['id','paid'])
    assert.equal('currency' in data,false)
    listened.push({id,data})
    if(id==='2')stop.abort()
  },{signal:stop.signal}),'listen v1 contra produtor v2')
  assert.deepEqual(listened,[
    {id:'1',data:{id:1,paid:true}},
    {id:'2',data:{id:2,paid:true}}
  ])
  assert.equal(c.offsets.get('audit'),2)

  // Todas as consultas k2:meta do consumidor público usaram a view contract, nunca meta.
  const metaQueries=c.sqlLog.filter(entry=>entry.op==='meta')
  assert.equal(metaQueries.length,4)
  for(const {sql} of metaQueries){
    assert.match(sql,/"k2_order\.created"\.contract\b/i)
    assert.doesNotMatch(sql,/"k2_order\.created"\.meta\b/i)
  }
})

test('consumidor v2 contra produtor v1 falha em confirmSource com CONTRACT_MISMATCH antes de access, lock ou register',async()=>{
  for(const mode of ['status','consume','listen']){
    const c=new EvolutionSession({items:[legacyItem],sig:signature(sourceV1),allowedGroups:['billing']})
    const app=postgres(c)
    let called=false
    const task=mode==='status'
      ?app.status(publicV2,'billing')
      :mode==='consume'
        ?app.consume(publicV2,'billing',()=>{called=true})
        :app.listen(publicV2,'billing',()=>{called=true})
    await assert.rejects(task,{code:'CONTRACT_MISMATCH'},`${mode} v2 contra produtor v1 deve falhar com CONTRACT_MISMATCH`)
    assert.equal(called,false)
    assert.deepEqual(c.log,['meta'])
    assert(!c.log.includes('access'))
    assert(!c.log.includes('lock'))
    assert(!c.log.includes('register'))
    assert(!c.log.includes('ack'))
  }
})

test('consumidor v2 contra produtor v2 falha fechado no evento legado v1 (pos 1) sem avançar cursor, mas grupo na pos 1 lê evento v2 (pos 2)',async()=>{
  // Grupo novo na pos 0 falha fechado na pos 1 (tanto em consume quanto em listen).
  for(const mode of ['consume','listen']){
    const c=new EvolutionSession({
      items:[legacyItem,evolvedItem],
      sig:signature(sourceV2),
      allowedGroups:['billing']
    })
    let called=false
    const task=mode==='consume'
      ?postgres(c).consume(publicV2,'billing',()=>{called=true})
      :postgres(c).listen(publicV2,'billing',()=>{called=true})
    await assert.rejects(task,{code:'INVALID_PAYLOAD',eventId:'1'},
      `${mode} v2 deve falhar fechado na posição 1 sem currency`)
    assert.equal(called,false)
    assert.equal(c.offsets.get('billing'),0)
    assert(!c.log.includes('ack'))
    if(mode==='listen'){
      assert(c.log.includes('unlisten'))
      assert(c.log.includes('unlock'))
    }
  }

  // Grupo já na posição 1 lê a posição 2 (evento v2) com payload completo em consume e listen.
  {
    const c=new EvolutionSession({
      items:[legacyItem,evolvedItem],
      sig:signature(sourceV2),
      allowedGroups:['billing'],
      offsets:new Map([['billing',1]])
    })
    const seen=[]
    assert.equal(await okRun(postgres(c).consume(publicV2,'billing',(data,id)=>{
      seen.push({id,data})
    }),'consume v2 a partir da posição 1'),true)
    assert.deepEqual(seen,[{id:'2',data:{id:2,paid:true,currency:'BRL'}}])
    assert.equal(c.offsets.get('billing'),2)
  }

  {
    const c=new EvolutionSession({
      items:[legacyItem,evolvedItem],
      sig:signature(sourceV2),
      allowedGroups:['billing'],
      offsets:new Map([['billing',1]])
    })
    const seen=[]
    const stop=new AbortController()
    await okRun(postgres(c).listen(publicV2,'billing',(data,id)=>{
      seen.push({id,data})
      stop.abort()
    },{signal:stop.signal}),'listen v2 a partir da posição 1')
    assert.deepEqual(seen,[{id:'2',data:{id:2,paid:true,currency:'BRL'}}])
    assert.equal(c.offsets.get('billing'),2)
  }
})

test('campo não declarado no produtor ou campo do produtor com tipo corrompido falha com INVALID_PAYLOAD mesmo para consumidor v1 sem avançar cursor',async()=>{
  const badPayloads=[
    ['campo não declarado no contrato do produtor',{id:1,paid:true,secret:'private'}],
    ['campo do produtor com tipo corrompido (número em string)',{id:1,paid:true,currency:123}],
    ['campo do produtor nulo',{id:1,paid:true,currency:null}]
  ]

  for(const [label,payload] of badPayloads){
    for(const mode of ['consume','listen']){
      const c=new EvolutionSession({
        items:[payload],
        sig:signature(sourceV2),
        allowedGroups:['inventory']
      })
      let called=false
      const task=mode==='consume'
        ?postgres(c).consume(publicV1,'inventory',()=>{called=true})
        :postgres(c).listen(publicV1,'inventory',()=>{called=true})
      await assert.rejects(task,{code:'INVALID_PAYLOAD',eventId:'1'},
        `${mode} v1 deve rejeitar ${label}`)
      assert.equal(called,false)
      assert.equal(c.offsets.get('inventory'),0)
      assert(!c.log.includes('ack'))
    }
  }
})

test('tipo divergente, owner divergente ou topic divergente continuam falhando com CONTRACT_MISMATCH antes de access/lock/register',async()=>{
  const mismatched=[
    ['tipo divergente',event('order.created','sales',{id:'number',paid:'string'})],
    ['owner divergente',event('order.created','other',{id:'number',paid:'boolean'})],
    ['topic divergente',event('order.other','sales',{id:'number',paid:'boolean'})]
  ]

  for(const [label,badContract] of mismatched){
    for(const mode of ['status','consume','listen']){
      const c=new EvolutionSession({items:[evolvedItem],sig:signature(sourceV2),allowedGroups:['inventory']})
      const app=postgres(c)
      let called=false
      const task=mode==='status'
        ?app.status(badContract,'inventory')
        :mode==='consume'
          ?app.consume(badContract,'inventory',()=>{called=true})
          :app.listen(badContract,'inventory',()=>{called=true})
      await assert.rejects(task,{code:'CONTRACT_MISMATCH'},`${mode} com ${label} deve falhar com CONTRACT_MISMATCH`)
      assert.equal(called,false)
      assert.deepEqual(c.log,['meta'])
      assert(!c.log.includes('access'))
      assert(!c.log.includes('lock'))
      assert(!c.log.includes('register'))
    }
  }
})

test('checkEvolution aprova adição pura com consumidor v1 e emite warning DEPLOY_ORDER para consumidor v2 antecipado',()=>{
  assert.equal(typeof pg.checkEvolution,'function')

  // Adição pura (v1 -> v2) com consumidor v1: compatível e sem issues.
  const pure=okSync(()=>pg.checkEvolution(publicV1,publicV2,[
    {team:'inventory',contract:publicV1}
  ]),'checkEvolution adição pura')
  assert.equal(pure.compatible,true)
  assert.deepEqual(pure.issues,[])

  // Adição de campo (v1 -> v2) com consumidor v2 já exigindo o novo campo: compatível, mas com warning DEPLOY_ORDER.
  const ordered=okSync(()=>pg.checkEvolution(publicV1,publicV2,[
    {team:'inventory',contract:publicV1},
    {team:'billing',contract:publicV2}
  ]),'checkEvolution com consumidor v2')
  assert.equal(ordered.compatible,true)
  const deployWarnings=ordered.issues.filter(i=>i.code==='DEPLOY_ORDER')
  assert.equal(deployWarnings.length,1)
  assert.equal(deployWarnings[0].severity,'warning')
  assert.equal(deployWarnings[0].field,'currency')
  assert(namesTeam(deployWarnings[0],'billing'),'DEPLOY_ORDER deve nomear o time billing')
  assert(!ordered.issues.some(i=>namesTeam(i,'inventory')),'consumidor v1 inventory não deve gerar issue')
})

test('checkEvolution bloqueia remoção de campo, alteração de tipo, topic/owner divergente e campo ausente no consumidor',()=>{
  assert.equal(typeof pg.checkEvolution,'function')

  const prodWithAmount=event('order.created','sales',{id:'number',paid:'boolean',amount:'number'})
  const prodWithoutAmount=event('order.created','sales',{id:'number',paid:'boolean'})
  const billingContract=event('order.created','sales',{id:'number',amount:'number'})
  const inventoryContract=event('order.created','sales',{id:'number',paid:'boolean'})

  // 1. Remoção de campo: FIELD_REMOVED (severity: 'error') nomeando campo e time afetado, preservando time não afetado.
  const removed=okSync(()=>pg.checkEvolution(prodWithAmount,prodWithoutAmount,[
    {team:'inventory',contract:inventoryContract},
    {team:'billing',contract:billingContract}
  ]),'checkEvolution remoção de campo')
  assert.equal(removed.compatible,false)
  const fieldRemoved=removed.issues.filter(i=>i.code==='FIELD_REMOVED'&&i.field==='amount')
  assert(fieldRemoved.length>=1,'esperado issue FIELD_REMOVED para amount')
  assert(fieldRemoved.every(i=>i.severity==='error'))
  assert(fieldRemoved.some(i=>namesTeam(i,'billing')),'FIELD_REMOVED deve nomear o time afetado billing')
  assert(!removed.issues.some(i=>namesTeam(i,'inventory')),'time não afetado inventory deve ser preservado')

  // Remoção de campo sem consumidores informados também deve ser bloqueada.
  const removedNoConsumers=okSync(()=>pg.checkEvolution(prodWithAmount,prodWithoutAmount),'checkEvolution remoção sem consumidores')
  assert.equal(removedNoConsumers.compatible,false)
  assert(removedNoConsumers.issues.some(i=>i.code==='FIELD_REMOVED'&&i.severity==='error'&&i.field==='amount'))

  // 2. Alteração de tipo no produtor (paid: boolean -> string): TYPE_MISMATCH.
  const changedType=event('order.created','sales',{id:'number',paid:'string'})
  const typeReport=okSync(()=>pg.checkEvolution(publicV1,changedType,[
    {team:'inventory',contract:publicV1}
  ]),'checkEvolution alteração de tipo')
  assert.equal(typeReport.compatible,false)
  assert(typeReport.issues.some(i=>i.code==='TYPE_MISMATCH'&&i.severity==='error'&&i.field==='paid'))

  // 3. Alteração de topic ou owner: TOPIC_MISMATCH / OWNER_MISMATCH.
  const changedTopic=event('order.updated','sales',{id:'number',paid:'boolean'})
  const topicReport=okSync(()=>pg.checkEvolution(publicV1,changedTopic),'checkEvolution topic divergente')
  assert.equal(topicReport.compatible,false)
  assert(topicReport.issues.some(i=>i.code==='TOPIC_MISMATCH'&&i.severity==='error'))

  const changedOwner=event('order.created','finance',{id:'number',paid:'boolean'})
  const ownerReport=okSync(()=>pg.checkEvolution(publicV1,changedOwner),'checkEvolution owner divergente')
  assert.equal(ownerReport.compatible,false)
  assert(ownerReport.issues.some(i=>i.code==='OWNER_MISMATCH'&&i.severity==='error'))

  // 4. Consumidor exigindo campo ausente em next: FIELD_MISSING.
  const consumerMissingField=event('order.created','sales',{id:'number',discount:'number'})
  const missingReport=okSync(()=>pg.checkEvolution(publicV1,publicV2,[
    {team:'inventory',contract:publicV1},
    {team:'analytics',contract:consumerMissingField}
  ]),'checkEvolution campo ausente em next')
  assert.equal(missingReport.compatible,false)
  assert(missingReport.issues.some(i=>i.code==='FIELD_MISSING'&&i.severity==='error'&&i.field==='discount'&&namesTeam(i,'analytics')))
  assert(!missingReport.issues.some(i=>namesTeam(i,'inventory')))
})

test('checkEvolution detecta troca de unidade (UNIT_MISMATCH) e troca silenciosa de valor sintético (EXAMPLE_MISMATCH) sem vazar valores de amostra',()=>{
  assert.equal(typeof pg.checkEvolution,'function')

  const v1=event('order.created','sales',{id:'number',amount:'number'})
  const v2=event('order.created','sales',{id:'number',amount:'number',currency:'string'})
  const billing=event('order.created','sales',{id:'number',amount:'number'})
  const inventory=event('order.created','sales',{id:'number'})

  // 1. Troca de unidade no produtor (BRL.cent -> BRL.real).
  const prodUnitReport=okSync(()=>pg.checkEvolution(v1,v2,[
    {team:'inventory',contract:inventory},
    {team:'billing',contract:billing,units:{amount:'BRL.cent'}}
  ],{
    currentUnits:{amount:'BRL.cent'},
    nextUnits:{amount:'BRL.real'}
  }),'checkEvolution troca de unidade no produtor')
  assert.equal(prodUnitReport.compatible,false)
  assert(prodUnitReport.issues.some(i=>i.code==='UNIT_MISMATCH'&&i.severity==='error'&&i.field==='amount'))

  // 2. Unidade divergente no consumidor mesmo com produtor preservando BRL.cent.
  const consumerUnitReport=okSync(()=>pg.checkEvolution(v1,v2,[
    {team:'inventory',contract:inventory},
    {team:'billing',contract:billing,units:{amount:'BRL.real'}}
  ],{
    currentUnits:{amount:'BRL.cent'},
    nextUnits:{amount:'BRL.cent'}
  }),'checkEvolution unidade divergente no consumidor')
  assert.equal(consumerUnitReport.compatible,false)
  assert(consumerUnitReport.issues.some(i=>i.code==='UNIT_MISMATCH'&&i.severity==='error'&&i.field==='amount'&&namesTeam(i,'billing')))
  assert(!consumerUnitReport.issues.some(i=>namesTeam(i,'inventory')))

  // 3. Troca silenciosa de valor para o mesmo pedido sintético mantendo tipo numérico (4200 -> 42) + segredo textual.
  const v1Text=event('order.created','sales',{id:'number',amount:'number',note:'string'})
  const v2Text=event('order.created','sales',{id:'number',amount:'number',note:'string',currency:'string'})
  const silentReport=okSync(()=>pg.checkEvolution(v1Text,v2Text,[
    {team:'inventory',contract:inventory},
    {team:'billing',contract:billing,expected:{id:1,amount:4200}}
  ],{
    currentSample:{id:1,amount:4200,note:'SEGREDO_ORIGEM_991'},
    nextSample:{id:1,amount:42,note:'SEGREDO_DESTINO_992',currency:'BRL'}
  }),'checkEvolution troca silenciosa de valor')
  assert.equal(silentReport.compatible,false)
  assert(silentReport.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.field==='amount'))
  const serializedSilent=JSON.stringify(silentReport)
  assert.doesNotMatch(serializedSilent,/\b4200\b|\b42\b|SEGREDO_ORIGEM_991|SEGREDO_DESTINO_992/,
    'valores numéricos e textuais das amostras não podem vazar nos issues')

  // 4. Divergência contra consumer.expected sem alteração entre currentSample e nextSample.
  const expectedReport=okSync(()=>pg.checkEvolution(v1,v2,[
    {team:'inventory',contract:inventory,expected:{id:1}},
    {team:'billing',contract:billing,expected:{id:1,amount:42}}
  ],{
    currentSample:{id:1,amount:4200},
    nextSample:{id:1,amount:4200,currency:'BRL'}
  }),'checkEvolution divergência contra consumer.expected')
  assert.equal(expectedReport.compatible,false)
  assert(expectedReport.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.field==='amount'&&namesTeam(i,'billing')))
  assert(!expectedReport.issues.some(i=>namesTeam(i,'inventory')))
  assert.doesNotMatch(JSON.stringify(expectedReport),/\b4200\b|\b42\b/,
    'valores esperados/amostras não podem vazar nos issues')
})

test('checkEvolution rejeita contratos inválidos e nomes de time inválidos ou duplicados',()=>{
  assert.equal(typeof pg.checkEvolution,'function')

  const badContracts=[
    null,
    undefined,
    {topic:'bad";--',owner:'sales',fields:{id:'number'}},
    {topic:'order.created',owner:' ',fields:{id:'number'}},
    {topic:'order.created',owner:'sales',fields:{}},
    {topic:'order.created',owner:'sales',fields:{id:'date'}}
  ]
  for(const bad of badContracts){
    assert.throws(()=>pg.checkEvolution(bad,publicV2))
    assert.throws(()=>pg.checkEvolution(publicV1,bad))
    assert.throws(()=>pg.checkEvolution(publicV1,publicV2,[{team:'inventory',contract:bad}]))
  }

  for(const badTeam of ['',' ','bad team','team;drop',null,undefined,123]){
    assert.throws(()=>pg.checkEvolution(publicV1,publicV2,[{team:badTeam,contract:publicV1}]))
  }

  // Nomes de time duplicados.
  assert.throws(()=>pg.checkEvolution(publicV1,publicV2,[
    {team:'inventory',contract:publicV1},
    {team:'inventory',contract:publicV2}
  ]))

  // Lista de consumidores inválida.
  assert.throws(()=>pg.checkEvolution(publicV1,publicV2,'inventory'))
  assert.throws(()=>pg.checkEvolution(publicV1,publicV2,{inventory:publicV1}))
})
