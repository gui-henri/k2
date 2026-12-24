import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {event,onInsert,postgres}=pg
const {migration,signature}=pgMigration

const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const source=onInsert('orders',publicOrder)
const ok={id:7,paid:true}

function hex(text){
  return Buffer.from(text,'utf8').toString('hex')
}

async function okRun(promise,label){
  try{return await promise}
  catch(e){assert.fail(`${label}: rejeitou com ${e?.code??e?.message??e}`)}
}

function parseGrants(sql,schemaName,role){
  const grants=[...sql.matchAll(/\bgrant\s+([^;]+?)\s+on\s+([^;]+?)\s+to\s+([^;]+?)\s*;/gi)]
  assert(grants.length>0,'nenhum comando GRANT encontrado')
  const map=new Map()
  const add=(key,priv)=>{
    if(!map.has(key))map.set(key,new Set())
    map.get(key).add(priv)
  }
  const prefix=schemaName.toLowerCase()+'.'
  for(const [,privsRaw,targetRaw,toRaw] of grants){
    const grantee=toRaw.trim().replace(/^"|"$/g,'')
    assert.equal(grantee,role,`GRANT inesperado para destinatário: ${toRaw}`)
    const privs=privsRaw.toLowerCase().split(',').map(s=>s.trim()).filter(Boolean)
    assert(privs.length>0)
    for(const p of privs){
      assert(!['all','all privileges','delete','truncate','references','trigger','create','execute'].includes(p),
        `privilégio proibido concedido: ${p}`)
    }
    const target=targetRaw.trim()
    assert.doesNotMatch(target,/\ball\s+tables\b|\bfunction\b|\bsequence\b|\borders\b|\bmeta\b/i,
      `alvo proibido em GRANT: ${target}`)
    if(/^schema\s+/i.test(target)){
      const s=target.replace(/^schema\s+/i,'').trim()
      assert.equal(s.toLowerCase(),schemaName.toLowerCase())
      for(const p of privs)add('schema',p)
      continue
    }
    const items=target.replace(/^table\s+/i,'').split(',').map(s=>s.trim()).filter(Boolean)
    assert(items.length>0)
    for(const item of items){
      const low=item.toLowerCase()
      assert(low.startsWith(prefix),`objeto fora do schema do tópico: ${item}`)
      const name=low.slice(prefix.length).replace(/^"|"$/g,'')
      for(const p of privs)add(name,p)
    }
  }
  return Object.fromEntries([...map.entries()].map(([k,v])=>[k,[...v].sort()]))
}

class IsolationSession extends EventEmitter {
  constructor({items=[ok],allowedGroups=['inventory'],canReadMeta=false}={}){
    super()
    this.items=items
    this.offsets=new Map()
    this.allowedGroups=new Set(allowedGroups)
    this.canReadMeta=canReadMeta
    this.log=[]
    this.sqlLog=[]
    this.signature=signature(source)
    this.fail=null
    this.code=null
    this.failMessage='PRIVATE_SECRET_DETAIL'
    this.failRollback=false
    this.accessRows=null
  }
  async query(sql,args=[]){
    const tag=sql.match(/\/\* k2:(\w+) \*\//)?.[1]
    const op=tag??(
      sql==='BEGIN'||sql==='COMMIT'||sql==='ROLLBACK'?sql
        :/\bgrant\s+usage\b/i.test(sql)?'grant'
        :/\bdelete\s+from\b[\s\S]*\.consumers\b/i.test(sql)?'revoke'
        :sql
    )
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
    if(op==='access'){
      rows=this.accessRows??[{ok:this.allowedGroups.has(g)}]
    }
    if(op==='lock')rows=[{ok:true}]
    if(op==='unlock')rows=[{ok:true}]
    if(op==='register'){
      if(!this.allowedGroups.has(g))throw Object.assign(Error('new row violates row-level security policy PRIVATE_SECRET_DETAIL'),{code:'42501'})
      if(!this.offsets.has(g))this.offsets.set(g,0)
    }
    if(op==='status'){
      rows=[{position:String(pos),latest:String(this.items.length),pending:String(this.items.length-pos)}]
    }
    if(op==='read'){
      const start=Number(args[0])
      rows=this.items.slice(start,start+args[1]).map((payload,i)=>({id:String(i+start+1),payload}))
    }
    if(op==='ack'){
      // RLS impede UPDATE em progress quando o grupo foi revogado (0 linhas retornadas).
      if(this.allowedGroups.has(g)&&String(pos)===args[1]){
        this.offsets.set(g,Number(args[2]))
        rows=[{pos:args[2]}]
      }
    }
    return {rows}
  }
}

test('exports esperados de isolamento existem em pg-migration.mts e postgres.mts',()=>{
  assert.equal(typeof pgMigration.migration,'function')
  assert.equal(typeof pgMigration.grantConsumer,'function')
  assert.equal(typeof pgMigration.revokeConsumer,'function')
  assert.equal(typeof pg.previewGrant,'function')
  assert.equal(typeof pg.previewRevoke,'function')
  const app=postgres(new IsolationSession())
  assert.equal(typeof app.grant,'function')
  assert.equal(typeof app.revoke,'function')
})

test('DDL de migration revoga PUBLIC, cria view contract, tabela consumers com RLS, RLS em progress, capture SECURITY DEFINER e checagem idempotente',()=>{
  const sql=migration(source)
  const schema='"k2_order.created"'

  // 1. Revoga privilégios de PUBLIC no schema, tabelas/view e função; não concede a PUBLIC.
  assert.match(sql,/revoke\s+(?:all(?:\s+privileges)?|usage|create)\s+on\s+schema\s+"k2_order\.created"\s+from\s+public\b/i)
  const revokesAllTables=/revoke\s+all(?:\s+privileges)?\s+on\s+all\s+tables\s+in\s+schema\s+"k2_order\.created"\s+from\s+public\b/i.test(sql)
  if(!revokesAllTables){
    for(const rel of ['meta','head','events','progress','consumers','contract']){
      assert.match(sql,new RegExp(`revoke\\s+(?:all(?:\\s+privileges)?|select)\\s+on\\s+(?:table\\s+)?"k2_order\\.created"\\.${rel}\\s+from\\s+public\\b`,'i'))
    }
  }
  assert.match(sql,/revoke\s+(?:all(?:\s+privileges)?|execute)\s+on\s+(?:function\s+"k2_order\.created"\.capture\(\)|all\s+functions\s+in\s+schema\s+"k2_order\.created")\s+from\s+public\b/i)
  assert.doesNotMatch(sql,/\bgrant\b[^;]+\bto\s+public\b/i)

  // 2. View contract com security_invoker = false expondo apenas (signature::jsonb - 1).
  const viewMatch=sql.match(/create\s+view\s+"k2_order\.created"\.contract\b[\s\S]*?;/i)
  assert(viewMatch,'view contract ausente no DDL')
  const viewSql=viewMatch[0]
  assert.match(viewSql,/security_invoker\s*=\s*false/i)
  assert.match(viewSql,/signature::jsonb\s*-\s*1/i)
  assert.match(viewSql,/from\s+"k2_order\.created"\.meta\b/i)
  assert.doesNotMatch(viewSql,/select\s+\*/i)

  // 3. Tabela consumers com RLS habilitado e policy usando pg_has_role.
  assert.match(sql,/create\s+table\s+"k2_order\.created"\.consumers\b/i)
  assert.match(sql,/alter\s+table\s+"k2_order\.created"\.consumers\s+enable\s+row\s+level\s+security/i)
  const policies=[...sql.matchAll(/create\s+policy\s+[\s\S]*?;/gi)].map(m=>m[0])
  const consumerPolicies=policies.filter(p=>/\bon\s+"k2_order\.created"\.consumers\b/i.test(p))
  assert(consumerPolicies.length>0,'policy RLS ausente para consumers')
  assert(consumerPolicies.some(p=>/\busing\b[\s\S]*\bpg_has_role\s*\(/i.test(p)),
    'policy de consumers deve filtrar com pg_has_role')

  // 4. RLS em progress com policy using e with check filtrando por consumers + pg_has_role.
  assert.match(sql,/alter\s+table\s+"k2_order\.created"\.progress\s+enable\s+row\s+level\s+security/i)
  const progressPolicies=policies.filter(p=>/\bon\s+"k2_order\.created"\.progress\b/i.test(p))
  assert(progressPolicies.length>0,'policy RLS ausente para progress')
  const hasUsing=progressPolicies.some(p=>{
    const beforeCheck=p.split(/\bwith\s+check\b/i)[0]
    const usingPart=beforeCheck.split(/\busing\b/i)[1]??''
    return /\bconsumers\b/i.test(usingPart)&&/\bpg_has_role\s*\(/i.test(usingPart)
  })
  const hasWithCheck=progressPolicies.some(p=>{
    const checkPart=p.split(/\bwith\s+check\b/i)[1]??''
    return /\bconsumers\b/i.test(checkPart)&&/\bpg_has_role\s*\(/i.test(checkPart)
  })
  assert(hasUsing,'policy de progress precisa de USING filtrando por consumers + pg_has_role')
  assert(hasWithCheck,'policy de progress precisa de WITH CHECK filtrando por consumers + pg_has_role')

  // 5. Função capture() com SECURITY DEFINER e search_path = pg_catalog (sem pg_temp).
  const fnMatch=sql.match(/create\s+function\s+"k2_order\.created"\.capture\(\)[\s\S]*?as\s+(\$[a-z0-9_]*\$)[\s\S]*?\1\s*;/i)
  assert(fnMatch,'função capture() ausente no DDL')
  const fnSql=fnMatch[0]
  assert.match(fnSql,/\bsecurity\s+definer\b/i)
  assert.match(fnSql,/\bset\s+search_path\s*=\s*pg_catalog\b/i)
  assert.doesNotMatch(fnSql,/\bset\s+search_path\s*=\s*pg_catalog\s*,/i,'search_path da trigger SECURITY DEFINER deve conter apenas pg_catalog')
  assert.doesNotMatch(fnSql,/\bpg_temp\b/i,'trigger SECURITY DEFINER não pode incluir pg_temp no search_path')

  // 6. Ramo de idempotência exige prosecdef, relrowsecurity, view contract e tabela consumers.
  const idempMatch=sql.match(/if\s+exists\s*\(\s*select\s+from\s+pg_namespace[\s\S]*?\breturn\s*;/i)
  assert(idempMatch,'ramo de idempotência ausente no DDL')
  const idempSql=idempMatch[0]
  assert.match(idempSql,/\bprosecdef\b/i)
  assert.doesNotMatch(idempSql,/\bnot\s+(?:[a-z_]+\.)?prosecdef\b/i)
  assert.match(idempSql,/\brelrowsecurity\b/i)
  assert.match(idempSql,/'contract'/)
  assert.match(idempSql,/'consumers'/)
  assert(sql.includes(schema))
})

test('grantConsumer, revokeConsumer, previewGrant, previewRevoke, grant e revoke rejeitam role e group inválidos sem executar SQL',async()=>{
  assert.equal(typeof pgMigration.grantConsumer,'function')
  assert.equal(typeof pgMigration.revokeConsumer,'function')
  assert.equal(typeof pg.previewGrant,'function')
  assert.equal(typeof pg.previewRevoke,'function')
  const c=new IsolationSession({canReadMeta:true}),app=postgres(c)
  assert.equal(typeof app.grant,'function')
  assert.equal(typeof app.revoke,'function')

  const badRoles=[
    '',' ','Inventory','APP_USER','1role','role-a','a.b',
    'app; drop table orders;--','app"role',"app'role",'r'.repeat(64),
    'public','current_user','session_user','current_role','none',
    null,undefined,123
  ]
  for(const role of badRoles){
    assert.throws(()=>pgMigration.grantConsumer(source,'inventory',role),
      e=>e.code==='INVALID_ROLE'||/INVALID_ROLE/.test(e.message),`grantConsumer aceitou role inválida: ${String(role)}`)
    assert.throws(()=>pgMigration.revokeConsumer(source,'inventory',role),
      e=>e.code==='INVALID_ROLE'||/INVALID_ROLE/.test(e.message),`revokeConsumer aceitou role inválida: ${String(role)}`)
    assert.throws(()=>pg.previewGrant(source,'inventory',role),{code:'INVALID_ROLE'})
    assert.throws(()=>pg.previewRevoke(source,'inventory',role),{code:'INVALID_ROLE'})
    await assert.rejects(app.grant(source,'inventory',role),{code:'INVALID_ROLE'})
    await assert.rejects(app.revoke(source,'inventory',role),{code:'INVALID_ROLE'})
  }

  const badGroups=[
    '',' ','.bad','-bad','_bad','bad group',"bad';--",'bad"group',
    'g'.repeat(97),null,undefined,42
  ]
  for(const group of badGroups){
    assert.throws(()=>pgMigration.grantConsumer(source,group,'svc_inventory'),
      e=>e.code==='INVALID_GROUP'||/INVALID_GROUP/.test(e.message),`grantConsumer aceitou group inválido: ${String(group)}`)
    assert.throws(()=>pgMigration.revokeConsumer(source,group,'svc_inventory'),
      e=>e.code==='INVALID_GROUP'||/INVALID_GROUP/.test(e.message),`revokeConsumer aceitou group inválido: ${String(group)}`)
    assert.throws(()=>pg.previewGrant(source,group,'svc_inventory'),{code:'INVALID_GROUP'})
    assert.throws(()=>pg.previewRevoke(source,group,'svc_inventory'),{code:'INVALID_GROUP'})
    await assert.rejects(app.grant(source,group,'svc_inventory'),{code:'INVALID_GROUP'})
    await assert.rejects(app.revoke(source,group,'svc_inventory'),{code:'INVALID_GROUP'})
  }

  assert.equal(c.log.length,0,'nenhuma query pode ser executada para role/group inválido')
})

test('previewGrant, previewRevoke, grant e revoke rejeitam contrato público e fonte não registrada com INVALID_SOURCE sem executar SQL',async()=>{
  assert.equal(typeof pg.previewGrant,'function')
  assert.equal(typeof pg.previewRevoke,'function')
  const c=new IsolationSession({canReadMeta:true}),app=postgres(c)
  assert.equal(typeof app.grant,'function')
  assert.equal(typeof app.revoke,'function')

  const invalidSources=[
    publicOrder,
    {topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean'}},
    {...source},
    null
  ]
  for(const invalidSource of invalidSources){
    assert.throws(()=>pg.previewGrant(invalidSource,'inventory','svc_inventory'),{code:'INVALID_SOURCE'})
    assert.throws(()=>pg.previewRevoke(invalidSource,'inventory','svc_inventory'),{code:'INVALID_SOURCE'})
    await assert.rejects(app.grant(invalidSource,'inventory','svc_inventory'),{code:'INVALID_SOURCE'})
    await assert.rejects(app.revoke(invalidSource,'inventory','svc_inventory'),{code:'INVALID_SOURCE'})
  }
  assert.throws(()=>pgMigration.grantConsumer(publicOrder,'inventory','svc_inventory'),
    e=>e.code==='INVALID_SOURCE'||/INVALID_SOURCE/.test(e.message))
  assert.throws(()=>pgMigration.revokeConsumer(publicOrder,'inventory','svc_inventory'),
    e=>e.code==='INVALID_SOURCE'||/INVALID_SOURCE/.test(e.message))
  assert.equal(c.log.length,0,'nenhuma query pode ser executada para contrato público')
})

test('grantConsumer concede apenas privilégios mínimos, valida K2004/K2003 e codifica group sem interpolar texto cru',()=>{
  assert.equal(typeof pgMigration.grantConsumer,'function')
  assert.equal(typeof pg.previewGrant,'function')
  const group='stock.v1-a'
  const role='svc_inventory'
  const sql=pgMigration.grantConsumer(source,group,role)

  // Verifica existência da role (K2004) e assinatura (K2003).
  assert.match(sql,/\bpg_roles\b/i)
  assert(sql.includes('K2004'),'grantConsumer deve checar existência da role com K2004')
  assert(sql.includes('K2003'),'grantConsumer deve checar assinatura com K2003')

  // Grupo não pode ser interpolado em texto cru; deve ser decodificado de hex.
  assert(!sql.includes(group),'nome do grupo não pode ser interpolado cru no SQL')
  assert(sql.includes(hex(group)),'nome do grupo deve ser codificado em hex no SQL')
  assert.match(sql,/\bdecode\s*\(/i)

  // Registra (group, role) na tabela consumers.
  assert.match(sql,/insert\s+into\s+"k2_order\.created"\.consumers\b/i)

  // Conjunto exato de privilégios concedidos: nada em meta, nada em public."orders", sem DELETE em progress, sem escrita em events/head.
  const granted=parseGrants(sql,'"k2_order.created"',role)
  assert.deepEqual(granted,{
    schema:['usage'],
    contract:['select'],
    head:['select'],
    events:['select'],
    consumers:['select'],
    progress:['insert','select','update']
  })
  assert.doesNotMatch(sql,/grant[^;]+public\."?orders"?/i)

  // previewGrant envolve o SQL em transação BEGIN ... COMMIT.
  const previewSql=pg.previewGrant(source,group,role)
  assert(previewSql.startsWith('BEGIN;\n')&&previewSql.endsWith('\nCOMMIT;'))
  assert(previewSql.includes(sql))
})

test('revokeConsumer remove (group, role) de consumers e só revoga privilégios quando o papel não tiver outro grupo no tópico',()=>{
  assert.equal(typeof pgMigration.revokeConsumer,'function')
  assert.equal(typeof pg.previewRevoke,'function')
  const group='stock.v1-a'
  const role='svc_inventory'
  const sql=pgMigration.revokeConsumer(source,group,role)

  assert(sql.includes('K2003'),'revokeConsumer deve verificar assinatura do tópico com K2003')
  assert(!sql.includes(group),'nome do grupo não pode ser interpolado cru no SQL de revokeConsumer')
  assert(sql.includes(hex(group)),'nome do grupo deve ser codificado em hex no SQL de revokeConsumer')
  assert.match(sql,/delete\s+from\s+"k2_order\.created"\.consumers\b/i)

  // Só revoga privilégios do schema/tabelas dentro de guarda condicional checando se ainda há outro grupo da role em consumers.
  const condMatch=sql.match(/if\s+not\s+exists\s*\([\s\S]*?"k2_order\.created"\.consumers[\s\S]*?\)\s*then([\s\S]*?)end\s+if\s*;/i)
  assert(condMatch,'revokeConsumer deve condicionar REVOKE à ausência de outros grupos do papel em consumers')
  const revokeBlock=condMatch[1]
  assert.match(revokeBlock,/revoke\s+(?:all(?:\s+privileges)?|usage)\s+on\s+schema\s+"k2_order\.created"\s+from\s+"?svc_inventory"?/i)
  const revokesAllTables=/revoke\s+all(?:\s+privileges)?\s+on\s+all\s+tables\s+in\s+schema\s+"k2_order\.created"\s+from\s+"?svc_inventory"?/i.test(revokeBlock)
  if(!revokesAllTables){
    for(const rel of ['contract','head','events','consumers','progress']){
      assert.match(revokeBlock,new RegExp(`revoke\\s+[^;]+\\b${rel}\\b[^;]+from\\s+"?svc_inventory"?`,'i'))
    }
  }
  assert.doesNotMatch(sql,/\bdrop\s+(?:role|schema|table|view)\b|\btruncate\b/i)

  const previewSql=pg.previewRevoke(source,group,role)
  assert(previewSql.startsWith('BEGIN;\n')&&previewSql.endsWith('\nCOMMIT;'))
  assert(previewSql.includes(sql))
})

test('consumidor com contrato público consulta k2:meta via contract (nunca meta) sem receber tabela física',async()=>{
  const c=new IsolationSession({allowedGroups:['inventory'],canReadMeta:false})
  const app=postgres(c)

  assert.deepEqual(await okRun(app.status(publicOrder,'inventory'),'status com contrato público'),{position:'0',latest:'1',pending:'1'})
  const seen=[]
  assert.equal(await okRun(app.consume(publicOrder,'inventory',d=>{seen.push(d)}),'consume com contrato público'),true)
  assert.deepEqual(seen,[ok])

  c.items.push(ok)
  const stop=new AbortController()
  await okRun(app.listen(publicOrder,'inventory',()=>{stop.abort()},{signal:stop.signal}),'listen com contrato público')
  assert.equal(c.offsets.get('inventory'),2)

  const metaQueries=c.sqlLog.filter(entry=>entry.op==='meta')
  assert.equal(metaQueries.length,3)
  for(const {sql} of metaQueries){
    assert.match(sql,/"k2_order\.created"\.contract\b/i,'consumidor público deve consultar a view contract')
    assert.doesNotMatch(sql,/"k2_order\.created"\.meta\b/i,'consumidor público não pode consultar a tabela meta')
    assert.doesNotMatch(sql,/\borders\b/i,'consulta do consumidor público não pode mencionar tabela física')
  }
})

test('status, consume e listen verificam k2:access antes de lock/status e rejeitam com PERMISSION_DENIED sem efeito colateral',async()=>{
  // 1. Ordem correta quando autorizado: access antes de status e antes de lock em consume/listen.
  const okSession=new IsolationSession({allowedGroups:['inventory']})
  const okApp=postgres(okSession)
  await okRun(okApp.status(publicOrder,'inventory'),'status autorizado')
  assert(okSession.log.includes('access'),'status deve executar k2:access')
  assert(okSession.log.indexOf('access')<okSession.log.indexOf('status'),'k2:access deve preceder k2:status')

  okSession.log.length=0
  await okRun(okApp.consume(publicOrder,'inventory',()=>{}),'consume autorizado')
  assert(okSession.log.includes('access'),'consume deve executar k2:access')
  assert(okSession.log.indexOf('access')<okSession.log.indexOf('lock'),'k2:access deve preceder k2:lock em consume')

  okSession.log.length=0
  const stop=new AbortController()
  okSession.items.push(ok)
  await okRun(okApp.listen(publicOrder,'inventory',()=>{stop.abort()},{signal:stop.signal}),'listen autorizado')
  assert(okSession.log.includes('access'),'listen deve executar k2:access')
  assert(okSession.log.indexOf('access')<okSession.log.indexOf('lock'),'k2:access deve preceder k2:lock em listen')

  // 2. Quando o grupo não tem acesso (ok:false via allowedGroups, [{ok:false}] ou []), falha fechado com PERMISSION_DENIED sem lock, register ou posição 0 falsa.
  for(const deniedRows of [null,[{ok:false}],[]]){
    const c1=new IsolationSession({allowedGroups:['inventory']})
    c1.accessRows=deniedRows
    await assert.rejects(postgres(c1).status(publicOrder,'billing'),{code:'PERMISSION_DENIED'})
    assert(c1.log.includes('access'))
    assert(!c1.log.includes('status'),'status não deve retornar posição 0 quando acesso é negado')

    const c2=new IsolationSession({allowedGroups:['inventory']})
    c2.accessRows=deniedRows
    let called=false
    await assert.rejects(postgres(c2).consume(publicOrder,'billing',()=>{called=true}),{code:'PERMISSION_DENIED'})
    assert.equal(called,false)
    assert(c2.log.includes('access'))
    assert(!c2.log.includes('lock'),'consume não deve adquirir lock sem acesso')
    assert(!c2.log.includes('register'),'consume não deve chamar register sem acesso')
    assert(!c2.log.includes('read'))
    assert(!c2.log.includes('ack'))

    const c3=new IsolationSession({allowedGroups:['inventory']})
    c3.accessRows=deniedRows
    await assert.rejects(postgres(c3).listen(publicOrder,'billing',()=>{called=true}),{code:'PERMISSION_DENIED'})
    assert.equal(called,false)
    assert(c3.log.includes('access'))
    assert(!c3.log.includes('lock'),'listen não deve adquirir lock sem acesso')
    assert(!c3.log.includes('listen'))
    assert(!c3.log.includes('register'))
    assert(!c3.log.includes('ack'))
  }
})

test('erro PostgreSQL 42501 em meta, access, read, ack, install, grant e revoke mapeia para PERMISSION_DENIED sem vazar detalhes',async()=>{
  const checkDenied=err=>err.code==='PERMISSION_DENIED'
    &&!String(err.message).includes('PRIVATE_SECRET_DETAIL')
    &&!JSON.stringify(err).includes('PRIVATE_SECRET_DETAIL')

  for(const op of ['meta','access','read','ack']){
    const c=new IsolationSession({allowedGroups:['inventory']})
    c.fail=op
    c.code='42501'
    await assert.rejects(postgres(c).consume(publicOrder,'inventory',()=>{}),checkDenied,
      `42501 em ${op} deve mapear para PERMISSION_DENIED sem vazar detalhes`)
  }

  {
    const c=new IsolationSession({canReadMeta:true})
    c.fail='install'
    c.code='42501'
    await assert.rejects(postgres(c).apply(source),checkDenied)
    assert.equal(c.log.at(-1),'ROLLBACK')
  }

  {
    const c=new IsolationSession({canReadMeta:true})
    const app=postgres(c)
    assert.equal(typeof app.grant,'function')
    c.fail='grant'
    c.code='42501'
    await assert.rejects(app.grant(source,'inventory','svc_inventory'),checkDenied)
    assert.equal(c.log.at(-1),'ROLLBACK')
  }

  {
    const c=new IsolationSession({canReadMeta:true})
    const app=postgres(c)
    assert.equal(typeof app.revoke,'function')
    c.fail='revoke'
    c.code='42501'
    await assert.rejects(app.revoke(source,'inventory','svc_inventory'),checkDenied)
    assert.equal(c.log.at(-1),'ROLLBACK')
  }
})

test('grant e revoke rodam em transação BEGIN/COMMIT, fazem ROLLBACK em erro e mapeiam K2004, K2003 e falha no COMMIT',async()=>{
  // Sucesso em grant e revoke.
  {
    const c=new IsolationSession({canReadMeta:true}),app=postgres(c)
    assert.equal(typeof app.grant,'function')
    assert.equal(typeof app.revoke,'function')
    await okRun(app.grant(source,'inventory','svc_inventory'),'grant em transação')
    assert.deepEqual(c.log,['BEGIN','grant','COMMIT'])
    c.log.length=0
    await okRun(app.revoke(source,'inventory','svc_inventory'),'revoke em transação')
    assert.deepEqual(c.log,['BEGIN','revoke','COMMIT'])
  }

  // K2004 -> INVALID_ROLE, K2003 -> CONTRACT_MISMATCH em grant.
  for(const [pgCode,expected] of [['K2004','INVALID_ROLE'],['K2003','CONTRACT_MISMATCH']]){
    const c=new IsolationSession({canReadMeta:true})
    c.fail='grant';c.code=pgCode
    await assert.rejects(postgres(c).grant(source,'inventory','svc_inventory'),{code:expected})
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    assert(!c.log.includes('COMMIT'))
  }

  // K2004 -> INVALID_ROLE, K2003 -> CONTRACT_MISMATCH em revoke.
  for(const [pgCode,expected] of [['K2004','INVALID_ROLE'],['K2003','CONTRACT_MISMATCH']]){
    const c=new IsolationSession({canReadMeta:true})
    c.fail='revoke';c.code=pgCode
    await assert.rejects(postgres(c).revoke(source,'inventory','svc_inventory'),{code:expected})
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    assert(!c.log.includes('COMMIT'))
  }

  // Falha no COMMIT -> GRANT_UNKNOWN / REVOKE_UNKNOWN.
  {
    const c=new IsolationSession({canReadMeta:true})
    c.fail='COMMIT';c.code='08006'
    await assert.rejects(postgres(c).grant(source,'inventory','svc_inventory'),{code:'GRANT_UNKNOWN'})
    assert.equal(c.log.at(-1),'ROLLBACK')
  }
  {
    const c=new IsolationSession({canReadMeta:true})
    c.fail='COMMIT';c.code='08006'
    await assert.rejects(postgres(c).revoke(source,'inventory','svc_inventory'),{code:'REVOKE_UNKNOWN'})
    assert.equal(c.log.at(-1),'ROLLBACK')
  }
})

test('perda de permissão durante listen (RLS retornando 0 linhas no ack) falha fechado com CURSOR_CONFLICT sem avançar posição',async()=>{
  // Caso 1: revogação durante primeiro evento antes do ACK.
  {
    const c=new IsolationSession({items:[ok,ok],allowedGroups:['inventory']})
    const a=new AbortController()
    await assert.rejects(postgres(c).listen(publicOrder,'inventory',(_,id)=>{
      if(id==='1'){
        c.allowedGroups.delete('inventory')
        a.abort()
      }
    },{signal:a.signal}),{code:'CURSOR_CONFLICT'})
    assert.equal(c.offsets.get('inventory'),0,'posição não pode avançar quando RLS bloqueia o ACK')
    assert.equal(c.listenerCount('notification'),0)
    assert(c.log.includes('unlisten'))
    assert(c.log.includes('unlock'))
  }

  // Caso 2: primeiro evento confirmado, revogação durante segundo evento após notificação.
  {
    const c=new IsolationSession({items:[ok],allowedGroups:['inventory']})
    const a=new AbortController()
    await assert.rejects(postgres(c).listen(publicOrder,'inventory',(_,id)=>{
      if(id==='1'){
        c.items.push(ok)
        c.emit('notification',{channel:'k2_order.created'})
      }else if(id==='2'){
        c.allowedGroups.delete('inventory')
        a.abort()
      }
    },{signal:a.signal}),{code:'CURSOR_CONFLICT'})
    assert.equal(c.offsets.get('inventory'),1,'posição deve permanecer em 1 após revogação no evento 2')
    assert.equal(c.listenerCount('notification'),0)
    assert(c.log.includes('unlisten'))
    assert(c.log.includes('unlock'))
  }
})
