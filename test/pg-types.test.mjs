import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {event,onInsert,postgres,preview,previewEvolve,previewPrune,previewResetToFloor,previewGrant,previewRevoke,checkEvolution}=pg
const {migration,evolution,signature,publicSignature}=pgMigration

const legacyFields={id:'number',paid:'boolean'}
const fullFields={id:'number',paid:'boolean',order_id:'bigint',amount:'numeric'}
const mixedFields={id:'number',code:'string',paid:'boolean',order_id:'bigint',amount:'numeric'}
const frozenPublic=Object.freeze({
  topic:'order.settled',
  owner:'sales',
  fields:Object.freeze({order_id:'bigint',amount:'numeric',paid:'boolean'})
})

const VALID_BIGINT_VALUES=[
  '0',
  '1',
  '-1',
  '9007199254740991',
  '9007199254740992',
  '9007199254740993',
  '9223372036854775807',
  '-9223372036854775808'
]

const INVALID_BIGINT_VALUES=[
  '9223372036854775808',
  '-9223372036854775809',
  '12.34',
  '12.0',
  '-0',
  '01',
  '+1',
  '1e5',
  'NaN',
  'Infinity',
  '-Infinity',
  '',
  ' 1',
  '1 ',
  123,
  9007199254740993n,
  null,
  true,
  {}
]

const VALID_NUMERIC_VALUES=[
  '0',
  '0.00',
  '42.50',
  '-42.50',
  '-0.000000000000000001',
  '123456789012345678901234567890.12345678901234567890'
]

const INVALID_NUMERIC_VALUES=[
  'NaN',
  'nan',
  'Infinity',
  '-Infinity',
  '+Infinity',
  '-0',
  '-0.00',
  '01',
  '00.5',
  '.5',
  '5.',
  '+5.0',
  '1e5',
  '1E-5',
  ' 1.2',
  '1.2 ',
  '1,23',
  '1_000',
  '',
  'abc',
  42.5,
  Number.NaN,
  Number.POSITIVE_INFINITY,
  42n,
  null,
  true,
  {}
]

const ALL_TYPES=['number','bigint','numeric','string','boolean']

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

function extractCapture(sql){
  const m=sql.match(/create\s+(?:or\s+replace\s+)?function\s+"[^"]+"\.capture\(\)[\s\S]*?as\s+(\$[a-z0-9_]*\$)([\s\S]*?)\1\s*;/i)
  assert(m,'função capture() ausente no DDL')
  return {full:m[0],body:m[2]}
}

function escapeRegex(text){
  return text.replace(/[.*+?^${}()|[\]\\]/g,'\\$&')
}

function assertNumericGuardBeforeHead(body,col,schema){
  const guardPattern=new RegExp(
    `if\\s*\\(\\s*NEW\\."${escapeRegex(col)}"\\s*\\)::pg_catalog\\.text\\s+in\\s*\\(\\s*'NaN'\\s*,\\s*'Infinity'\\s*,\\s*'-Infinity'\\s*\\)\\s+then\\s+raise\\s+exception\\s+using\\s+errcode\\s*=\\s*'22P02'\\s*,\\s*message\\s*=\\s*'INVALID_NUMERIC'\\s*;\\s*end\\s+if\\s*;`,
    'i'
  )
  const guardMatch=body.match(guardPattern)
  assert(guardMatch,`guarda INVALID_NUMERIC (22P02) ausente para coluna numeric "${col}"`)
  const headPattern=new RegExp(`update\\s+${escapeRegex(schema)}\\.head\\s+set\\s+pos\\s*=\\s*pos\\s*\\+\\s*1`,'i')
  const headMatch=body.match(headPattern)
  assert(headMatch,`update ${schema}.head set pos=pos+1 ausente em capture()`)
  assert(guardMatch.index<headMatch.index,
    `guarda INVALID_NUMERIC para "${col}" deve ocorrer ANTES de update ${schema}.head`)
}

function assertSafeCaptureFunction(sql,schema){
  const {full,body}=extractCapture(sql)
  assert.match(full,/\bsecurity\s+definer\b/i)
  assert.match(full,/\bset\s+search_path\s*=\s*pg_catalog\b/i)
  assert.doesNotMatch(full,/\bset\s+search_path\s*=\s*pg_catalog\s*,/i,'search_path de capture() deve conter apenas pg_catalog')
  assert.doesNotMatch(full,/\bpg_temp\b/i,'capture() SECURITY DEFINER não pode incluir pg_temp')
  assert.doesNotMatch(full,/to_jsonb\(new\)|row_to_json\(new\)/i)
  assert.match(sql,new RegExp(`revoke\\s+execute\\s+on\\s+function\\s+${escapeRegex(schema)}\\.capture\\(\\)\\s+from\\s+public\\s*;`,'i'))
  return {full,body}
}

function assertNoLeak(err,secrets,label){
  const msg=String(err?.message??'')
  const serialized=JSON.stringify(err)
  for(const s of secrets){
    assert(!msg.includes(s),`${label}: mensagem de erro vazou "${s}"`)
    assert(!serialized.includes(s),`${label}: erro serializado vazou "${s}"`)
  }
}

class TypesSession extends EventEmitter {
  constructor({items=[],sig,allowedGroups=['inventory','billing','audit'],offsets=new Map(),canReadMeta=false}={}){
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
    this.failMessage='SECRET_AMOUNT_991'
  }
  async query(sql,args=[]){
    const tag=sql.match(/\/\* k2:(\w+) \*\//)?.[1]
    const op=tag??(sql==='BEGIN'||sql==='COMMIT'||sql==='ROLLBACK'?sql:sql)
    this.log.push(op)
    this.sqlLog.push({op,sql,args})
    if(this.fail===op)throw Object.assign(Error(this.failMessage),{code:this.code})
    let rows=[]
    const g=args[0]
    const pos=this.offsets.get(g)??0
    if(op==='meta'){
      if(/\.meta\b/i.test(sql)){
        if(!this.canReadMeta)throw Object.assign(Error('permission denied for table meta'),{code:'42501'})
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

function sigFor(table,topic,owner,fields){
  const sorted=Object.entries(fields).sort(([a],[b])=>a<b?-1:a>b?1:0)
  return JSON.stringify([1,table,topic,owner,sorted])
}

// ---------------------------------------------------------------------------
// 1. event(), onInsert(), signature(), publicSignature()
// ---------------------------------------------------------------------------

test('event, onInsert, signature e publicSignature aceitam bigint e numeric junto aos tipos legados',()=>{
  const def=okSync(()=>event('order.settled','sales',mixedFields),'event com bigint e numeric')
  assert.equal(def.topic,'order.settled')
  assert.equal(def.owner,'sales')
  assert.deepEqual(def.fields,mixedFields)
  assert.equal(Object.isFrozen(def),true)
  assert.equal(Object.isFrozen(def.fields),true)

  const src=okSync(()=>onInsert('orders',def),'onInsert com bigint e numeric')
  assert.equal(src.table,'orders')
  assert.equal(src.topic,'order.settled')
  assert.equal(Object.isFrozen(src),true)

  const reorderedDef=okSync(
    ()=>event('order.settled','sales',{amount:'numeric',paid:'boolean',order_id:'bigint',id:'number',code:'string'}),
    'event reordenado'
  )
  const reorderedSrc=okSync(()=>onInsert('orders',reorderedDef),'onInsert reordenado')

  assert.equal(
    okSync(()=>publicSignature(def),'publicSignature(def)'),
    okSync(()=>publicSignature(reorderedDef),'publicSignature(reorderedDef)')
  )
  assert.equal(
    okSync(()=>signature(src),'signature(src)'),
    okSync(()=>signature(reorderedSrc),'signature(reorderedSrc)')
  )
  assert.equal(
    okSync(()=>signature(src),'signature(src)'),
    sigFor('orders','order.settled','sales',mixedFields)
  )

  // Assinatura difere entre number, bigint, numeric, string e boolean.
  const sigs=ALL_TYPES.map(kind=>okSync(()=>publicSignature({topic:'t.x',owner:'sales',fields:{v:kind}}),`publicSignature(${kind})`))
  assert.equal(new Set(sigs).size,ALL_TYPES.length,'assinatura pública deve diferenciar todos os 5 tipos')

  const physSigs=ALL_TYPES.map(kind=>okSync(()=>signature({table:'tbl',topic:'t.x',owner:'sales',fields:{v:kind}}),`signature(${kind})`))
  assert.equal(new Set(physSigs).size,ALL_TYPES.length,'assinatura física deve diferenciar todos os 5 tipos')
})

test('rejeita nomes de tipo inválidos (decimal, int8, float, int64, money)',()=>{
  for(const badType of ['decimal','int8','float','int64','money']){
    assert.throws(()=>event('order.settled','sales',{amount:badType}),TypeError,
      `event() deve rejeitar tipo "${badType}"`)
    assert.throws(()=>publicSignature({topic:'order.settled',owner:'sales',fields:{amount:badType}}),
      e=>e.code==='INVALID_SOURCE',`publicSignature() deve rejeitar tipo "${badType}"`)
    assert.throws(()=>signature({table:'orders',topic:'order.settled',owner:'sales',fields:{amount:badType}}),
      e=>e.code==='INVALID_SOURCE',`signature() deve rejeitar tipo "${badType}"`)
    assert.throws(()=>migration({table:'orders',topic:'order.settled',owner:'sales',fields:{amount:badType}}),
      e=>e.code==='INVALID_SOURCE',`migration() deve rejeitar tipo "${badType}"`)
    assert.throws(()=>evolution({table:'orders',topic:'order.settled',owner:'sales',fields:{amount:badType}}),
      e=>e.code==='INVALID_SOURCE',`evolution() deve rejeitar tipo "${badType}"`)
  }
})

test('contract.check rejeita propriedades não enumeráveis e herdadas',()=>{
  const def=okSync(()=>event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'}),'event')

  const nonEnumOrderId=Object.defineProperty({amount:'10.00',paid:true},'order_id',{value:'123',enumerable:false})
  assert.throws(()=>def.check(nonEnumOrderId),TypeError,'order_id não enumerável deve falhar')

  const nonEnumAmount=Object.defineProperty({order_id:'123',paid:true},'amount',{value:'10.00',enumerable:false})
  assert.throws(()=>def.check(nonEnumAmount),TypeError,'amount não enumerável deve falhar')

  const nonEnumPaid=Object.defineProperty({order_id:'123',amount:'10.00'},'paid',{value:true,enumerable:false})
  assert.throws(()=>def.check(nonEnumPaid),TypeError,'paid não enumerável deve falhar')

  const allNonEnum={}
  Object.defineProperties(allNonEnum,{
    order_id:{value:'123',enumerable:false},
    amount:{value:'10.00',enumerable:false},
    paid:{value:true,enumerable:false}
  })
  assert.throws(()=>def.check(allNonEnum),TypeError,'objeto com todos os campos não enumeráveis deve falhar')

  const inherited=Object.create({order_id:'123',amount:'10.00',paid:true})
  assert.throws(()=>def.check(inherited),TypeError,'propriedades herdadas devem falhar')

  const withExtra={order_id:'123',amount:'10.00',paid:true,extra:'x'}
  assert.throws(()=>def.check(withExtra),TypeError,'campo extra deve falhar em modo strict')
  assert.deepEqual(okSync(()=>def.check(withExtra,false),'check não strict'),withExtra)
})

// ---------------------------------------------------------------------------
// 2. migration() and preview() SQL generation
// ---------------------------------------------------------------------------

test('migration e preview geram verificação de catálogo int8/numeric, cast ::pg_catalog.text e guarda INVALID_NUMERIC antes de update head',()=>{
  const def=okSync(()=>event('order.settled','sales',mixedFields),'event')
  const src=okSync(()=>onInsert('orders',def),'onInsert')
  const sql=okSync(()=>migration(src),'migration(src)')
  const schema='"k2_order.settled"'

  // Verificação de catálogo com attnotnull e tipos exatos.
  assert.match(sql,/attnotnull/i)
  assert.match(sql,/\(\s*attname\s*=\s*'order_id'\s+and\s+atttypid\s+in\s*\(\s*'pg_catalog\.int8'::regtype\s*\)\s*\)/i)
  assert.match(sql,/\(\s*attname\s*=\s*'amount'\s+and\s+atttypid\s+in\s*\(\s*'pg_catalog\.numeric'::regtype\s*\)\s*\)/i)
  assert.match(sql,/\(\s*attname\s*=\s*'id'\s+and\s+atttypid\s+in\s*\(\s*'pg_catalog\.int2'::regtype\s*,\s*'pg_catalog\.int4'::regtype\s*\)\s*\)/i)

  // Segurança da função capture().
  const {body}=assertSafeCaptureFunction(sql,schema)

  // Guarda INVALID_NUMERIC apenas para numeric e antes de update head.
  assertNumericGuardBeforeHead(body,'amount',schema)
  assert.doesNotMatch(body,/if\s*\(\s*NEW\."order_id"\s*\)::pg_catalog\.text\s+in/i,
    'coluna bigint não deve receber guarda INVALID_NUMERIC')

  // Projeção: bigint/numeric com ::pg_catalog.text; number/string/boolean sem cast.
  const objMatch=body.match(/pg_catalog\.jsonb_build_object\(([\s\S]*?)\)\s*\)\s*;/i)
  assert(objMatch,'jsonb_build_object ausente em capture()')
  const proj=objMatch[1]
  assert.match(proj,/'order_id'\s*,\s*\(NEW\."order_id"\)::pg_catalog\.text/i)
  assert.match(proj,/'amount'\s*,\s*\(NEW\."amount"\)::pg_catalog\.text/i)
  assert.match(proj,/'id'\s*,\s*NEW\."id"/i)
  assert.match(proj,/'code'\s*,\s*NEW\."code"/i)
  assert.match(proj,/'paid'\s*,\s*NEW\."paid"/i)
  assert.doesNotMatch(proj,/\(NEW\."(?:id|code|paid)"\)::pg_catalog\.text/i)

  // Múltiplas colunas numeric geram uma guarda para cada uma antes de update head.
  const multiNum=okSync(()=>onInsert('invoices',event('invoice.issued','billing',{
    id:'bigint',subtotal:'numeric',tax:'numeric',total:'numeric'
  })),'onInsert múltiplas numeric')
  const multiSql=okSync(()=>migration(multiNum),'migration múltiplas numeric')
  const multiCap=assertSafeCaptureFunction(multiSql,'"k2_invoice.issued"')
  for(const col of ['subtotal','tax','total']){
    assertNumericGuardBeforeHead(multiCap.body,col,'"k2_invoice.issued"')
  }

  // preview envolve migration em BEGIN/COMMIT.
  const previewSql=okSync(()=>preview(src),'preview(src)')
  assert(previewSql.startsWith('BEGIN;\n')&&previewSql.endsWith('\nCOMMIT;'))
  assert(previewSql.includes(sql))

  // Snapshot contra getter mutável em source.table.
  let reads=0
  const snapSql=okSync(()=>migration({
    topic:'order.settled',owner:'sales',fields:{...mixedFields},
    get table(){return ++reads===1?'orders':'evil";--'}
  }),'migration com getter mutável')
  assert.equal(snapSql,sql)

  // owner não injeta SQL.
  const owner="equipe' $capture$; drop table orders; --"
  const ownerSrc=okSync(()=>onInsert('orders',event('order.settled',owner,fullFields)),'onInsert owner especial')
  const ownerSql=okSync(()=>migration(ownerSrc),'migration owner especial')
  assert(!ownerSql.includes('drop table orders'))
  assert(ownerSql.includes(hex(signature(ownerSrc))))
})

test('migration de fontes legadas não contém INVALID_NUMERIC nem ::pg_catalog.text em capture()',()=>{
  const legacySrc=okSync(()=>onInsert('orders',event('order.created','sales',{id:'number',code:'string',paid:'boolean'})),'onInsert legado')
  const sql=okSync(()=>migration(legacySrc),'migration legada')
  const {body}=assertSafeCaptureFunction(sql,'"k2_order.created"')
  assert.doesNotMatch(body,/INVALID_NUMERIC/i)
  assert.doesNotMatch(body,/::pg_catalog\.text/i)
  assert.doesNotMatch(body,/22P02/i)
})

// ---------------------------------------------------------------------------
// 3. evolution() and previewEvolve() SQL generation
// ---------------------------------------------------------------------------

test('evolution e previewEvolve atualizam capture() com cast ::pg_catalog.text, guarda INVALID_NUMERIC e preservam jsonb_array_elements e segurança',()=>{
  const v2Def=okSync(()=>event('order.settled','sales',fullFields),'event v2')
  const v2Src=okSync(()=>onInsert('orders',v2Def),'onInsert v2')
  const sql=okSync(()=>evolution(v2Src),'evolution(v2Src)')
  const schema='"k2_order.settled"'

  // Catálogo e attnotnull.
  assert.match(sql,/attnotnull/i)
  assert.match(sql,/\(\s*attname\s*=\s*'order_id'\s+and\s+atttypid\s+in\s*\(\s*'pg_catalog\.int8'::regtype\s*\)\s*\)/i)
  assert.match(sql,/\(\s*attname\s*=\s*'amount'\s+and\s+atttypid\s+in\s*\(\s*'pg_catalog\.numeric'::regtype\s*\)\s*\)/i)

  // Preserva verificação aditiva via jsonb_array_elements comparando nome e tipo.
  assert.match(sql,/\bjsonb_array_elements\s*\(/i)
  assert.match(sql,/nxt\.pair->>0\s*=\s*cur\.pair->>0\s+and\s+nxt\.pair->>1\s*=\s*cur\.pair->>1/i)

  // Função capture() segura, guarda antes de update head e projeção correta.
  const {body}=assertSafeCaptureFunction(sql,schema)
  assertNumericGuardBeforeHead(body,'amount',schema)
  assert.doesNotMatch(body,/if\s*\(\s*NEW\."order_id"\s*\)::pg_catalog\.text\s+in/i)

  const objMatch=body.match(/pg_catalog\.jsonb_build_object\(([\s\S]*?)\)\s*\)\s*;/i)
  assert(objMatch,'jsonb_build_object ausente em evolution capture()')
  assert.match(objMatch[1],/'order_id'\s*,\s*\(NEW\."order_id"\)::pg_catalog\.text/i)
  assert.match(objMatch[1],/'amount'\s*,\s*\(NEW\."amount"\)::pg_catalog\.text/i)
  assert.match(objMatch[1],/'id'\s*,\s*NEW\."id"/i)
  assert.match(objMatch[1],/'paid'\s*,\s*NEW\."paid"/i)
  assert.doesNotMatch(objMatch[1],/\(NEW\."(?:id|paid)"\)::pg_catalog\.text/i)

  // Atualiza meta.
  assert.match(sql,new RegExp(`update\\s+${escapeRegex(schema)}\\.meta\\s+set\\s+signature\\s*=\\s*expected\\s*;`,'i'))

  // previewEvolve envolve em BEGIN/COMMIT.
  const previewSql=okSync(()=>previewEvolve(v2Src),'previewEvolve(v2Src)')
  assert(previewSql.startsWith('BEGIN;\n')&&previewSql.endsWith('\nCOMMIT;'))
  assert(previewSql.includes(sql))

  // Snapshot contra getter mutável em source.table.
  let reads=0
  const snapSql=okSync(()=>evolution({
    topic:'order.settled',owner:'sales',fields:{...fullFields},
    get table(){return ++reads===1?'orders':'evil";--'}
  }),'evolution getter mutável')
  assert.equal(snapSql,sql)
})

test('evolution apenas com tipos legados não emite INVALID_NUMERIC nem ::pg_catalog.text',()=>{
  const legacyV2=okSync(()=>onInsert('orders',event('order.created','sales',{id:'number',paid:'boolean',currency:'string'})),'onInsert legado v2')
  const sql=okSync(()=>evolution(legacyV2),'evolution legado v2')
  const {body}=assertSafeCaptureFunction(sql,'"k2_order.created"')
  assert.doesNotMatch(body,/INVALID_NUMERIC/i)
  assert.doesNotMatch(body,/::pg_catalog\.text/i)
  assert.doesNotMatch(body,/22P02/i)
})

// ---------------------------------------------------------------------------
// 4. Runtime validation in contract.check(), consume(), listen(), status()
// ---------------------------------------------------------------------------

test('bigint válidos são aceitos e entregues verbatim com precisão exata em check, status, consume e listen',async()=>{
  const def=okSync(()=>event('order.settled','sales',{order_id:'bigint'}),'event bigint')
  const src=okSync(()=>onInsert('orders',def),'onInsert bigint')
  const items=VALID_BIGINT_VALUES.map(v=>({order_id:v}))

  for(const v of VALID_BIGINT_VALUES){
    const checked=okSync(()=>def.check({order_id:v}),`check bigint válido "${v}"`)
    assert.equal(typeof checked.order_id,'string')
    assert.equal(Object.is(checked.order_id,v),true)
  }

  // status() funciona com contrato contendo bigint (público via view contract e físico via meta).
  const sc=new TypesSession({items,sig:signature(src)})
  assert.deepEqual(
    await okRun(postgres(sc).status(def,'inventory'),'status bigint (contrato público)'),
    {position:'0',latest:String(items.length),pending:String(items.length)}
  )
  const scOwner=new TypesSession({items,sig:signature(src),canReadMeta:true})
  assert.deepEqual(
    await okRun(postgres(scOwner).status(src,'inventory'),'status bigint (fonte física)'),
    {position:'0',latest:String(items.length),pending:String(items.length)}
  )

  // consume() entrega cada bigint verbatim.
  const cc=new TypesSession({items,sig:signature(src)})
  const consumed=[]
  for(let i=0;i<items.length;i++){
    assert.equal(await okRun(postgres(cc).consume(def,'inventory',(data,id)=>{
      consumed.push({id,order_id:data.order_id,type:typeof data.order_id})
    }),`consume bigint #${i+1}`),true)
  }
  assert.deepEqual(consumed,VALID_BIGINT_VALUES.map((v,i)=>({id:String(i+1),order_id:v,type:'string'})))
  assert.equal(cc.offsets.get('inventory'),items.length)

  // listen() entrega cada bigint verbatim.
  const lc=new TypesSession({items,sig:signature(src)})
  const listened=[]
  const stop=new AbortController()
  await okRun(postgres(lc).listen(def,'audit',(data,id)=>{
    listened.push({id,order_id:data.order_id,type:typeof data.order_id})
    if(listened.length===items.length)stop.abort()
  },{signal:stop.signal}),'listen bigint')
  assert.deepEqual(listened,VALID_BIGINT_VALUES.map((v,i)=>({id:String(i+1),order_id:v,type:'string'})))
  assert.equal(lc.offsets.get('audit'),items.length)
})

test('bigint inválidos falham fechado com TypeError em check() e INVALID_PAYLOAD antes do ACK em consume() e listen()',async()=>{
  const def=okSync(()=>event('order.settled','sales',{order_id:'bigint'}),'event bigint')
  const src=okSync(()=>onInsert('orders',def),'onInsert bigint')

  for(const bad of INVALID_BIGINT_VALUES){
    const label=typeof bad==='bigint'?`${bad}n`:JSON.stringify(bad)
    assert.throws(()=>def.check({order_id:bad}),TypeError,`check() deve rejeitar bigint inválido ${label}`)

    for(const mode of ['consume','listen']){
      const c=new TypesSession({items:[{order_id:bad}],sig:signature(src)})
      let called=false
      const task=mode==='consume'
        ?postgres(c).consume(def,'inventory',()=>{called=true},{attempts:1})
        :postgres(c).listen(def,'inventory',()=>{called=true},{attempts:1})
      await assert.rejects(task,{code:'INVALID_PAYLOAD',eventId:'1'},
        `${mode} deve rejeitar bigint inválido ${label}`)
      assert.equal(called,false,`handler não deve ser chamado para bigint inválido ${label}`)
      assert.equal(c.offsets.get('inventory'),0,`cursor deve permanecer em 0 para bigint inválido ${label}`)
      assert.equal(c.log.includes('ack'),false,`ACK não deve ocorrer para bigint inválido ${label}`)
    }
  }
})

test('numeric válidos são aceitos e entregues verbatim preservando zeros finais e escala em check, status, consume e listen',async()=>{
  const def=okSync(()=>event('order.settled','sales',{amount:'numeric'}),'event numeric')
  const src=okSync(()=>onInsert('orders',def),'onInsert numeric')
  const items=VALID_NUMERIC_VALUES.map(v=>({amount:v}))

  for(const v of VALID_NUMERIC_VALUES){
    const checked=okSync(()=>def.check({amount:v}),`check numeric válido "${v}"`)
    assert.equal(typeof checked.amount,'string')
    assert.equal(Object.is(checked.amount,v),true)
  }

  // status() funciona com contrato contendo numeric (público via view contract e físico via meta).
  const sc=new TypesSession({items,sig:signature(src)})
  assert.deepEqual(
    await okRun(postgres(sc).status(def,'inventory'),'status numeric (contrato público)'),
    {position:'0',latest:String(items.length),pending:String(items.length)}
  )
  const scOwner=new TypesSession({items,sig:signature(src),canReadMeta:true})
  assert.deepEqual(
    await okRun(postgres(scOwner).status(src,'inventory'),'status numeric (fonte física)'),
    {position:'0',latest:String(items.length),pending:String(items.length)}
  )

  // consume() entrega cada numeric verbatim.
  const cc=new TypesSession({items,sig:signature(src)})
  const consumed=[]
  for(let i=0;i<items.length;i++){
    assert.equal(await okRun(postgres(cc).consume(def,'inventory',(data,id)=>{
      consumed.push({id,amount:data.amount,type:typeof data.amount})
    }),`consume numeric #${i+1}`),true)
  }
  assert.deepEqual(consumed,VALID_NUMERIC_VALUES.map((v,i)=>({id:String(i+1),amount:v,type:'string'})))
  assert.equal(cc.offsets.get('inventory'),items.length)

  // listen() entrega cada numeric verbatim.
  const lc=new TypesSession({items,sig:signature(src)})
  const listened=[]
  const stop=new AbortController()
  await okRun(postgres(lc).listen(def,'audit',(data,id)=>{
    listened.push({id,amount:data.amount,type:typeof data.amount})
    if(listened.length===items.length)stop.abort()
  },{signal:stop.signal}),'listen numeric')
  assert.deepEqual(listened,VALID_NUMERIC_VALUES.map((v,i)=>({id:String(i+1),amount:v,type:'string'})))
  assert.equal(lc.offsets.get('audit'),items.length)
})

test('numeric inválidos falham fechado com TypeError em check() e INVALID_PAYLOAD antes do ACK em consume() e listen()',async()=>{
  const def=okSync(()=>event('order.settled','sales',{amount:'numeric'}),'event numeric')
  const src=okSync(()=>onInsert('orders',def),'onInsert numeric')

  for(const bad of INVALID_NUMERIC_VALUES){
    const label=typeof bad==='bigint'?`${bad}n`:JSON.stringify(bad)
    assert.throws(()=>def.check({amount:bad}),TypeError,`check() deve rejeitar numeric inválido ${label}`)

    for(const mode of ['consume','listen']){
      const c=new TypesSession({items:[{amount:bad}],sig:signature(src)})
      let called=false
      const task=mode==='consume'
        ?postgres(c).consume(def,'inventory',()=>{called=true},{attempts:1})
        :postgres(c).listen(def,'inventory',()=>{called=true},{attempts:1})
      await assert.rejects(task,{code:'INVALID_PAYLOAD',eventId:'1'},
        `${mode} deve rejeitar numeric inválido ${label}`)
      assert.equal(called,false,`handler não deve ser chamado para numeric inválido ${label}`)
      assert.equal(c.offsets.get('inventory'),0,`cursor deve permanecer em 0 para numeric inválido ${label}`)
      assert.equal(c.log.includes('ack'),false,`ACK não deve ocorrer para numeric inválido ${label}`)
    }
  }
})

test('erros INVALID_PAYLOAD e HANDLER_FAILED não vazam valores sensíveis de payload',async()=>{
  const def=okSync(()=>event('order.settled','sales',{order_id:'bigint',amount:'numeric',note:'string'}),'event')
  const src=okSync(()=>onInsert('orders',def),'onInsert')
  const secrets=['9223372036854775808','99999999.12345','SECRET_AMOUNT_991']

  // INVALID_PAYLOAD com bigint/numeric/note sensíveis.
  const badPayload={order_id:'9223372036854775808',amount:'99999999.12345',note:'SECRET_AMOUNT_991'}
  try{
    def.check(badPayload)
    assert.fail('check() deveria lançar TypeError')
  }catch(err){
    assert(err instanceof TypeError)
    assertNoLeak(err,secrets,'contract.check')
  }

  for(const mode of ['consume','listen']){
    const c=new TypesSession({items:[badPayload],sig:signature(src)})
    const task=mode==='consume'
      ?postgres(c).consume(def,'billing',()=>{},{attempts:1})
      :postgres(c).listen(def,'billing',()=>{},{attempts:1})
    await assert.rejects(task,err=>{
      assert.equal(err.code,'INVALID_PAYLOAD')
      assertNoLeak(err,secrets,`INVALID_PAYLOAD em ${mode}`)
      return true
    })
  }

  // HANDLER_FAILED com payload válido contendo valores sensíveis.
  const validSecretPayload={order_id:'9223372036854775807',amount:'99999999.12345',note:'SECRET_AMOUNT_991'}
  const handlerSecrets=['9223372036854775807','99999999.12345','SECRET_AMOUNT_991']
  for(const mode of ['consume','listen']){
    const c=new TypesSession({items:[validSecretPayload],sig:signature(src)})
    const task=mode==='consume'
      ?postgres(c).consume(def,'billing',()=>{throw Error('SECRET_AMOUNT_991 99999999.12345')},{attempts:1})
      :postgres(c).listen(def,'billing',()=>{throw Error('SECRET_AMOUNT_991 99999999.12345')},{attempts:1})
    await assert.rejects(task,err=>{
      assert.equal(err.code,'HANDLER_FAILED')
      assertNoLeak(err,handlerSecrets,`HANDLER_FAILED em ${mode}`)
      return true
    })
  }
})

test('contract.check rejeita number não finito (NaN, Infinity, -Infinity)',()=>{
  const def=okSync(()=>event('order.settled','sales',{id:'number',order_id:'bigint',amount:'numeric'}),'event')
  for(const bad of [Number.NaN,Number.POSITIVE_INFINITY,Number.NEGATIVE_INFINITY]){
    assert.throws(()=>def.check({id:bad,order_id:'1',amount:'1.00'}),TypeError,
      `check() deve rejeitar number não finito ${bad}`)
  }
})

// ---------------------------------------------------------------------------
// 5. Mixed v1/v2 evolution
// ---------------------------------------------------------------------------

test('evolução mista v1 -> v2: consumidor v1 projeta estritamente {id, paid} em status, consume e listen (incluindo refresh ao vivo)',async()=>{
  const v1=okSync(()=>event('order.settled','sales',legacyFields),'event v1')
  const v2=okSync(()=>event('order.settled','sales',fullFields),'event v2')
  const v1Src=okSync(()=>onInsert('orders',v1),'onInsert v1')
  const v2Src=okSync(()=>onInsert('orders',v2),'onInsert v2')

  const legacyEvent={id:1,paid:true}
  const evolvedEvent={id:2,paid:true,order_id:'9223372036854775807',amount:'12345.6789'}

  // status e consume com consumidor v1 contra produtor v2.
  const c=new TypesSession({items:[legacyEvent,evolvedEvent],sig:signature(v2Src),allowedGroups:['inventory','audit']})
  const app=postgres(c)
  assert.deepEqual(
    await okRun(app.status(v1,'inventory'),'status v1 contra produtor v2'),
    {position:'0',latest:'2',pending:'2'}
  )

  const consumed=[]
  assert.equal(await okRun(app.consume(v1,'inventory',(data,id)=>{
    assert.deepEqual(Object.keys(data).sort(),['id','paid'])
    assert.equal('order_id' in data,false)
    assert.equal('amount' in data,false)
    consumed.push({id,data})
  }),'consume v1 evento 1'),true)
  assert.equal(await okRun(app.consume(v1,'inventory',(data,id)=>{
    assert.deepEqual(Object.keys(data).sort(),['id','paid'])
    assert.equal('order_id' in data,false)
    assert.equal('amount' in data,false)
    consumed.push({id,data})
  }),'consume v1 evento 2'),true)
  assert.deepEqual(consumed,[
    {id:'1',data:{id:1,paid:true}},
    {id:'2',data:{id:2,paid:true}}
  ])

  // listen ao vivo: inicia como produtor v1 e evolui para v2 enquanto o listener está ativo.
  const live=new TypesSession({items:[legacyEvent],sig:signature(v1Src),allowedGroups:['audit']})
  const liveSeen=[]
  const stop=new AbortController()
  await okRun(postgres(live).listen(v1,'audit',(data,id)=>{
    assert.deepEqual(Object.keys(data).sort(),['id','paid'])
    assert.equal('order_id' in data,false)
    assert.equal('amount' in data,false)
    liveSeen.push({id,data})
    if(id==='1'){
      live.signature=signature(v2Src)
      live.items.push(evolvedEvent)
      live.emit('notification',{channel:'k2_order.settled'})
    }else if(id==='2'){
      stop.abort()
    }
  },{signal:stop.signal}),'listen v1 com refresh ao vivo para v2')
  assert.deepEqual(liveSeen,[
    {id:'1',data:{id:1,paid:true}},
    {id:'2',data:{id:2,paid:true}}
  ])
  assert.equal(live.offsets.get('audit'),2)
  assert(live.sqlLog.filter(q=>q.op==='meta').length>=2,'listen deve reconsultar contract após evolução ao vivo')
})

test('evolução mista v1 -> v2: consumidor v1 falha fechado com INVALID_PAYLOAD se bigint ou numeric do produtor estiver corrompido',async()=>{
  const v1=okSync(()=>event('order.settled','sales',legacyFields),'event v1')
  const v2Src=okSync(()=>onInsert('orders',event('order.settled','sales',fullFields)),'onInsert v2')

  const corrupted=[
    ['order_id overflow',{id:1,paid:true,order_id:'9223372036854775808',amount:'12.50'}],
    ['order_id como number JS',{id:1,paid:true,order_id:9007199254740993,amount:'12.50'}],
    ['amount NaN',{id:1,paid:true,order_id:'1',amount:'NaN'}],
    ['amount -0.00',{id:1,paid:true,order_id:'1',amount:'-0.00'}],
    ['amount como number JS',{id:1,paid:true,order_id:'1',amount:12.5}]
  ]

  for(const [label,payload] of corrupted){
    for(const mode of ['consume','listen']){
      const c=new TypesSession({items:[payload],sig:signature(v2Src),allowedGroups:['inventory']})
      let called=false
      const task=mode==='consume'
        ?postgres(c).consume(v1,'inventory',()=>{called=true},{attempts:1})
        :postgres(c).listen(v1,'inventory',()=>{called=true},{attempts:1})
      await assert.rejects(task,{code:'INVALID_PAYLOAD',eventId:'1'},
        `${mode} v1 deve falhar fechado para ${label}`)
      assert.equal(called,false)
      assert.equal(c.offsets.get('inventory'),0)
      assert.equal(c.log.includes('ack'),false)
    }
  }
})

test('evolução mista v1 -> v2: consumidor v2 falha fechado em evento legado v1 e consome v2 com precisão/escala exatas',async()=>{
  const v2=okSync(()=>event('order.settled','sales',fullFields),'event v2')
  const v1Src=okSync(()=>onInsert('orders',event('order.settled','sales',legacyFields)),'onInsert v1')
  const v2Src=okSync(()=>onInsert('orders',v2),'onInsert v2')

  const legacyEvent={id:1,paid:true}
  const evolvedEvent={id:2,paid:true,order_id:'9223372036854775807',amount:'12345.6789'}

  // v2 contra produtor ainda em v1 falha com CONTRACT_MISMATCH antes de access/lock/register.
  const pre=new TypesSession({items:[legacyEvent],sig:signature(v1Src),allowedGroups:['billing']})
  await assert.rejects(postgres(pre).consume(v2,'billing',()=>{}),{code:'CONTRACT_MISMATCH'})
  assert.deepEqual(pre.log,['meta'])

  // v2 contra produtor v2 falha fechado na pos 1 (legado sem order_id/amount).
  for(const mode of ['consume','listen']){
    const c=new TypesSession({items:[legacyEvent,evolvedEvent],sig:signature(v2Src),allowedGroups:['billing']})
    let called=false
    const task=mode==='consume'
      ?postgres(c).consume(v2,'billing',()=>{called=true},{attempts:1})
      :postgres(c).listen(v2,'billing',()=>{called=true},{attempts:1})
    await assert.rejects(task,{code:'INVALID_PAYLOAD',eventId:'1'})
    assert.equal(called,false)
    assert.equal(c.offsets.get('billing'),0)
    assert.equal(c.log.includes('ack'),false)
  }

  // Grupo já em pos 1 consome pos 2 com precisão e escala exatas.
  for(const mode of ['consume','listen']){
    const c=new TypesSession({
      items:[legacyEvent,evolvedEvent],
      sig:signature(v2Src),
      allowedGroups:['billing'],
      offsets:new Map([['billing',1]])
    })
    const seen=[]
    const stop=new AbortController()
    if(mode==='consume'){
      assert.equal(await okRun(postgres(c).consume(v2,'billing',(data,id)=>{
        seen.push({id,data})
      }),'consume v2 pos 2'),true)
    }else{
      await okRun(postgres(c).listen(v2,'billing',(data,id)=>{
        seen.push({id,data})
        stop.abort()
      },{signal:stop.signal}),'listen v2 pos 2')
    }
    assert.deepEqual(seen,[{id:'2',data:{id:2,paid:true,order_id:'9223372036854775807',amount:'12345.6789'}}])
    assert.equal(c.offsets.get('billing'),2)
  }
})

// ---------------------------------------------------------------------------
// 6. checkEvolution() for bigint and numeric
// ---------------------------------------------------------------------------

test('checkEvolution aprova adição de bigint/numeric para consumidor v1 e emite DEPLOY_ORDER para consumidor v2',()=>{
  const v1=okSync(()=>event('order.settled','sales',legacyFields),'event v1')
  const v2=okSync(()=>event('order.settled','sales',fullFields),'event v2')

  const pure=okSync(()=>checkEvolution(v1,v2,[{team:'inventory',contract:v1}]),'checkEvolution adição v1')
  assert.equal(pure.compatible,true)
  assert.deepEqual(pure.issues,[])

  const ordered=okSync(()=>checkEvolution(v1,v2,[
    {team:'inventory',contract:v1},
    {team:'billing',contract:v2}
  ]),'checkEvolution adição v2')
  assert.equal(ordered.compatible,true)
  const warnings=ordered.issues.filter(i=>i.code==='DEPLOY_ORDER')
  assert.equal(warnings.length,2)
  assert.deepEqual(warnings.map(w=>w.field).sort(),['amount','order_id'])
  assert(warnings.every(w=>w.severity==='warning'&&namesTeam(w,'billing')))
  assert(!ordered.issues.some(i=>namesTeam(i,'inventory')))
})

test('checkEvolution bloqueia todas as trocas incompatíveis entre number, bigint, numeric, string e boolean',()=>{
  for(const from of ALL_TYPES){
    for(const to of ALL_TYPES){
      if(from===to)continue
      const cur=okSync(()=>event('order.settled','sales',{value:from}),`event ${from}`)
      const nxt=okSync(()=>event('order.settled','sales',{value:to}),`event ${to}`)
      const report=okSync(()=>checkEvolution(cur,nxt,[{team:'billing',contract:cur}]),`checkEvolution ${from} -> ${to}`)
      assert.equal(report.compatible,false,`${from} -> ${to} deve ser incompatível`)
      assert(
        report.issues.some(i=>i.code==='TYPE_MISMATCH'&&i.severity==='error'&&i.field==='value'),
        `${from} -> ${to} deve reportar TYPE_MISMATCH`
      )
    }
  }
})

test('checkEvolution detecta UNIT_MISMATCH e EXAMPLE_MISMATCH de precisão e escala sem vazar amostras',()=>{
  const v1=okSync(()=>event('order.settled','sales',{order_id:'bigint',amount:'numeric'}),'event v1')
  const v2=okSync(()=>event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'}),'event v2')
  const billing=okSync(()=>event('order.settled','sales',{order_id:'bigint',amount:'numeric'}),'billing')
  const inventory=okSync(()=>event('order.settled','sales',{order_id:'bigint'}),'inventory')

  // UNIT_MISMATCH no produtor (BRL -> USD).
  const prodUnit=okSync(()=>checkEvolution(v1,v2,[
    {team:'inventory',contract:inventory},
    {team:'billing',contract:billing,units:{amount:'BRL'}}
  ],{
    currentUnits:{amount:'BRL'},
    nextUnits:{amount:'USD'}
  }),'UNIT_MISMATCH produtor')
  assert.equal(prodUnit.compatible,false)
  assert(prodUnit.issues.some(i=>i.code==='UNIT_MISMATCH'&&i.severity==='error'&&i.field==='amount'))

  // UNIT_MISMATCH no consumidor.
  const consUnit=okSync(()=>checkEvolution(v1,v2,[
    {team:'inventory',contract:inventory},
    {team:'billing',contract:billing,units:{amount:'USD'}}
  ],{
    currentUnits:{amount:'BRL'},
    nextUnits:{amount:'BRL'}
  }),'UNIT_MISMATCH consumidor')
  assert.equal(consUnit.compatible,false)
  assert(consUnit.issues.some(i=>i.code==='UNIT_MISMATCH'&&i.severity==='error'&&i.field==='amount'&&namesTeam(i,'billing')))
  assert(!consUnit.issues.some(i=>namesTeam(i,'inventory')))

  // UNIT_MISMATCH para campo bigint.
  const bigintUnit=okSync(()=>checkEvolution(v1,v2,[
    {team:'billing',contract:billing,units:{order_id:'seq.global'}}
  ],{
    currentUnits:{order_id:'seq.tenant'},
    nextUnits:{order_id:'seq.global'}
  }),'UNIT_MISMATCH bigint')
  assert.equal(bigintUnit.compatible,false)
  assert(bigintUnit.issues.some(i=>i.code==='UNIT_MISMATCH'&&i.severity==='error'&&i.field==='order_id'))

  // EXAMPLE_MISMATCH por mudança de precisão ('9007199254740992' vs '9007199254740993') e escala ('42.50' vs '42.5').
  const precisionReport=okSync(()=>checkEvolution(v1,v2,[
    {team:'billing',contract:billing,expected:{order_id:'9007199254740992',amount:'42.50'}}
  ],{
    currentSample:{order_id:'9007199254740992',amount:'42.50'},
    nextSample:{order_id:'9007199254740993',amount:'42.5',paid:true}
  }),'EXAMPLE_MISMATCH precisão e escala')
  assert.equal(precisionReport.compatible,false)
  assert(precisionReport.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.field==='order_id'))
  assert(precisionReport.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.field==='amount'))
  const serialized=JSON.stringify(precisionReport)
  for(const secret of ['9007199254740992','9007199254740993','42.50','42.5']){
    assert(!serialized.includes(secret),`relatório EXAMPLE_MISMATCH vazou "${secret}"`)
  }

  // EXAMPLE_MISMATCH apenas contra consumer.expected.
  const expReport=okSync(()=>checkEvolution(v1,v2,[
    {team:'inventory',contract:inventory,expected:{order_id:'9007199254740992'}},
    {team:'billing',contract:billing,expected:{order_id:'9007199254740992',amount:'42.5'}}
  ],{
    currentSample:{order_id:'9007199254740992',amount:'42.50'},
    nextSample:{order_id:'9007199254740992',amount:'42.50',paid:true}
  }),'EXAMPLE_MISMATCH consumer.expected')
  assert.equal(expReport.compatible,false)
  assert(expReport.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.field==='amount'&&namesTeam(i,'billing')))
  assert(!expReport.issues.some(i=>namesTeam(i,'inventory')))
  const expSerialized=JSON.stringify(expReport)
  for(const secret of ['9007199254740992','42.50','42.5']){
    assert(!expSerialized.includes(secret),`relatório consumer.expected vazou "${secret}"`)
  }
})

test('checkEvolution rejeita amostras inválidas para bigint e numeric com INVALID_SOURCE/INVALID_CONSUMER sem vazar valores',()=>{
  const v1=okSync(()=>event('order.settled','sales',{order_id:'bigint',amount:'numeric'}),'event v1')
  const v2=okSync(()=>event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'}),'event v2')

  const invalidSamples=[
    [{order_id:'9223372036854775808',amount:'1.00'},['9223372036854775808']],
    [{order_id:'12.5',amount:'1.00'},['12.5']],
    [{order_id:'1',amount:'NaN'},['NaN']],
    [{order_id:'1',amount:'Infinity'},['Infinity']],
    [{order_id:'1',amount:'-0.00'},['-0.00']],
    [{order_id:'1',amount:42.5},['42.5']],
    [{order_id:1n,amount:'1.00'},[]]
  ]

  for(const [sample,secrets] of invalidSamples){
    assert.throws(
      ()=>checkEvolution(v1,v2,[],{currentSample:sample}),
      err=>{
        assert.equal(err.code,'INVALID_SOURCE')
        assertNoLeak(err,secrets,'checkEvolution currentSample inválido')
        return true
      }
    )
    assert.throws(
      ()=>checkEvolution(v1,v2,[],{nextSample:sample}),
      err=>{
        assert.equal(err.code,'INVALID_SOURCE')
        assertNoLeak(err,secrets,'checkEvolution nextSample inválido')
        return true
      }
    )
    assert.throws(
      ()=>checkEvolution(v1,v2,[{team:'billing',contract:v1,expected:sample}]),
      err=>{
        assert.equal(err.code,'INVALID_CONSUMER')
        assertNoLeak(err,secrets,'checkEvolution consumer.expected inválido')
        return true
      }
    )
  }
})

// ---------------------------------------------------------------------------
// 7. Public frozen contract without SDK runtime
// ---------------------------------------------------------------------------

test('contrato público congelado sem runtime do SDK funciona em status, consume e listen',async()=>{
  const sig=sigFor('orders','order.settled','sales',frozenPublic.fields)
  const item={order_id:'9007199254740993',amount:'1234.50',paid:true}

  const c=new TypesSession({items:[item],sig,allowedGroups:['inventory','audit']})
  const app=postgres(c)

  assert.deepEqual(
    await okRun(app.status(frozenPublic,'inventory'),'status contrato congelado'),
    {position:'0',latest:'1',pending:'1'}
  )

  const consumed=[]
  assert.equal(await okRun(app.consume(frozenPublic,'inventory',(data,id)=>{
    consumed.push({id,data})
  }),'consume contrato congelado'),true)
  assert.deepEqual(consumed,[{id:'1',data:item}])

  const listened=[]
  const stop=new AbortController()
  await okRun(app.listen(frozenPublic,'audit',(data,id)=>{
    listened.push({id,data})
    stop.abort()
  },{signal:stop.signal}),'listen contrato congelado')
  assert.deepEqual(listened,[{id:'1',data:item}])

  for(const {sql} of c.sqlLog.filter(q=>q.op==='meta')){
    assert.match(sql,/"k2_order\.settled"\.contract\b/i)
    assert.doesNotMatch(sql,/"k2_order\.settled"\.meta\b/i)
  }
})

test('contrato público congelado é bloqueado com INVALID_SOURCE em todas as operações administrativas e previews',async()=>{
  const c=new TypesSession({items:[],sig:sigFor('orders','order.settled','sales',frozenPublic.fields),canReadMeta:true})
  const app=postgres(c)

  for(const [label,fn] of [
    ['preview',()=>preview(frozenPublic)],
    ['previewEvolve',()=>previewEvolve(frozenPublic)],
    ['previewPrune',()=>previewPrune(frozenPublic)],
    ['previewResetToFloor',()=>previewResetToFloor(frozenPublic,'inventory')],
    ['previewGrant',()=>previewGrant(frozenPublic,'inventory','reader_role')],
    ['previewRevoke',()=>previewRevoke(frozenPublic,'inventory','reader_role')]
  ]){
    assert.throws(fn,{code:'INVALID_SOURCE'},`${label} deve bloquear contrato público congelado`)
  }

  for(const [label,run] of [
    ['apply',()=>app.apply(frozenPublic)],
    ['evolve',()=>app.evolve(frozenPublic)],
    ['prune',()=>app.prune(frozenPublic)],
    ['resetToFloor',()=>app.resetToFloor(frozenPublic,'inventory')],
    ['grant',()=>app.grant(frozenPublic,'inventory','reader_role')],
    ['revoke',()=>app.revoke(frozenPublic,'inventory','reader_role')]
  ]){
    await assert.rejects(run,{code:'INVALID_SOURCE'},`${label} deve bloquear contrato público congelado`)
  }

  assert.equal(c.log.length,0,'nenhuma query pode ser executada com contrato público congelado')
})

test('tipo divergente contra view contract (bigint vs number, numeric vs string, etc.) falha com CONTRACT_MISMATCH antes de access, lock ou register',async()=>{
  const sig=sigFor('orders','order.settled','sales',frozenPublic.fields)
  const mismatched=[
    ['order_id number vs bigint',Object.freeze({topic:'order.settled',owner:'sales',fields:Object.freeze({order_id:'number',amount:'numeric',paid:'boolean'})})],
    ['order_id numeric vs bigint',Object.freeze({topic:'order.settled',owner:'sales',fields:Object.freeze({order_id:'numeric',amount:'numeric',paid:'boolean'})})],
    ['order_id string vs bigint',Object.freeze({topic:'order.settled',owner:'sales',fields:Object.freeze({order_id:'string',amount:'numeric',paid:'boolean'})})],
    ['amount string vs numeric',Object.freeze({topic:'order.settled',owner:'sales',fields:Object.freeze({order_id:'bigint',amount:'string',paid:'boolean'})})],
    ['amount number vs numeric',Object.freeze({topic:'order.settled',owner:'sales',fields:Object.freeze({order_id:'bigint',amount:'number',paid:'boolean'})})],
    ['amount bigint vs numeric',Object.freeze({topic:'order.settled',owner:'sales',fields:Object.freeze({order_id:'bigint',amount:'bigint',paid:'boolean'})})]
  ]

  for(const [label,badContract] of mismatched){
    for(const mode of ['status','consume','listen']){
      const c=new TypesSession({items:[],sig,allowedGroups:['inventory']})
      const app=postgres(c)
      let called=false
      const task=mode==='status'
        ?app.status(badContract,'inventory')
        :mode==='consume'
          ?app.consume(badContract,'inventory',()=>{called=true})
          :app.listen(badContract,'inventory',()=>{called=true})
      await assert.rejects(task,{code:'CONTRACT_MISMATCH'},`${mode} deve falhar com CONTRACT_MISMATCH para ${label}`)
      assert.equal(called,false)
      assert.deepEqual(c.log,['meta'])
      assert.equal(c.log.includes('access'),false)
      assert.equal(c.log.includes('lock'),false)
      assert.equal(c.log.includes('register'),false)
    }
  }
})
