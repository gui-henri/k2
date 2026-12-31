import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {
  event,
  onInsert,
  postgres,
  preview,
  previewEvolve,
  previewGrant,
  previewRevoke,
  previewPrune,
  previewResetToFloor,
  checkEvolution
}=pg
const {
  migration,
  evolution,
  signature,
  publicSignature,
  grantConsumer,
  revokeConsumer,
  pruneEvents,
  resetCursorToFloor
}=pgMigration

const v1Fields={id:'number',paid:'boolean'}
const v2Fields={id:'number',paid:'boolean',currency:'string'}
const typedFields={id:'number',paid:'boolean',order_id:'bigint',amount:'numeric'}

const publicV1=event('order.changed','sales',v1Fields)
const publicV2=event('order.changed','sales',v2Fields)
const publicTyped=event('order.settled','sales',typedFields)

const INVALID_OPERATIONS=['truncate','UPDATE','DELETE','',null,123,{},'__proto__','toString','constructor']

function hex(text){
  return Buffer.from(text,'utf8').toString('hex')
}

function escapeRegex(text){
  return text.replace(/[.*+?^${}()|[\]\\]/g,'\\$&')
}

function okSync(fn,label){
  try{return fn()}
  catch(e){assert.fail(`${label}: lançou ${e?.code??e?.message??e}`)}
}

async function okRun(promise,label){
  try{return await promise}
  catch(e){assert.fail(`${label}: rejeitou com ${e?.code??e?.message??e}`)}
}

function assertHasExports(){
  assert.equal(typeof pg.onUpdate,'function','pg.onUpdate deve ser uma função')
  assert.equal(typeof pg.onDelete,'function','pg.onDelete deve ser uma função')
}

function makeSource(op,table,def){
  assertHasExports()
  if(op==='insert')return okSync(()=>onInsert(table,def),`onInsert(${table})`)
  if(op==='update')return okSync(()=>pg.onUpdate(table,def),`onUpdate(${table})`)
  return okSync(()=>pg.onDelete(table,def),`onDelete(${table})`)
}

function expectedSig(table,topic,owner,fields,op='insert'){
  const sorted=Object.entries(fields).sort(([a],[b])=>a<b?-1:a>b?1:0)
  if(op==='insert')return JSON.stringify([1,table,topic,owner,sorted])
  return JSON.stringify([2,table,topic,owner,sorted,op])
}

function expectedPubSig(topic,owner,fields,op='insert'){
  const sorted=Object.entries(fields).sort(([a],[b])=>a<b?-1:a>b?1:0)
  if(op==='insert')return JSON.stringify([1,topic,owner,sorted])
  return JSON.stringify([2,topic,owner,sorted,op])
}

function extractCapture(sql){
  const m=sql.match(/create\s+(?:or\s+replace\s+)?function\s+"[^"]+"\.capture\(\)[\s\S]*?as\s+(\$[a-z0-9_]*\$)([\s\S]*?)\1\s*;/i)
  assert(m,'função capture() ausente no DDL')
  return {full:m[0],body:m[2]}
}

function assertSafeCaptureSecurity(sql,schema,rowAlias){
  const {full,body}=extractCapture(sql)
  assert.match(full,/\bsecurity\s+definer\b/i)
  assert.match(full,/\bset\s+search_path\s*=\s*pg_catalog\b/i)
  assert.doesNotMatch(full,/\bset\s+search_path\s*=\s*pg_catalog\s*,/i,'search_path de capture() deve conter apenas pg_catalog')
  assert.doesNotMatch(full,/\bpg_temp\b/i,'capture() SECURITY DEFINER não pode incluir pg_temp')
  assert.match(sql,new RegExp(`revoke\\s+execute\\s+on\\s+function\\s+${escapeRegex(schema)}\\.capture\\(\\)\\s+from\\s+public\\s*;`,'i'))
  assert.doesNotMatch(full,/to_jsonb\s*\(\s*(?:new|old)\s*\)|row_to_json\s*\(\s*(?:new|old)\s*\)/i)
  if(rowAlias==='NEW'){
    assert.doesNotMatch(full,/\bOLD\."[^"]+"/i,'capture() de INSERT/UPDATE não pode referenciar OLD."..."')
  }else{
    assert.doesNotMatch(full,/\bNEW\."[^"]+"/i,'capture() de DELETE não pode referenciar NEW."..."')
  }
  return {full,body}
}

function assertNumericGuardBeforeHead(body,rowAlias,col,schema){
  const guardPattern=new RegExp(
    `if\\s*\\(\\s*${rowAlias}\\."${escapeRegex(col)}"\\s*\\)::pg_catalog\\.text\\s+in\\s*\\(\\s*'NaN'\\s*,\\s*'Infinity'\\s*,\\s*'-Infinity'\\s*\\)\\s+then\\s+raise\\s+exception\\s+using\\s+errcode\\s*=\\s*'22P02'\\s*,\\s*message\\s*=\\s*'INVALID_NUMERIC'\\s*;\\s*end\\s+if\\s*;`,
    'i'
  )
  const guardMatch=body.match(guardPattern)
  assert(guardMatch,`guarda INVALID_NUMERIC (22P02) ausente para ${rowAlias}."${col}"`)
  const headPattern=new RegExp(`update\\s+${escapeRegex(schema)}\\.head\\s+set\\s+pos\\s*=\\s*pos\\s*\\+\\s*1`,'i')
  const headMatch=body.match(headPattern)
  assert(headMatch,`update ${schema}.head set pos=pos+1 ausente em capture()`)
  assert(guardMatch.index<headMatch.index,
    `guarda INVALID_NUMERIC para ${rowAlias}."${col}" deve ocorrer ANTES de update ${schema}.head`)
}

function assertNoLeak(err,secrets,label){
  const msg=String(err?.message??'')
  const serialized=JSON.stringify(err)
  for(const secret of secrets){
    assert(!msg.includes(secret),`${label}: mensagem vazou "${secret}"`)
    assert(!serialized.includes(secret),`${label}: erro serializado vazou "${secret}"`)
  }
}

function namesTeam(issue,team){
  return issue?.team===team||(Array.isArray(issue?.teams)&&issue.teams.includes(team))
}

function isInvalidSource(err){
  return err?.code==='INVALID_SOURCE'
}

class MutationSession extends EventEmitter {
  constructor({
    items=[],
    floor=0,
    sig,
    contractRow,
    allowedGroups=['inventory','billing','audit'],
    offsets=new Map(),
    canReadMeta=false
  }={}){
    super()
    this.items=items.slice()
    this.floor=floor
    this.signature=sig
    this.contractRow=contractRow
    this.allowedGroups=new Set(allowedGroups)
    this.offsets=new Map(offsets)
    this.canReadMeta=canReadMeta
    this.log=[]
    this.sqlLog=[]
    this.resets=[]
    this.lastPruned='0'
    this.lastReset=null
    this.fail=null
    this.code=null
    this.failMessage='PRIVATE_SECRET_VALUE_9876'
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
        if(!this.canReadMeta)throw Object.assign(Error('permission denied for table meta PRIVATE_SECRET_VALUE_9876'),{code:'42501'})
        rows=[{signature:this.signature}]
      }else if(/\.contract\b/i.test(sql)){
        if(this.contractRow!==undefined){
          rows=[{contract:this.contractRow}]
        }else{
          const contract=JSON.parse(this.signature)
          contract.splice(1,1)
          rows=[{contract}]
        }
      }
    }
    if(op==='access')rows=[{ok:this.allowedGroups.has(g)}]
    if(op==='lock')rows=[{ok:true}]
    if(op==='unlock')rows=[{ok:true}]
    if(op==='register'&&!this.offsets.has(g))this.offsets.set(g,0)
    if(op==='prune'){
      const prev=this.floor
      const nextFloor=Math.min(this.items.length,Math.max(this.floor,this.items.length))
      this.floor=nextFloor
      this.lastPruned=String(nextFloor-prev)
    }
    if(op==='prune_result'){
      rows=[{
        deleted:this.lastPruned,
        floor:String(this.floor),
        latest:String(this.items.length),
        retained:String(this.items.length-this.floor)
      }]
    }
    if(op==='reset'){
      const m=sql.match(/target_group text := convert_from\(decode\('([0-9a-f]+)','hex'\),'UTF8'\)/i)
      const grp=m?Buffer.from(m[1],'hex').toString('utf8'):''
      const fromPos=this.offsets.get(grp)??0
      if(fromPos>=this.floor){
        this.lastReset={from_pos:String(fromPos),to_pos:String(fromPos),skipped:'0',reset_done:'false'}
      }else{
        const skipped=this.floor-fromPos
        this.offsets.set(grp,this.floor)
        this.resets.push({grp,fromPos,toPos:this.floor,skipped})
        this.lastReset={from_pos:String(fromPos),to_pos:String(this.floor),skipped:String(skipped),reset_done:'true'}
      }
    }
    if(op==='reset_result'){
      rows=this.lastReset?[this.lastReset]:[]
    }
    if(op==='retention'){
      if(args.length===0){
        rows=[{
          floor:String(this.floor),
          latest:String(this.items.length),
          retained:String(this.items.length-this.floor)
        }]
      }else{
        rows=[{
          floor:String(this.floor),
          latest:String(this.items.length),
          retained:String(this.items.length-this.floor),
          position:String(pos),
          expired:String(Math.max(0,this.floor-pos))
        }]
      }
    }
    if(op==='status'){
      rows=[{
        position:String(pos),
        latest:String(this.items.length),
        pending:String(this.items.length-pos)
      }]
    }
    if(op==='read'){
      const start=Number(args[0])
      const limit=Number(args[1])
      if(start<this.floor){
        rows=[{floor:String(this.floor),id:null,payload:null}]
      }else{
        const slice=this.items.slice(start,start+limit)
        if(!slice.length){
          rows=[{floor:String(this.floor),id:null,payload:null}]
        }else{
          rows=slice.map((payload,i)=>({
            floor:String(this.floor),
            id:String(start+i+1),
            payload
          }))
        }
      }
    }
    if(op==='ack'&&this.allowedGroups.has(g)&&String(pos)===args[1]){
      this.offsets.set(g,Number(args[2]))
      rows=[{pos:args[2]}]
    }
    return {rows}
  }
}

// ---------------------------------------------------------------------------
// 1. Exports, criação de fontes e rejeição de objetos forjados / operation inválida
// ---------------------------------------------------------------------------

test('exports onUpdate e onDelete existem e fontes retornam operation congelada (inclusive onInsert)',()=>{
  assertHasExports()
  const ins=okSync(()=>onInsert('orders',publicV1),'onInsert')
  const upd=okSync(()=>pg.onUpdate('orders',publicV1),'onUpdate')
  const del=okSync(()=>pg.onDelete('orders',publicV1),'onDelete')

  for(const [src,expectedOp] of [[ins,'insert'],[upd,'update'],[del,'delete']]){
    assert.equal(Object.isFrozen(src),true,`fonte ${expectedOp} deve ser congelada`)
    assert.equal(src.table,'orders')
    assert.equal(src.topic,'order.changed')
    assert.equal(src.owner,'sales')
    assert.deepEqual(src.fields,v1Fields)
    assert.equal(src.operation,expectedOp)
  }

  // Compatibilidade legada: passar fonte existente criada por onInsert/onUpdate/onDelete continua aceito.
  const reInsFromUpd=okSync(()=>onInsert('orders_v2',upd),'onInsert a partir de onUpdate')
  const reInsFromDel=okSync(()=>onInsert('orders_v3',del),'onInsert a partir de onDelete')
  const reUpdFromIns=okSync(()=>pg.onUpdate('orders_v4',ins),'onUpdate a partir de onInsert')
  const reDelFromUpd=okSync(()=>pg.onDelete('orders_v5',upd),'onDelete a partir de onUpdate')

  assert.equal(reInsFromUpd.table,'orders_v2')
  assert.equal(reInsFromUpd.operation,'insert')
  assert.equal(reInsFromDel.table,'orders_v3')
  assert.equal(reInsFromDel.operation,'insert')
  assert.equal(reUpdFromIns.table,'orders_v4')
  assert.equal(reUpdFromIns.operation,'update')
  assert.equal(reDelFromUpd.table,'orders_v5')
  assert.equal(reDelFromUpd.operation,'delete')
})

test('objetos forjados com operation são rejeitados com INVALID_SOURCE em todas as APIs públicas e de runtime',async()=>{
  assertHasExports()
  const realUpd=makeSource('update','orders',publicV1)
  const forged=[
    {...publicV1,operation:'update'},
    {...publicV1,operation:'delete'},
    {...publicV1,operation:'insert'},
    {topic:'order.changed',owner:'sales',fields:{...v1Fields},operation:'delete'},
    {...realUpd},
    {...realUpd,operation:'update'}
  ]

  const session=new MutationSession({sig:expectedSig('orders','order.changed','sales',v1Fields,'update'),canReadMeta:true})
  const app=postgres(session)

  for(const bad of forged){
    assert.throws(()=>onInsert('orders',bad),isInvalidSource,'onInsert deve rejeitar objeto forjado')
    assert.throws(()=>pg.onUpdate('orders',bad),isInvalidSource,'onUpdate deve rejeitar objeto forjado')
    assert.throws(()=>pg.onDelete('orders',bad),isInvalidSource,'onDelete deve rejeitar objeto forjado')

    assert.throws(()=>preview(bad),isInvalidSource)
    assert.throws(()=>previewEvolve(bad),isInvalidSource)
    assert.throws(()=>previewGrant(bad,'inventory','reader_role'),isInvalidSource)
    assert.throws(()=>previewRevoke(bad,'inventory','reader_role'),isInvalidSource)
    assert.throws(()=>previewPrune(bad),isInvalidSource)
    assert.throws(()=>previewResetToFloor(bad,'inventory'),isInvalidSource)

    assert.throws(()=>checkEvolution(bad,publicV2),isInvalidSource)
    assert.throws(()=>checkEvolution(publicV1,bad),isInvalidSource)

    await assert.rejects(app.status(bad,'inventory'),isInvalidSource)
    await assert.rejects(app.consume(bad,'inventory',()=>{}),isInvalidSource)
    await assert.rejects(app.listen(bad,'inventory',()=>{}),isInvalidSource)
    await assert.rejects(app.retention(bad),isInvalidSource)
    await assert.rejects(app.retention(bad,'inventory'),isInvalidSource)
  }

  assert.equal(session.log.length,0,'nenhuma query deve rodar para objetos forjados')
})

test('funções de pg-migration aceitam insert/update/delete/undefined e rejeitam operation inválida com INVALID_SOURCE',()=>{
  const base={table:'orders',topic:'order.changed',owner:'sales',fields:{...v1Fields}}

  for(const op of [undefined,'insert','update','delete']){
    const s=op===undefined?{...base}:{...base,operation:op}
    const pub=op===undefined?{topic:base.topic,owner:base.owner,fields:{...v1Fields}}:{topic:base.topic,owner:base.owner,fields:{...v1Fields},operation:op}
    okSync(()=>signature(s),`signature(${String(op)})`)
    okSync(()=>publicSignature(pub),`publicSignature(${String(op)})`)
    okSync(()=>migration(s),`migration(${String(op)})`)
    okSync(()=>evolution(s),`evolution(${String(op)})`)
    okSync(()=>grantConsumer(s,'inventory','reader_role'),`grantConsumer(${String(op)})`)
    okSync(()=>revokeConsumer(s,'inventory','reader_role'),`revokeConsumer(${String(op)})`)
    okSync(()=>pruneEvents(s),`pruneEvents(${String(op)})`)
    okSync(()=>resetCursorToFloor(s,'inventory'),`resetCursorToFloor(${String(op)})`)
  }

  for(const badOp of INVALID_OPERATIONS){
    const label=typeof badOp==='object'&&badOp!==null?'{}':String(badOp)
    const badSrc={...base,operation:badOp}
    const badPub={topic:base.topic,owner:base.owner,fields:{...v1Fields},operation:badOp}
    assert.throws(()=>signature(badSrc),isInvalidSource,`signature deve rejeitar operation=${label}`)
    assert.throws(()=>publicSignature(badPub),isInvalidSource,`publicSignature deve rejeitar operation=${label}`)
    assert.throws(()=>migration(badSrc),isInvalidSource,`migration deve rejeitar operation=${label}`)
    assert.throws(()=>evolution(badSrc),isInvalidSource,`evolution deve rejeitar operation=${label}`)
    assert.throws(()=>grantConsumer(badSrc,'inventory','reader_role'),isInvalidSource,`grantConsumer deve rejeitar operation=${label}`)
    assert.throws(()=>revokeConsumer(badSrc,'inventory','reader_role'),isInvalidSource,`revokeConsumer deve rejeitar operation=${label}`)
    assert.throws(()=>pruneEvents(badSrc),isInvalidSource,`pruneEvents deve rejeitar operation=${label}`)
    assert.throws(()=>resetCursorToFloor(badSrc,'inventory'),isInvalidSource,`resetCursorToFloor deve rejeitar operation=${label}`)
  }
})

// ---------------------------------------------------------------------------
// 2. Formato de assinatura (signature e publicSignature)
// ---------------------------------------------------------------------------

test('signature e publicSignature preservam formato 1 para insert/omitido e usam formato 2 para update/delete',()=>{
  assertHasExports()
  const baseNoOp={table:'orders',topic:'order.changed',owner:'sales',fields:{paid:'boolean',id:'number'}}
  const pubNoOp={topic:'order.changed',owner:'sales',fields:{paid:'boolean',id:'number'}}

  const ins=makeSource('insert','orders',publicV1)
  const upd=makeSource('update','orders',publicV1)
  const del=makeSource('delete','orders',publicV1)

  const reorderedUpd=makeSource('update','orders',event('order.changed','sales',{paid:'boolean',id:'number'}))
  const reorderedDel=makeSource('delete','orders',event('order.changed','sales',{paid:'boolean',id:'number'}))

  // Formato 1 (insert e operation omitida).
  assert.equal(okSync(()=>signature(baseNoOp),'signature omitida'),expectedSig('orders','order.changed','sales',v1Fields,'insert'))
  assert.equal(okSync(()=>publicSignature(pubNoOp),'publicSignature omitida'),expectedPubSig('order.changed','sales',v1Fields,'insert'))
  assert.equal(okSync(()=>signature(ins),'signature insert'),expectedSig('orders','order.changed','sales',v1Fields,'insert'))
  assert.equal(okSync(()=>publicSignature(ins),'publicSignature insert'),expectedPubSig('order.changed','sales',v1Fields,'insert'))
  assert.equal(JSON.parse(signature(ins)).length,5)
  assert.equal(JSON.parse(publicSignature(ins)).length,4)
  assert.equal(JSON.parse(signature(ins))[0],1)
  assert.equal(JSON.parse(publicSignature(ins))[0],1)

  // Formato 2 (update e delete).
  for(const [src,op] of [[upd,'update'],[del,'delete']]){
    const sigStr=okSync(()=>signature(src),`signature ${op}`)
    const pubStr=okSync(()=>publicSignature(src),`publicSignature ${op}`)
    assert.equal(sigStr,expectedSig('orders','order.changed','sales',v1Fields,op))
    assert.equal(pubStr,expectedPubSig('order.changed','sales',v1Fields,op))
    const parsedSig=JSON.parse(sigStr)
    const parsedPub=JSON.parse(pubStr)
    assert.equal(parsedSig.length,6)
    assert.equal(parsedPub.length,5)
    assert.equal(parsedSig[0],2)
    assert.equal(parsedPub[0],2)
    assert.equal(parsedSig[5],op)
    assert.equal(parsedPub[4],op)
  }

  // Remover índice 1 (table) de signature produz exatamente publicSignature para insert, update e delete.
  for(const src of [ins,upd,del]){
    const arr=JSON.parse(signature(src))
    arr.splice(1,1)
    assert.deepEqual(arr,JSON.parse(publicSignature(src)))
  }

  // Diferenças entre operações mesmo com mesmo (table, topic, owner, fields).
  assert.equal(new Set([signature(ins),signature(upd),signature(del)]).size,3)
  assert.equal(new Set([publicSignature(ins),publicSignature(upd),publicSignature(del)]).size,3)

  // Ordem de chaves em fields não altera signature nem publicSignature.
  assert.equal(signature(upd),signature(reorderedUpd))
  assert.equal(publicSignature(upd),publicSignature(reorderedUpd))
  assert.equal(signature(del),signature(reorderedDel))
  assert.equal(publicSignature(del),publicSignature(reorderedDel))
})

// ---------------------------------------------------------------------------
// 3. DDL de migration
// ---------------------------------------------------------------------------

test('migration de onUpdate e onDelete gera trigger, tgtype, projeção NEW/OLD, guarda numeric antes de head++ e invariantes de segurança',()=>{
  assertHasExports()
  const schema='"k2_order.settled"'
  const updSrc=makeSource('update','orders',publicTyped)
  const delSrc=makeSource('delete','orders',publicTyped)

  // onUpdate
  {
    const sql=okSync(()=>migration(updSrc),'migration(onUpdate)')
    assert.match(sql,/create\s+constraint\s+trigger\s+"k2_order\.settled"\s+after\s+update\s+on\s+public\."orders"\s+deferrable\s+initially\s+deferred\s+for\s+each\s+row\s+execute\s+function\s+"k2_order\.settled"\.capture\(\)\s*;/i)
    assert.doesNotMatch(sql,/\bupdate\s+of\b/i,'trigger de UPDATE não deve usar UPDATE OF')
    assert.match(sql,/t\.tgrelid\s*=\s*target/i)
    assert.match(sql,/t\.tgdeferrable/i)
    assert.match(sql,/t\.tginitdeferred/i)
    assert.match(sql,/t\.tgenabled\s+in\s*\(\s*'O'\s*,\s*'A'\s*\)/i)
    assert.match(sql,/t\.tgtype\s*=\s*17\b/i)

    const {body}=assertSafeCaptureSecurity(sql,schema,'NEW')
    assertNumericGuardBeforeHead(body,'NEW','amount',schema)
    const obj=body.match(/pg_catalog\.jsonb_build_object\(([\s\S]*?)\)\s*\)\s*;/i)
    assert(obj,'jsonb_build_object ausente em capture() de onUpdate')
    assert.match(obj[1],/'order_id'\s*,\s*\(NEW\."order_id"\)::pg_catalog\.text/i)
    assert.match(obj[1],/'amount'\s*,\s*\(NEW\."amount"\)::pg_catalog\.text/i)
    assert.match(obj[1],/'id'\s*,\s*NEW\."id"/i)
    assert.match(obj[1],/'paid'\s*,\s*NEW\."paid"/i)
    assert.doesNotMatch(obj[1],/\(NEW\."(?:id|paid)"\)::pg_catalog\.text/i)

    assert.match(sql,/revoke\s+all\s+on\s+schema\s+"k2_order\.settled"\s+from\s+public\s*;/i)
    assert.match(sql,/alter\s+table\s+"k2_order\.settled"\.progress\s+enable\s+row\s+level\s+security\s*;/i)
    assert.match(sql,/alter\s+table\s+"k2_order\.settled"\.consumers\s+enable\s+row\s+level\s+security\s*;/i)
    assert.match(sql,/create\s+view\s+"k2_order\.settled"\.contract\s+with\s*\(\s*security_invoker\s*=\s*false\s*\)/i)
    assert.match(sql,/create\s+table\s+"k2_order\.settled"\.resets\b/i)
    assert.match(sql,/floor\s+bigint\s+not\s+null\s+default\s+0\s+check\s*\(\s*floor>=0\s+and\s+floor<=pos\s*\)/i)
    assert(sql.includes(hex(expectedSig('orders','order.settled','sales',typedFields,'update'))),
      'migration de onUpdate deve embutir expected em hex formato 2')
  }

  // onDelete
  {
    const sql=okSync(()=>migration(delSrc),'migration(onDelete)')
    assert.match(sql,/create\s+constraint\s+trigger\s+"k2_order\.settled"\s+after\s+delete\s+on\s+public\."orders"\s+deferrable\s+initially\s+deferred\s+for\s+each\s+row\s+execute\s+function\s+"k2_order\.settled"\.capture\(\)\s*;/i)
    assert.match(sql,/t\.tgrelid\s*=\s*target/i)
    assert.match(sql,/t\.tgdeferrable/i)
    assert.match(sql,/t\.tginitdeferred/i)
    assert.match(sql,/t\.tgenabled\s+in\s*\(\s*'O'\s*,\s*'A'\s*\)/i)
    assert.match(sql,/t\.tgtype\s*=\s*9\b/i)

    const {body}=assertSafeCaptureSecurity(sql,schema,'OLD')
    assertNumericGuardBeforeHead(body,'OLD','amount',schema)
    const obj=body.match(/pg_catalog\.jsonb_build_object\(([\s\S]*?)\)\s*\)\s*;/i)
    assert(obj,'jsonb_build_object ausente em capture() de onDelete')
    assert.match(obj[1],/'order_id'\s*,\s*\(OLD\."order_id"\)::pg_catalog\.text/i)
    assert.match(obj[1],/'amount'\s*,\s*\(OLD\."amount"\)::pg_catalog\.text/i)
    assert.match(obj[1],/'id'\s*,\s*OLD\."id"/i)
    assert.match(obj[1],/'paid'\s*,\s*OLD\."paid"/i)
    assert.doesNotMatch(obj[1],/\(OLD\."(?:id|paid)"\)::pg_catalog\.text/i)

    assert.match(sql,/revoke\s+all\s+on\s+schema\s+"k2_order\.settled"\s+from\s+public\s*;/i)
    assert.match(sql,/alter\s+table\s+"k2_order\.settled"\.progress\s+enable\s+row\s+level\s+security\s*;/i)
    assert.match(sql,/alter\s+table\s+"k2_order\.settled"\.consumers\s+enable\s+row\s+level\s+security\s*;/i)
    assert.match(sql,/create\s+view\s+"k2_order\.settled"\.contract\s+with\s*\(\s*security_invoker\s*=\s*false\s*\)/i)
    assert.match(sql,/create\s+table\s+"k2_order\.settled"\.resets\b/i)
    assert.match(sql,/floor\s+bigint\s+not\s+null\s+default\s+0\s+check\s*\(\s*floor>=0\s+and\s+floor<=pos\s*\)/i)
    assert(sql.includes(hex(expectedSig('orders','order.settled','sales',typedFields,'delete'))),
      'migration de onDelete deve embutir expected em hex formato 2')
  }
})

test('migration protege contra getter mutável/lançador em operation e SQL injection em owner para onUpdate e onDelete',()=>{
  assertHasExports()
  const expectedUpdSql=okSync(()=>migration(makeSource('update','orders',publicV1)),'migration baseline update')

  let reads=0
  const mutableUpd={
    table:'orders',
    topic:'order.changed',
    owner:'sales',
    fields:{...v1Fields},
    get operation(){return ++reads===1?'update':'delete'}
  }
  assert.equal(okSync(()=>migration(mutableUpd),'migration com getter mutável em operation'),expectedUpdSql)

  const throwingGetter={
    table:'orders',
    topic:'order.changed',
    owner:'sales',
    fields:{...v1Fields},
    get operation(){throw Error('PRIVATE_GETTER_SECRET_4455')}
  }
  assert.throws(()=>migration(throwingGetter),err=>{
    assert.equal(err?.code,'INVALID_SOURCE')
    assertNoLeak(err,['PRIVATE_GETTER_SECRET_4455'],'getter lançador em operation')
    return true
  })

  // SQL injection em owner para update e delete.
  const evilOwner="equipe' $capture$; drop table users; --"
  for(const op of ['update','delete']){
    const src=makeSource(op,'orders',event('order.changed',evilOwner,v1Fields))
    const sql=okSync(()=>migration(src),`migration owner especial ${op}`)
    assert(!sql.includes('drop table users'),`owner injetou SQL em migration de ${op}`)
    assert(sql.includes(hex(signature(src))))
  }
})

// ---------------------------------------------------------------------------
// 4. DDL de evolution e previewEvolve
// ---------------------------------------------------------------------------

test('evolution de onUpdate e onDelete bloqueia mudança de formato/operação (K2005), valida tgtype e mantém NEW/OLD + guarda numeric',()=>{
  assertHasExports()
  const schema='"k2_order.settled"'
  const updSrc=makeSource('update','orders',publicTyped)
  const delSrc=makeSource('delete','orders',publicTyped)

  for(const [src,expectedTgType,rowAlias] of [[updSrc,'17','NEW'],[delSrc,'9','OLD']]){
    const sql=okSync(()=>evolution(src),`evolution(${src.operation})`)
    assert.match(sql,/lock\s+table\s+public\."orders"\s+in\s+share\s+mode\s*;/i)
    assert.match(sql,/lock\s+table\s+"k2_order\.settled"\.meta\s+in\s+exclusive\s+mode\s*;/i)
    assert.match(sql,/current_sig->0\s+is\s+distinct\s+from\s+next_sig->0/i)
    assert.match(sql,/current_sig->5\s+is\s+distinct\s+from\s+next_sig->5/i)
    assert.match(sql,/errcode\s*=\s*'K2005'/i)
    assert.match(sql,/BREAKING_CHANGE/i)
    assert.match(sql,new RegExp(`t\\.tgtype\\s*=\\s*${expectedTgType}\\b`,'i'))

    const {body}=assertSafeCaptureSecurity(sql,schema,rowAlias)
    assertNumericGuardBeforeHead(body,rowAlias,'amount',schema)
    const obj=body.match(/pg_catalog\.jsonb_build_object\(([\s\S]*?)\)\s*\)\s*;/i)
    assert(obj,`jsonb_build_object ausente em evolution capture() de ${src.operation}`)
    assert.match(obj[1],new RegExp(`'order_id'\\s*,\\s*\\(${rowAlias}\\."order_id"\\)::pg_catalog\\.text`,'i'))
    assert.match(obj[1],new RegExp(`'amount'\\s*,\\s*\\(${rowAlias}\\."amount"\\)::pg_catalog\\.text`,'i'))
    assert.match(sql,/update\s+"k2_order\.settled"\.meta\s+set\s+signature\s*=\s*expected\s*;/i)
    assert(sql.includes(hex(signature(src))))

    const prev=okSync(()=>previewEvolve(src),`previewEvolve(${src.operation})`)
    assert(prev.startsWith('BEGIN;\n')&&prev.endsWith('\nCOMMIT;'))
    assert(prev.includes(sql))
  }

  // onInsert legado não contém current_sig->5 nem OLD."..." e continua usando tgtype=5 e NEW."...".
  const insSrc=makeSource('insert','orders',publicTyped)
  const insSql=okSync(()=>evolution(insSrc),'evolution(insert)')
  assert.doesNotMatch(insSql,/current_sig->5/i,'evolution de insert não deve checar índice 5')
  assert.match(insSql,/t\.tgtype\s*=\s*5\b/i)
  assertSafeCaptureSecurity(insSql,schema,'NEW')
})

// ---------------------------------------------------------------------------
// 5. Helpers preview* e SQL de administração
// ---------------------------------------------------------------------------

test('preview* aceitam fontes onUpdate e onDelete com expected hex formato 2 e rejeitam contratos públicos',()=>{
  assertHasExports()
  for(const op of ['update','delete']){
    const src=makeSource(op,'orders',publicV1)
    const expectedHex=hex(expectedSig('orders','order.changed','sales',v1Fields,op))
    const calls=[
      ['preview',()=>preview(src),()=>migration(src)],
      ['previewEvolve',()=>previewEvolve(src),()=>evolution(src)],
      ['previewGrant',()=>previewGrant(src,'inventory','reader_role'),()=>grantConsumer(src,'inventory','reader_role')],
      ['previewRevoke',()=>previewRevoke(src,'inventory','reader_role'),()=>revokeConsumer(src,'inventory','reader_role')],
      ['previewPrune',()=>previewPrune(src,{keep:1}),()=>pruneEvents(src,{keep:1})],
      ['previewResetToFloor',()=>previewResetToFloor(src,'inventory'),()=>resetCursorToFloor(src,'inventory')]
    ]
    for(const [name,fn,rawFn] of calls){
      const out=okSync(fn,`${name}(${op})`)
      const raw=okSync(rawFn,`${name} raw(${op})`)
      assert(out.startsWith('BEGIN;\n')&&out.endsWith('\nCOMMIT;'),`${name}(${op}) deve envolver em BEGIN/COMMIT`)
      assert(out.includes(raw),`${name}(${op}) deve conter DDL correspondente`)
      assert(out.includes(expectedHex),`${name}(${op}) deve embutir expected hex formato 2`)
    }
  }

  for(const fn of [
    ()=>preview(publicV1),
    ()=>previewEvolve(publicV1),
    ()=>previewGrant(publicV1,'inventory','reader_role'),
    ()=>previewRevoke(publicV1,'inventory','reader_role'),
    ()=>previewPrune(publicV1),
    ()=>previewResetToFloor(publicV1,'inventory')
  ]){
    assert.throws(fn,isInvalidSource)
  }
})

// ---------------------------------------------------------------------------
// 6. Runtime (postgres(client) com mock stateful)
// ---------------------------------------------------------------------------

test('ciclo completo de runtime para onUpdate e onDelete: apply, evolve, grant, revoke, prune, retention, resetToFloor, status, consume e listen',async()=>{
  assertHasExports()
  for(const op of ['update','delete']){
    const srcV1=makeSource(op,'orders',publicV1)
    const srcV2=makeSource(op,'orders',publicV2)
    const item1={id:1,paid:true}
    const item2={id:2,paid:false,currency:'BRL'}

    const c=new MutationSession({
      items:[item1,item2],
      sig:signature(srcV1),
      allowedGroups:['inventory','audit'],
      canReadMeta:true
    })
    const app=postgres(c)

    await okRun(app.apply(srcV1),`apply(${op})`)
    await okRun(app.evolve(srcV2),`evolve(${op})`)
    c.signature=signature(srcV2)
    await okRun(app.grant(srcV2,'inventory','reader_role'),`grant(${op})`)
    await okRun(app.revoke(srcV2,'inventory','reader_role'),`revoke(${op})`)

    assert.deepEqual(
      await okRun(app.status(srcV2,'inventory'),`status(${op})`),
      {position:'0',latest:'2',pending:'2'}
    )
    assert.deepEqual(
      await okRun(app.retention(srcV2),`retention topic(${op})`),
      {floor:'0',latest:'2',retained:'2'}
    )
    assert.deepEqual(
      await okRun(app.retention(srcV2,'inventory'),`retention group(${op})`),
      {floor:'0',latest:'2',retained:'2',position:'0',expired:'0'}
    )

    // Prune avança floor para 2, causando RETENTION_GAP no grupo na pos 0.
    const pruneRes=await okRun(app.prune(srcV2,{force:true,keep:0}),`prune(${op})`)
    assert.equal(pruneRes.floor,'2')
    await assert.rejects(app.consume(srcV2,'inventory',()=>{}),{code:'RETENTION_GAP',position:'0',floor:'2'})
    await assert.rejects(app.listen(srcV2,'inventory',()=>{}),{code:'RETENTION_GAP',position:'0',floor:'2'})

    // resetToFloor recupera explicitamente o grupo atrasado.
    const resetRes=await okRun(app.resetToFloor(srcV2,'inventory'),`resetToFloor(${op})`)
    assert.deepEqual(resetRes,{group:'inventory',fromPos:'0',toPos:'2',skipped:'2',reset:true})

    // Novo evento v2 após reset é consumido por consume e listen.
    const item3={id:3,paid:true,currency:'USD'}
    const item4={id:4,paid:false,currency:'EUR'}
    c.items.push(item3,item4)

    const consumed=[]
    assert.equal(await okRun(app.consume(srcV2,'inventory',(data,id)=>{
      consumed.push({id,data})
    }),`consume(${op})`),true)
    assert.deepEqual(consumed,[{id:'3',data:item3}])

    const listened=[]
    const stop=new AbortController()
    await okRun(app.listen(srcV2,'inventory',(data,id)=>{
      listened.push({id,data})
      stop.abort()
    },{signal:stop.signal}),`listen(${op})`)
    assert.deepEqual(listened,[{id:'4',data:item4}])

    // DDL de apply/evolve deve conter expected hex formato 2.
    const installSql=c.sqlLog.find(q=>q.op==='install')?.sql??''
    const evolveSql=c.sqlLog.find(q=>q.op==='evolve')?.sql??''
    assert(installSql.includes(hex(signature(srcV1))))
    assert(evolveSql.includes(hex(signature(srcV2))))
  }
})

test('consumidor público lê onUpdate e onDelete via view contract formato 2, projeta estritamente e reentrega após falha sem ACK prematuro',async()=>{
  assertHasExports()
  for(const op of ['update','delete']){
    const prodV2=makeSource(op,'orders',publicV2)
    const c=new MutationSession({
      items:[{id:10,paid:true,currency:'BRL'}],
      sig:signature(prodV2),
      allowedGroups:['billing'],
      canReadMeta:false
    })
    const app=postgres(c)

    // Falha na 1ª tentativa, sucesso na 2ª com o mesmo eventId.
    const seen=[]
    let calls=0
    assert.equal(await okRun(app.consume(publicV1,'billing',(data,id)=>{
      calls++
      assert.deepEqual(Object.keys(data).sort(),['id','paid'])
      assert.equal('currency' in data,false)
      seen.push({attempt:calls,id,data})
      if(calls===1)throw Error('transient')
    },{attempts:2,delayMs:0}),`consume público(${op})`),true)

    assert.deepEqual(seen,[
      {attempt:1,id:'1',data:{id:10,paid:true}},
      {attempt:2,id:'1',data:{id:10,paid:true}}
    ])
    assert.equal(c.offsets.get('billing'),1)
    assert.equal(c.log.filter(x=>x==='ack').length,1)

    // Garante que o consumidor público usou exclusivamente a view contract, nunca meta.
    const metaQueries=c.sqlLog.filter(q=>q.op==='meta')
    assert(metaQueries.length>=1)
    for(const {sql} of metaQueries){
      assert.match(sql,/"k2_order\.changed"\.contract\b/i)
      assert.doesNotMatch(sql,/"k2_order\.changed"\.meta\b/i)
    }
  }
})

test('confirmSource rejeita divergência de operação entre fonte física e meta, e rejeita meta/contract formato 2 malformados',async()=>{
  assertHasExports()
  const ins=makeSource('insert','orders',publicV1)
  const upd=makeSource('update','orders',publicV1)
  const del=makeSource('delete','orders',publicV1)

  const crossCases=[
    ['onInsert contra meta update',ins,signature(upd)],
    ['onInsert contra meta delete',ins,signature(del)],
    ['onUpdate contra meta insert',upd,signature(ins)],
    ['onUpdate contra meta delete',upd,signature(del)],
    ['onDelete contra meta insert',del,signature(ins)],
    ['onDelete contra meta update',del,signature(upd)]
  ]
  for(const [label,src,sig] of crossCases){
    for(const mode of ['status','consume','listen']){
      const c=new MutationSession({items:[{id:1,paid:true}],sig,canReadMeta:true})
      const app=postgres(c)
      const task=mode==='status'
        ?app.status(src,'inventory')
        :mode==='consume'
          ?app.consume(src,'inventory',()=>{})
          :app.listen(src,'inventory',()=>{})
      await assert.rejects(task,{code:'CONTRACT_MISMATCH'},`${mode} ${label}`)
      assert.deepEqual(c.log,['meta'])
    }
  }

  const sortedFields=Object.entries(v1Fields).sort(([a],[b])=>a<b?-1:a>b?1:0)
  const malformedMeta=[
    ['meta formato 2 com insert',JSON.stringify([2,'orders','order.changed','sales',sortedFields,'insert'])],
    ['meta formato 2 com truncate',JSON.stringify([2,'orders','order.changed','sales',sortedFields,'truncate'])],
    ['meta formato 2 tamanho 5',JSON.stringify([2,'orders','order.changed','sales',sortedFields])],
    ['meta formato 2 tamanho 7',JSON.stringify([2,'orders','order.changed','sales',sortedFields,'update','extra'])],
    ['meta formato 3',JSON.stringify([3,'orders','order.changed','sales',sortedFields,'update'])]
  ]
  for(const [label,badSig] of malformedMeta){
    const c=new MutationSession({sig:badSig,canReadMeta:true})
    await assert.rejects(postgres(c).status(upd,'inventory'),{code:'CONTRACT_MISMATCH'},label)
    assert.deepEqual(c.log,['meta'])
  }

  const malformedContract=[
    ['contract formato 2 com insert',[2,'order.changed','sales',sortedFields,'insert']],
    ['contract formato 2 com truncate',[2,'order.changed','sales',sortedFields,'truncate']],
    ['contract formato 2 tamanho 4',[2,'order.changed','sales',sortedFields]],
    ['contract formato 2 tamanho 6',[2,'order.changed','sales',sortedFields,'update','extra']],
    ['contract formato 3',[3,'order.changed','sales',sortedFields,'update']]
  ]
  for(const [label,badContract] of malformedContract){
    const c=new MutationSession({contractRow:badContract})
    await assert.rejects(postgres(c).status(publicV1,'inventory'),{code:'CONTRACT_MISMATCH'},label)
    assert.deepEqual(c.log,['meta'])
  }
})

test('evolução ao vivo v1 -> v2 em listen para onUpdate e onDelete: v1 projeta estritamente e v2 falha fechado em legado',async()=>{
  assertHasExports()
  for(const op of ['update','delete']){
    const v1Src=makeSource(op,'orders',publicV1)
    const v2Src=makeSource(op,'orders',publicV2)
    const legacy={id:1,paid:true}
    const evolved={id:2,paid:false,currency:'BRL'}

    // Consumidor v1 em listen atravessa evolução ao vivo sem expor currency.
    const live=new MutationSession({items:[legacy],sig:signature(v1Src),allowedGroups:['audit']})
    const seen=[]
    const stop=new AbortController()
    await okRun(postgres(live).listen(publicV1,'audit',(data,id)=>{
      assert.deepEqual(Object.keys(data).sort(),['id','paid'])
      assert.equal('currency' in data,false)
      seen.push({id,data})
      if(id==='1'){
        live.signature=signature(v2Src)
        live.items.push(evolved)
        live.emit('notification',{channel:'k2_order.changed'})
      }else if(id==='2'){
        stop.abort()
      }
    },{signal:stop.signal}),`listen v1 live evolve(${op})`)
    assert.deepEqual(seen,[
      {id:'1',data:{id:1,paid:true}},
      {id:'2',data:{id:2,paid:false}}
    ])
    assert.equal(live.offsets.get('audit'),2)

    // Consumidor v2 falha fechado em evento legado v1 sem avançar cursor.
    const failSession=new MutationSession({items:[legacy,evolved],sig:signature(v2Src),allowedGroups:['billing']})
    let called=false
    await assert.rejects(
      postgres(failSession).listen(publicV2,'billing',()=>{called=true},{attempts:1}),
      {code:'INVALID_PAYLOAD',eventId:'1'},
      `listen v2(${op}) deve falhar fechado no evento legado`
    )
    assert.equal(called,false)
    assert.equal(failSession.offsets.get('billing'),0)
    assert.equal(failSession.log.includes('ack'),false)
  }
})

test('bigint e numeric em consume e listen de onUpdate e onDelete preservam string decimal e rejeitam inválidos sem vazamento',async()=>{
  assertHasExports()
  for(const op of ['update','delete']){
    const src=makeSource(op,'orders',publicTyped)
    const valid={id:1,paid:true,order_id:'9223372036854775807',amount:'12345.6789'}

    const cOk=new MutationSession({items:[valid],sig:signature(src),allowedGroups:['billing']})
    const got=[]
    assert.equal(await okRun(postgres(cOk).consume(publicTyped,'billing',(data,id)=>{
      got.push({id,data})
    }),`consume typed(${op})`),true)
    assert.deepEqual(got,[{id:'1',data:valid}])

    const secret='9223372036854775808'
    const bad={id:1,paid:true,order_id:secret,amount:'99999.00'}
    const cBad=new MutationSession({items:[bad],sig:signature(src),allowedGroups:['billing']})
    await assert.rejects(
      postgres(cBad).listen(publicTyped,'billing',()=>{},{attempts:1}),
      err=>{
        assert.equal(err?.code,'INVALID_PAYLOAD')
        assertNoLeak(err,[secret,'99999.00'],`INVALID_PAYLOAD typed(${op})`)
        return true
      }
    )
    assert.equal(cBad.offsets.get('billing'),0)
  }
})

// ---------------------------------------------------------------------------
// 7. checkEvolution
// ---------------------------------------------------------------------------

test('checkEvolution aprova evolução aditiva de onUpdate/onDelete e compatibilidade entre fonte física e contrato público',()=>{
  assertHasExports()
  for(const op of ['update','delete']){
    const s1=makeSource(op,'orders',publicV1)
    const s2=makeSource(op,'orders',publicV2)

    const report=okSync(()=>checkEvolution(s1,s2,[
      {team:'inventory',contract:publicV1},
      {team:'billing',contract:publicV2}
    ]),`checkEvolution aditiva(${op})`)
    assert.equal(report.compatible,true)
    const warnings=report.issues.filter(i=>i.code==='DEPLOY_ORDER')
    assert.equal(warnings.length,1)
    assert.equal(warnings[0].severity,'warning')
    assert.equal(warnings[0].field,'currency')
    assert(namesTeam(warnings[0],'billing'))
    assert(!report.issues.some(i=>namesTeam(i,'inventory')))

    // Produtor onUpdate/onDelete + consumidor com contrato público (sem fonte física) -> compatível.
    const pubConsumer=okSync(()=>checkEvolution(s1,s2,[
      {team:'analytics',contract:publicV1}
    ]),`checkEvolution consumidor público(${op})`)
    assert.equal(pubConsumer.compatible,true)
    assert.deepEqual(pubConsumer.issues,[])

    // Um lado público e outro físico onUpdate/onDelete -> compatível (compara apenas campos/tópico/owner).
    assert.equal(okSync(()=>checkEvolution(publicV1,s2),`checkEvolution public->${op}`).compatible,true)
    assert.equal(okSync(()=>checkEvolution(s1,publicV2),`checkEvolution ${op}->public`).compatible,true)
  }
})

test('checkEvolution bloqueia todas as 6 trocas cruzadas entre insert, update e delete com OPERATION_MISMATCH sem vazar amostras',()=>{
  assertHasExports()
  const sources={
    insert:makeSource('insert','orders',publicV1),
    update:makeSource('update','orders',publicV1),
    delete:makeSource('delete','orders',publicV1)
  }
  const ops=['insert','update','delete']

  for(const from of ops){
    for(const to of ops){
      if(from===to)continue
      const report=okSync(()=>checkEvolution(sources[from],sources[to],[],{
        currentSample:{id:11111,paid:true},
        nextSample:{id:22222,paid:false}
      }),`checkEvolution ${from}->${to}`)
      assert.equal(report.compatible,false,`${from} -> ${to} deve ser incompatível`)
      const mismatch=report.issues.filter(i=>i.code==='OPERATION_MISMATCH'&&i.severity==='error'&&i.scope==='producer')
      assert(mismatch.length>=1,`esperado OPERATION_MISMATCH de produtor para ${from} -> ${to}`)
      assert.doesNotMatch(JSON.stringify(report),/11111|22222/,'amostras não podem vazar nos issues de OPERATION_MISMATCH')
    }
  }
})

test('checkEvolution bloqueia consumidor com fonte física de operação divergente e rejeita objeto forjado com operation',()=>{
  assertHasExports()
  const ins=makeSource('insert','orders',publicV1)
  const upd=makeSource('update','orders',publicV1)
  const del=makeSource('delete','orders',publicV1)

  const consumerCross=[
    [upd,ins],
    [upd,del],
    [del,ins],
    [del,upd],
    [ins,upd],
    [ins,del]
  ]
  for(const [prod,cons] of consumerCross){
    const report=okSync(()=>checkEvolution(prod,prod,[
      {team:'billing',contract:cons},
      {team:'inventory',contract:publicV1}
    ]),`checkEvolution consumidor ${cons.operation} vs produtor ${prod.operation}`)
    assert.equal(report.compatible,false)
    assert(report.issues.some(i=>
      i.code==='OPERATION_MISMATCH'
      &&i.severity==='error'
      &&i.scope==='consumer'
      &&namesTeam(i,'billing')
    ),`esperado OPERATION_MISMATCH de consumidor para ${cons.operation} vs ${prod.operation}`)
    assert(!report.issues.some(i=>namesTeam(i,'inventory')),'consumidor público inventory não deve gerar issue')
  }

  // Objeto forjado com operation em consumer.contract deve ser rejeitado com INVALID_SOURCE ou INVALID_CONSUMER.
  const forged={...publicV1,operation:'update'}
  assert.throws(()=>checkEvolution(upd,upd,[{team:'billing',contract:forged}]),
    err=>err?.code==='INVALID_SOURCE'||err?.code==='INVALID_CONSUMER')
  assert.throws(()=>checkEvolution(forged,upd),isInvalidSource)
  assert.throws(()=>checkEvolution(upd,forged),isInvalidSource)
})
