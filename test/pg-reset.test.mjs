import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {event,onInsert,postgres}=pg
const {migration,evolution,grantConsumer,revokeConsumer,pruneEvents,signature}=pgMigration

const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const source=onInsert('orders',publicOrder)
const ok={id:7,paid:true}

const ALL_TABLES=['meta','head','events','progress','consumers','resets']
const RESET_COLUMNS=[
  ['grp','text'],
  ['from_pos','int8'],
  ['to_pos','int8'],
  ['skipped','int8'],
  ['reset_at','timestamptz'],
  ['reset_by','name']
]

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

function extractGroupFromResetSql(sql){
  const match=sql.match(/target_group\s+text\s*:=\s*convert_from\s*\(\s*decode\s*\(\s*'([0-9a-f]+)'\s*,\s*'hex'\s*\)\s*,\s*'UTF8'\s*\)/i)
  return match?Buffer.from(match[1],'hex').toString('utf8'):null
}

function assertSixTablesCheck(sql,label){
  for(const tbl of ALL_TABLES){
    assert(sql.includes(`'${tbl}'`),`${label}: deve verificar presença da tabela '${tbl}'`)
  }
  assert.match(sql,/\(\s*'meta'\s*,\s*'head'\s*,\s*'events'\s*,\s*'progress'\s*,\s*'consumers'\s*,\s*'resets'\s*\)\s*\)\s*<>\s*6\b/i,
    `${label}: deve exigir exatamente 6 tabelas (incluindo 'resets') com <> 6`)
}

function assertResetsColumnsCheck(sql,label){
  assert.match(sql,/\bpg_attribute\b/i,`${label}: deve inspecionar pg_attribute para validar colunas de resets`)
  assert.match(sql,/'resets'/,`${label}: deve referenciar tabela 'resets' na validação de colunas`)
  for(const [col,type] of RESET_COLUMNS){
    const re=new RegExp(`attname\\s*=\\s*'${col}'\\s+and\\s+(?:[a-z_]+\\.)?atttypid\\s*=\\s*'(?:pg_catalog\\.)?${type}'::regtype`,'i')
    assert.match(sql,re,`${label}: deve validar coluna ${col} com tipo ${type}::regtype`)
  }
  assert.match(sql,/\battnotnull\b/i,`${label}: deve exigir attnotnull nas colunas de resets`)
  assert.match(sql,/\bnot\s+(?:[a-z_]+\.)?attisdropped\b/i,`${label}: deve exigir not attisdropped nas colunas de resets`)
  assert.match(sql,/<>\s*6\b/,`${label}: deve exigir exatamente 6 colunas NOT NULL válidas em resets`)
  assert(sql.includes('K2003'),`${label}: deve levantar K2003 se colunas de resets estiverem ausentes ou inválidas`)
}

function assertOwnerPermissionCheck(sql,label){
  const ownerDenied=sql.match(
    /if\s+not\s+exists\s*\(\s*select\s+from\s+(?:pg_catalog\.)?pg_namespace\s+where\s+nspname\s*=\s*'k2_order\.created'\s+and\s+(?:pg_catalog\.)?pg_get_userbyid\s*\(\s*nspowner\s*\)\s*=\s*current_user\s*\)\s*then\s+raise\s+exception\s+using\s+errcode\s*=\s*'42501'\s*,\s*message\s*=\s*'PERMISSION_DENIED'\s*;/i
  )
  assert(ownerDenied,`${label}: deve separar explicitamente errcode='42501' (PERMISSION_DENIED) quando current_user não for dono do schema`)
  const conflictIdx=sql.indexOf("errcode='K2003'")
  if(conflictIdx!==-1){
    assert(ownerDenied.index<conflictIdx,`${label}: verificação 42501 (não-dono) deve preceder K2003 (SOURCE_CONFLICT)`)
  }
  return ownerDenied.index
}

class ResetSession extends EventEmitter {
  constructor({
    events=[],
    floor=0n,
    latest=null,
    offsets=new Map(),
    resets=[],
    allowedGroups=['billing','inventory'],
    heldLocks=[],
    canReadMeta=true,
    resetResultOverride=undefined,
    onRead=null
  }={}){
    super()
    this.events=events.map(e=>({pos:BigInt(e.pos),payload:e.payload}))
    this.floor=BigInt(floor)
    const maxPos=this.events.reduce((m,e)=>e.pos>m?e.pos:m,0n)
    this.latest=latest===null?(maxPos>this.floor?maxPos:this.floor):BigInt(latest)
    this.offsets=new Map([...offsets.entries()].map(([k,v])=>[k,BigInt(v)]))
    this.resets=resets.map(r=>({...r}))
    this.allowedGroups=new Set(allowedGroups)
    this.heldLocks=new Set(heldLocks)
    this.canReadMeta=canReadMeta
    this.resetResultOverride=resetResultOverride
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
    this.inTx=false
    this.txReset=null
    this.txProgressWrite=null
    this.txAuditInsert=null
    this.txGroup=null
    this.txLocked=false
  }
  clearTx(){
    this.inTx=false
    this.txReset=null
    this.txProgressWrite=null
    this.txAuditInsert=null
    this.txGroup=null
    this.txLocked=false
  }
  async query(sql,args=[]){
    const tag=sql.match(/\/\* k2:(\w+) \*\//)?.[1]
    const op=tag??(sql==='BEGIN'||sql==='COMMIT'||sql==='ROLLBACK'?sql:sql)
    this.log.push(op)
    this.sqlLog.push({op,sql,args})
    if(op==='ROLLBACK'){
      this.clearTx()
      if(this.failRollback)throw Object.assign(Error(this.failMessage),{code:'08006'})
      return {rows:[]}
    }
    if(this.fail===op)throw Object.assign(Error(this.failMessage),{code:this.code})
    let rows=[]
    const g=typeof args[0]==='string'?args[0]:undefined
    const pos=g!==undefined?(this.offsets.get(g)??0n):0n
    if(op==='BEGIN'){
      this.inTx=true
      this.txReset=null
      this.txProgressWrite=null
      this.txAuditInsert=null
      this.txGroup=null
      this.txLocked=false
      return {rows}
    }
    if(op==='COMMIT'){
      if(this.txProgressWrite){
        this.offsets.set(this.txProgressWrite.group,this.txProgressWrite.pos)
      }
      if(this.txAuditInsert){
        this.resets.push({
          id:String(this.resets.length+1),
          ...this.txAuditInsert
        })
      }
      this.clearTx()
      return {rows}
    }
    if(op==='reset'){
      const targetGroup=extractGroupFromResetSql(sql)
      if(!targetGroup)throw Object.assign(Error('INVALID_GROUP_HEX'),{code:'XX000'})
      if(this.heldLocks.has(targetGroup))throw Object.assign(Error('GROUP_BUSY PRIVATE_SECRET_DETAIL'),{code:'K2006'})
      this.txGroup=targetGroup
      this.txLocked=true
      const hadRow=this.offsets.has(targetGroup)
      if(!hadRow&&!this.allowedGroups.has(targetGroup)){
        throw Object.assign(Error('UNKNOWN_GROUP PRIVATE_SECRET_DETAIL'),{code:'K2007'})
      }
      const currentPos=hadRow?this.offsets.get(targetGroup):0n
      if(currentPos>=this.floor){
        this.txReset={
          from_pos:String(currentPos),
          to_pos:String(currentPos),
          skipped:'0',
          reset_done:'false'
        }
      }else{
        const skipped=this.floor-currentPos
        this.txProgressWrite={group:targetGroup,pos:this.floor}
        this.txAuditInsert={
          grp:targetGroup,
          from_pos:String(currentPos),
          to_pos:String(this.floor),
          skipped:String(skipped),
          reset_at:'2026-12-24T00:00:00.000Z',
          reset_by:'owner_role'
        }
        this.txReset={
          from_pos:String(currentPos),
          to_pos:String(this.floor),
          skipped:String(skipped),
          reset_done:'true'
        }
      }
      return {rows}
    }
    if(op==='reset_result'){
      if(this.resetResultOverride!==undefined){
        rows=[this.resetResultOverride]
      }else if(this.txReset){
        rows=[{...this.txReset}]
      }else{
        rows=[{from_pos:null,to_pos:null,skipped:null,reset_done:null}]
      }
      return {rows}
    }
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

test('exports esperados de resetToFloor existem em pg-migration.mts e postgres.mts',()=>{
  assert.equal(typeof pgMigration.resetCursorToFloor,'function')
  assert.equal(typeof pg.previewResetToFloor,'function')
  const app=postgres(new ResetSession())
  assert.equal(typeof app.resetToFloor,'function')
})

test('DDL de migration cria tabela resets sem payload antes de revoke all, cria índice resets_grp_idx, grantConsumer não expõe resets e todas as funções validam 6 tabelas e 42501',()=>{
  const migSql=okSync(()=>migration(source),'migration(source)')

  // 1. Cria tabela ${schema}.resets antes de revoke all on all tables in schema ${schema} from public;.
  const resetsMatch=migSql.match(/create\s+table\s+"k2_order\.created"\.resets\s*\(([\s\S]*?)\)\s*;/i)
  assert(resetsMatch,'create table resets ausente em migration')
  const revokeAllIdx=migSql.search(/revoke\s+all\s+on\s+all\s+tables\s+in\s+schema\s+"k2_order\.created"\s+from\s+public\s*;/i)
  assert(revokeAllIdx!==-1,'revoke all on all tables in schema ausente em migration')
  assert(resetsMatch.index<revokeAllIdx,'tabela resets deve ser criada antes de revoke all on all tables ... from public')

  const resetsCols=resetsMatch[1]
  assert.match(resetsCols,/\bid\s+bigint\s+generated\s+always\s+as\s+identity\s+primary\s+key\b/i)
  assert.match(resetsCols,/\bgrp\s+text\s+not\s+null\b/i)
  assert.match(resetsCols,/\bfrom_pos\s+bigint\s+not\s+null\s+check\s*\(\s*from_pos\s*>=\s*0\s*\)/i)
  assert.match(resetsCols,/\bto_pos\s+bigint\s+not\s+null\s+check\s*\(\s*to_pos\s*>\s*from_pos\s*\)/i)
  assert.match(resetsCols,/\bskipped\s+bigint\s+not\s+null\s+check\s*\(\s*skipped\s*=\s*to_pos\s*-\s*from_pos\s*\)/i)
  assert.match(resetsCols,/\breset_at\s+timestamp\s+with\s+time\s+zone\s+not\s+null\s+default\s+pg_catalog\.now\s*\(\s*\)/i)
  assert.match(resetsCols,/\breset_by\s+name\s+not\s+null\s+default\s+current_user\b/i)
  assert.doesNotMatch(resetsCols,/\b(?:payload|data|body|event)\b/i,'resets não pode conter colunas de payload')

  // 2. Índice resets_grp_idx em (grp, id).
  assert.match(migSql,/create\s+index\s+resets_grp_idx\s+on\s+"k2_order\.created"\.resets\s*\(\s*grp\s*,\s*id\s*\)\s*;/i,
    'índice resets_grp_idx em (grp, id) ausente em migration')

  // 3. grantConsumer NÃO concede nenhum privilégio em resets (somente dono).
  const grantSql=okSync(()=>grantConsumer(source,'billing','svc_billing'),'grantConsumer')
  assert.doesNotMatch(grantSql,/\bgrant\b[^;]*\bresets\b/i,'grantConsumer não pode conceder privilégios em resets')

  // 4. Ramo de idempotência de migration: 42501, 6 tabelas e 6 colunas NOT NULL de resets.
  const idempMatch=migSql.match(/if\s+exists\s*\(\s*select\s+from\s+pg_namespace[\s\S]*?\breturn\s*;/i)
  assert(idempMatch,'ramo de idempotência ausente em migration')
  const idempSql=idempMatch[0]
  assertOwnerPermissionCheck(idempSql,'migration (idempotência)')
  assertSixTablesCheck(idempSql,'migration (idempotência)')
  assertResetsColumnsCheck(idempSql,'migration (idempotência)')

  // 5. grantConsumer, revokeConsumer, evolution e pruneEvents validam 6 tabelas e 42501 (evolution após 3F000).
  const revokeSql=okSync(()=>revokeConsumer(source,'billing','svc_billing'),'revokeConsumer')
  const evoSql=okSync(()=>evolution(source),'evolution')
  const pruneSql=okSync(()=>pruneEvents(source),'pruneEvents')

  assertOwnerPermissionCheck(grantSql,'grantConsumer')
  assertSixTablesCheck(grantSql,'grantConsumer')

  assertOwnerPermissionCheck(revokeSql,'revokeConsumer')
  assertSixTablesCheck(revokeSql,'revokeConsumer')

  const evoMissingIdx=evoSql.indexOf("errcode='3F000'")
  assert(evoMissingIdx!==-1,'evolution deve checar 3F000 antes de 42501')
  const evoOwnerIdx=assertOwnerPermissionCheck(evoSql,'evolution')
  assert(evoMissingIdx<evoOwnerIdx,'evolution deve verificar 3F000 antes de 42501')
  assertSixTablesCheck(evoSql,'evolution')

  assertOwnerPermissionCheck(pruneSql,'pruneEvents')
  assertSixTablesCheck(pruneSql,'pruneEvents')
})

test('DDL de resetCursorToFloor e previewResetToFloor respeitam ordem de validações, codificação hex, ordem de locks, idempotência, upsert monotônico e segurança',()=>{
  assert.equal(typeof pgMigration.resetCursorToFloor,'function')
  assert.equal(typeof pg.previewResetToFloor,'function')

  const group='billing.v1-a'
  const lockKey=JSON.stringify([source.topic,group])
  const sql=okSync(()=>pgMigration.resetCursorToFloor(source,group),'resetCursorToFloor')

  // 1. search_path seguro e ordem 3F000 -> 42501 -> K2003 (6 tabelas, head.floor int8 NOT NULL, 6 colunas resets).
  assert.match(sql,/set\s+local\s+search_path\s*=\s*pg_catalog\s*,\s*pg_temp\s*;/i)
  const missingIdx=sql.indexOf("errcode='3F000'")
  assert(missingIdx!==-1,'resetCursorToFloor deve checar 3F000 (NOT_INSTALLED)')
  const ownerIdx=assertOwnerPermissionCheck(sql,'resetCursorToFloor')
  const conflictIdx=sql.indexOf("errcode='K2003'")
  assert(missingIdx<ownerIdx,'3F000 deve preceder 42501')
  assert(ownerIdx<conflictIdx,'42501 deve preceder K2003')
  assertSixTablesCheck(sql,'resetCursorToFloor')
  assert.match(sql,/\bpg_attribute\b[\s\S]*'head'[\s\S]*'floor'[\s\S]*int8[\s\S]*attnotnull/i,
    'resetCursorToFloor deve validar head.floor int8 NOT NULL')
  assertResetsColumnsCheck(sql,'resetCursorToFloor')

  // 2. Codificação hex para signature, group e lockKey (sem interpolar group cru).
  assert(!sql.includes(group),'group não pode ser interpolado cru no SQL')
  assert(sql.includes(hex(signature(source))),'assinatura deve ser codificada em hex')
  assert(sql.includes(hex(group)),'group deve ser codificado em hex')
  assert(sql.includes(hex(lockKey)),'lockKey JSON.stringify([topic, group]) deve ser codificada em hex')
  assert.match(sql,/decode\s*\([^)]*,\s*'hex'\s*\)/i)

  // 3. Ordem exata dos locks: meta SHARE -> assinatura K2003 -> pg_try_advisory_xact_lock (K2006) -> head FOR SHARE -> progress FOR UPDATE.
  const metaLock=sql.match(/lock\s+table\s+"k2_order\.created"\.meta\s+in\s+share\s+mode\s*;/i)
  const sigCheck=sql.match(/select\s+signature\s+from\s+"k2_order\.created"\.meta[\s\S]*?K2003/i)
  const advisoryLock=sql.match(/pg_catalog\.pg_try_advisory_xact_lock\s*\(\s*pg_catalog\.hashtextextended\s*\(\s*lock_key\s*,\s*0\s*\)\s*\)/i)
  const busyErr=sql.match(/errcode\s*=\s*'K2006'[\s\S]*?GROUP_BUSY/i)
  const headLock=sql.match(/select\s+floor\s+into\s+strict\s+current_floor\s+from\s+"k2_order\.created"\.head\s+for\s+share\s*;/i)
  const progLock=sql.match(/select\s+pos\s+into\s+current_pos\s+from\s+"k2_order\.created"\.progress\s+where\s+name\s*=\s*target_group\s+for\s+update\s*;/i)
  assert(metaLock,'resetCursorToFloor deve adquirir LOCK TABLE meta IN SHARE MODE')
  assert(sigCheck,'resetCursorToFloor deve checar assinatura em meta com K2003')
  assert(advisoryLock,'resetCursorToFloor deve usar pg_try_advisory_xact_lock(hashtextextended(lock_key, 0))')
  assert(busyErr,'resetCursorToFloor deve levantar K2006 (GROUP_BUSY)')
  assert(headLock,'resetCursorToFloor deve ler floor de head FOR SHARE')
  assert(progLock,'resetCursorToFloor deve ler pos de progress FOR UPDATE')
  assert(metaLock.index<sigCheck.index,'LOCK TABLE meta deve preceder verificação de assinatura')
  assert(sigCheck.index<advisoryLock.index,'verificação de assinatura deve preceder advisory lock')
  assert(advisoryLock.index<headLock.index,'advisory lock deve preceder head FOR SHARE')
  assert(headLock.index<progLock.index,'head FOR SHARE deve preceder progress FOR UPDATE')
  assert.doesNotMatch(sql,/lock\s+table\s+"k2_order\.created"\.consumers\s+in\s+share\s+mode\s*;/i,
    'resetCursorToFloor não deve travar consumers em SHARE mode')
  const notFoundBlock=sql.match(
    /if\s+not\s+found\s+then\s+if\s+not\s+exists\s*\(\s*select\s+1\s+from\s+"k2_order\.created"\.consumers\s+where\s+group_name\s*=\s*target_group\s*\)\s+then\s+raise\s+exception\s+using\s+errcode\s*=\s*'K2007'\s*,\s*message\s*=\s*'UNKNOWN_GROUP'\s*;\s*end\s+if\s*;\s*current_pos\s*:=\s*0\s*;\s*end\s+if\s*;/i
  )
  assert(notFoundBlock,
    'bloco if not found deve exigir existência em consumers (errcode=\'K2007\', message=\'UNKNOWN_GROUP\') antes de current_pos := 0;')

  // 4. Caminho idempotente: current_pos >= current_floor -> set_config k2.reset_done='false', skipped='0', return.
  const idempBranch=sql.match(/if\s+current_pos\s*>=\s*current_floor\s+then([\s\S]*?)end\s+if\s*;/i)
  assert(idempBranch,'ramo idempotente (current_pos >= current_floor) ausente')
  const idempBody=idempBranch[1]
  assert.doesNotMatch(idempBody,/\binsert\s+into\b|\bupdate\b/i,'ramo idempotente não pode alterar progress nem inserir em resets')
  assert.match(idempBody,/set_config\s*\(\s*'k2\.reset_from'\s*,[\s\S]*?,\s*true\s*\)/i)
  assert.match(idempBody,/set_config\s*\(\s*'k2\.reset_to'\s*,[\s\S]*?,\s*true\s*\)/i)
  assert.match(idempBody,/set_config\s*\(\s*'k2\.reset_skipped'\s*,\s*'0'\s*,\s*true\s*\)/i)
  assert.match(idempBody,/set_config\s*\(\s*'k2\.reset_done'\s*,\s*'false'\s*,\s*true\s*\)/i)
  assert.match(idempBody,/\breturn\s*;/i)

  // 5. Caminho de salto: upsert monotônico, get diagnostics row_count <> 1 -> K2006, insert resets sem payload, set_config k2.reset_done='true'.
  const jumpBody=sql.slice(idempBranch.index+idempBranch[0].length)
  assert.match(jumpBody,/skipped_count\s*:=\s*current_floor\s*-\s*current_pos\s*;/i)
  assert.match(jumpBody,/insert\s+into\s+"k2_order\.created"\.progress\s*\(\s*name\s*,\s*pos\s*\)\s*values\s*\(\s*target_group\s*,\s*current_floor\s*\)\s*on\s+conflict\s*\(\s*name\s*\)\s*do\s+update\s+set\s+pos\s*=\s*excluded\.pos\s+where\s+"k2_order\.created"\.progress\.pos\s*<\s*excluded\.pos\s*;/i,
    'upsert em progress deve ser estritamente monotônico')
  assert.match(jumpBody,/get\s+diagnostics\s+updated_rows\s*=\s*row_count\s*;/i)
  assert.match(jumpBody,/if\s+updated_rows\s*<>\s*1\s+then\s+raise\s+exception\s+using\s+errcode\s*=\s*'K2006'\s*,\s*message\s*=\s*'GROUP_BUSY'\s*;/i)
  assert.match(jumpBody,/insert\s+into\s+"k2_order\.created"\.resets\s*\(\s*grp\s*,\s*from_pos\s*,\s*to_pos\s*,\s*skipped\s*\)/i)
  assert.doesNotMatch(jumpBody,/\b(?:payload|data|body|event)\b/i,'insert em resets não pode gravar payload')
  assert.match(jumpBody,/set_config\s*\(\s*'k2\.reset_from'\s*,[\s\S]*?,\s*true\s*\)/i)
  assert.match(jumpBody,/set_config\s*\(\s*'k2\.reset_to'\s*,[\s\S]*?,\s*true\s*\)/i)
  assert.match(jumpBody,/set_config\s*\(\s*'k2\.reset_skipped'\s*,[\s\S]*?,\s*true\s*\)/i)
  assert.match(jumpBody,/set_config\s*\(\s*'k2\.reset_done'\s*,\s*'true'\s*,\s*true\s*\)/i)

  // 6. Proibe operações destrutivas e DDL/UPDATE indevidos.
  assert.doesNotMatch(sql,/\bdrop\b|\btruncate\b|\bdelete\b|\bgrant\b|\brevoke\b|\balter\s+table\b/i)
  assert.doesNotMatch(sql,/\bcreate\s+(?:table|schema|view|function|policy)\b/i)
  assert.doesNotMatch(sql,/\bupdate\s+"k2_order\.created"\.(?:meta|head|events|consumers|resets)\b/i)

  // 7. Owner especial não injeta SQL e getter mutável em source.table é lido uma única vez.
  const trickyOwner=onInsert('orders',event('order.created',"ops' $reset$; drop table orders; --",{id:'number',paid:'boolean'}))
  const ownerSql=okSync(()=>pgMigration.resetCursorToFloor(trickyOwner,group),'resetCursorToFloor owner especial')
  assert(!ownerSql.includes('drop table orders'))
  assert(ownerSql.includes(hex(signature(trickyOwner))))

  let reads=0
  const snapSql=okSync(()=>pgMigration.resetCursorToFloor({
    topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean'},
    get table(){return ++reads===1?'orders':'evil";--'}
  },group),'resetCursorToFloor getter mutável')
  assert.equal(snapSql,sql)

  // 8. previewResetToFloor envolve resetCursorToFloor em BEGIN;\n...\nCOMMIT;.
  const previewSql=okSync(()=>pg.previewResetToFloor(source,group),'previewResetToFloor')
  assert(previewSql.startsWith('BEGIN;\n')&&previewSql.endsWith('\nCOMMIT;'))
  assert(previewSql.includes(sql))
})

test('resetCursorToFloor, previewResetToFloor e app.resetToFloor rejeitam fontes e grupos inválidos sem executar SQL',async()=>{
  assert.equal(typeof pgMigration.resetCursorToFloor,'function')
  assert.equal(typeof pg.previewResetToFloor,'function')
  const c=new ResetSession()
  const app=postgres(c)
  assert.equal(typeof app.resetToFloor,'function')

  for(const badSource of [
    publicOrder,
    {topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean'}},
    {...source},
    null,
    undefined
  ]){
    assert.throws(()=>pg.previewResetToFloor(badSource,'billing'),{code:'INVALID_SOURCE'})
    await assert.rejects(app.resetToFloor(badSource,'billing'),{code:'INVALID_SOURCE'})
  }
  for(const badMigSource of [
    publicOrder,
    {...source,table:'orders;--'},
    {...source,topic:'bad";--'},
    {...source,owner:' '},
    {...source,fields:{}},
    null,
    undefined
  ]){
    assert.throws(()=>pgMigration.resetCursorToFloor(badMigSource,'billing'),
      e=>e.code==='INVALID_SOURCE'||/INVALID_SOURCE/.test(e.message))
  }

  const badGroups=['',' ','.bad','-bad','_bad','bad group',"bad';--",'g'.repeat(97),null,undefined,123]
  for(const badGroup of badGroups){
    assert.throws(()=>pgMigration.resetCursorToFloor(source,badGroup),
      e=>e.code==='INVALID_GROUP'||/INVALID_GROUP/.test(e.message),
      `resetCursorToFloor aceitou group inválido: ${String(badGroup)}`)
    assert.throws(()=>pg.previewResetToFloor(source,badGroup),{code:'INVALID_GROUP'},
      `previewResetToFloor aceitou group inválido: ${String(badGroup)}`)
    await assert.rejects(app.resetToFloor(source,badGroup),{code:'INVALID_GROUP'},
      `app.resetToFloor aceitou group inválido: ${String(badGroup)}`)
  }
  assert.equal(c.log.length,0,'nenhuma query pode ser executada para source ou group inválidos')
})

test('grupo atrasado falha fechado com RETENTION_GAP antes do reset, avança para floor com auditoria em resetToFloor e retoma em floor + 1',async()=>{
  const c=new ResetSession({
    events:[{pos:6,payload:ok},{pos:7,payload:{id:8,paid:false}}],
    floor:5,
    latest:7,
    offsets:new Map([['billing',2]]),
    allowedGroups:['billing']
  })
  const app=postgres(c)

  // 1. Antes do reset explícito: retention reporta expired > '0'; consume e listen falham fechado com RETENTION_GAP.
  assert.deepEqual(await okRun(app.retention(publicOrder,'billing'),'retention antes do reset'),
    {floor:'5',latest:'7',retained:'2',position:'2',expired:'3'})
  let called=false
  await assert.rejects(app.consume(publicOrder,'billing',()=>{called=true}),
    {code:'RETENTION_GAP',topic:'order.created',group:'billing',position:'2',floor:'5'})
  await assert.rejects(app.listen(publicOrder,'billing',()=>{called=true}),
    {code:'RETENTION_GAP',topic:'order.created',group:'billing',position:'2',floor:'5'})
  assert.equal(called,false)
  assert.equal(c.offsets.get('billing'),2n)
  assert.equal(c.resets.length,0)

  // 2. Executa resetToFloor: verifica protocolo BEGIN -> reset -> reset_result -> COMMIT e leitura via current_setting.
  c.log.length=0
  c.sqlLog.length=0
  const res=await okRun(app.resetToFloor(source,'billing'),'resetToFloor grupo atrasado')
  assert.deepEqual(res,{group:'billing',fromPos:'2',toPos:'5',skipped:'3',reset:true})
  assert.deepEqual(c.log,['BEGIN','reset','reset_result','COMMIT'])
  assert(!c.log.includes('read'),'resetToFloor não pode executar consume/read implícito')
  assert(!c.log.includes('listen'),'resetToFloor não pode executar listen implícito')
  assert(!c.log.includes('ack'),'resetToFloor não pode executar ack implícito')

  const resultQuery=c.sqlLog.find(e=>e.op==='reset_result')
  assert(resultQuery,'query k2:reset_result ausente')
  for(const setting of ['k2.reset_from','k2.reset_to','k2.reset_skipped','k2.reset_done']){
    assert.match(resultQuery.sql,new RegExp(`pg_catalog\\.current_setting\\s*\\(\\s*'${setting.replace('.','\\.')}'\\s*,\\s*true\\s*\\)`,'i'),
      `k2:reset_result deve ler ${setting} via pg_catalog.current_setting(..., true)`)
  }
  assert.match(resultQuery.sql,/\bas\s+reset_done\b/i,'k2:reset_result deve projetar alias reset_done')

  // Mutar o retorno não pode corromper estado interno.
  try{res.toPos='999';res.skipped='999'}catch{/* objeto congelado também é seguro */}
  assert.equal(c.offsets.get('billing'),5n)
  assert.equal(c.resets.length,1)
  assert.equal(c.resets[0].grp,'billing')
  assert.equal(c.resets[0].from_pos,'2')
  assert.equal(c.resets[0].to_pos,'5')
  assert.equal(c.resets[0].skipped,'3')
  assert(!('payload' in c.resets[0]),'registro de auditoria não pode conter payload')

  // 3. Após o reset: retention reporta expired: '0'; consume lê 6 (floor + 1) e listen lê 7.
  assert.deepEqual(await okRun(app.retention(publicOrder,'billing'),'retention após reset'),
    {floor:'5',latest:'7',retained:'2',position:'5',expired:'0'})

  const seenConsume=[]
  assert.equal(await okRun(app.consume(publicOrder,'billing',(data,id)=>{seenConsume.push({id,data})}),'consume após reset'),true)
  assert.deepEqual(seenConsume,[{id:'6',data:ok}])
  assert.equal(c.offsets.get('billing'),6n)

  const seenListen=[]
  const stop=new AbortController()
  await okRun(app.listen(publicOrder,'billing',(data,id)=>{
    seenListen.push({id,data})
    stop.abort()
  },{signal:stop.signal}),'listen após reset')
  assert.deepEqual(seenListen,[{id:'7',data:{id:8,paid:false}}])
  assert.equal(c.offsets.get('billing'),7n)
})

test('grupo autorizado sem linha em progress com floor > 0 avança de 0 até floor, grava auditoria e retoma em floor + 1',async()=>{
  const c=new ResetSession({
    events:[{pos:4,payload:ok}],
    floor:3,
    latest:4,
    offsets:new Map(),
    allowedGroups:['fresh']
  })
  const app=postgres(c)

  assert.deepEqual(await okRun(app.retention(publicOrder,'fresh'),'retention antes do reset (sem linha)'),
    {floor:'3',latest:'4',retained:'1',position:'0',expired:'3'})

  const res=await okRun(app.resetToFloor(source,'fresh'),'resetToFloor grupo sem linha')
  assert.deepEqual(res,{group:'fresh',fromPos:'0',toPos:'3',skipped:'3',reset:true})
  assert.equal(c.offsets.get('fresh'),3n)
  assert.equal(c.resets.length,1)
  assert.equal(c.resets[0].grp,'fresh')
  assert.equal(c.resets[0].from_pos,'0')
  assert.equal(c.resets[0].to_pos,'3')
  assert.equal(c.resets[0].skipped,'3')

  const seen=[]
  assert.equal(await okRun(app.consume(publicOrder,'fresh',(d,id)=>{seen.push({id,d})}),'consume em floor+1'),true)
  assert.deepEqual(seen,[{id:'4',d:ok}])
  assert.equal(c.offsets.get('fresh'),4n)
})

test('resetToFloor é idempotente quando pos === floor, pos > floor ou sem linha com floor === 0, sem retroceder nem gravar auditoria falsa',async()=>{
  // pos === floor
  {
    const c=new ResetSession({floor:5,latest:8,offsets:new Map([['exact',5]]),allowedGroups:['exact']})
    const res=await okRun(postgres(c).resetToFloor(source,'exact'),'resetToFloor pos === floor')
    assert.deepEqual(res,{group:'exact',fromPos:'5',toPos:'5',skipped:'0',reset:false})
    assert.equal(c.offsets.get('exact'),5n)
    assert.equal(c.resets.length,0)
  }

  // pos > floor
  {
    const c=new ResetSession({floor:5,latest:10,offsets:new Map([['ahead',8]]),allowedGroups:['ahead']})
    const res=await okRun(postgres(c).resetToFloor(source,'ahead'),'resetToFloor pos > floor')
    assert.deepEqual(res,{group:'ahead',fromPos:'8',toPos:'8',skipped:'0',reset:false})
    assert.equal(c.offsets.get('ahead'),8n)
    assert.equal(c.resets.length,0)
  }

  // sem linha em progress com floor === 0 (não cria linha fantasma)
  {
    const c=new ResetSession({floor:0,latest:3,offsets:new Map(),allowedGroups:['fresh']})
    const res=await okRun(postgres(c).resetToFloor(source,'fresh'),'resetToFloor sem linha com floor === 0')
    assert.deepEqual(res,{group:'fresh',fromPos:'0',toPos:'0',skipped:'0',reset:false})
    assert.equal(c.offsets.has('fresh'),false,'não deve criar linha fantasma em progress quando floor === 0')
    assert.equal(c.resets.length,0)
  }

  // Segunda chamada após um reset real também é idempotente.
  {
    const c=new ResetSession({floor:5,latest:5,offsets:new Map([['billing',2]]),allowedGroups:['billing']})
    const app=postgres(c)
    assert.equal((await okRun(app.resetToFloor(source,'billing'),'primeiro reset')).reset,true)
    const second=await okRun(app.resetToFloor(source,'billing'),'segundo reset')
    assert.deepEqual(second,{group:'billing',fromPos:'5',toPos:'5',skipped:'0',reset:false})
    assert.equal(c.resets.length,1)
  }
})

test('resetToFloor preserva precisão exata de posições BigInt > MAX_SAFE_INTEGER',async()=>{
  const c=new ResetSession({
    floor:9007199254740995n,
    latest:9007199254741000n,
    offsets:new Map([['billing',9007199254740992n]]),
    allowedGroups:['billing']
  })
  const res=await okRun(postgres(c).resetToFloor(source,'billing'),'resetToFloor BigInt')
  assert.deepEqual(res,{
    group:'billing',
    fromPos:'9007199254740992',
    toPos:'9007199254740995',
    skipped:'3',
    reset:true
  })
  assert.equal(c.offsets.get('billing'),9007199254740995n)
  assert.equal(c.resets.length,1)
  assert.equal(c.resets[0].skipped,'3')
})

test('concorrência com advisory lock ocupado (K2006) falha com GROUP_BUSY e faz ROLLBACK sem alterar progress nem resets',async()=>{
  const c=new ResetSession({
    floor:5,
    latest:8,
    offsets:new Map([['billing',2]]),
    heldLocks:['billing'],
    allowedGroups:['billing']
  })
  await assert.rejects(postgres(c).resetToFloor(source,'billing'),{code:'GROUP_BUSY'})
  assert.equal(c.log[0],'BEGIN')
  assert.equal(c.log.at(-1),'ROLLBACK')
  assert(!c.log.includes('COMMIT'))
  assert.equal(c.offsets.get('billing'),2n)
  assert.equal(c.resets.length,0)
})

test('recusa por não-dono (42501 -> PERMISSION_DENIED) faz ROLLBACK sem vazar PRIVATE_SECRET_DETAIL em resetToFloor, apply, grant, revoke, evolve e prune',async()=>{
  const noLeak=err=>err.code==='PERMISSION_DENIED'
    &&!String(err.message).includes('PRIVATE_SECRET_DETAIL')
    &&!JSON.stringify(err).includes('PRIVATE_SECRET_DETAIL')

  const ops=[
    ['reset','resetToFloor',app=>app.resetToFloor(source,'billing')],
    ['install','apply',app=>app.apply(source)],
    ['grant','grant',app=>app.grant(source,'billing','svc_billing')],
    ['revoke','revoke',app=>app.revoke(source,'billing','svc_billing')],
    ['evolve','evolve',app=>app.evolve(source)],
    ['prune','prune',app=>app.prune(source)]
  ]
  for(const [failOp,label,invoke] of ops){
    const c=new ResetSession({
      floor:5,
      latest:8,
      offsets:new Map([['billing',2]]),
      allowedGroups:['billing']
    })
    c.fail=failOp
    c.code='42501'
    await assert.rejects(invoke(postgres(c)),noLeak,
      `42501 em ${label} deve mapear para PERMISSION_DENIED sem vazar PRIVATE_SECRET_DETAIL`)
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    assert(!c.log.includes('COMMIT'))
    assert.equal(c.offsets.get('billing'),2n)
    assert.equal(c.resets.length,0)
  }
})

test('mapeamento completo de erros em resetToFloor, reset_done inválido e invalidação de sessão em falha de ROLLBACK',async()=>{
  const noLeak=expected=>err=>err.code===expected
    &&!String(err.message).includes('PRIVATE_SECRET_DETAIL')
    &&!JSON.stringify(err).includes('PRIVATE_SECRET_DETAIL')

  const cases=[
    ['reset','K2003','CONTRACT_MISMATCH'],
    ['reset','K2006','GROUP_BUSY'],
    ['reset','K2007','UNKNOWN_GROUP'],
    ['reset','42501','PERMISSION_DENIED'],
    ['reset','3F000','NOT_INSTALLED'],
    ['reset','XX000','RESET_FAILED'],
    ['reset_result','42501','PERMISSION_DENIED'],
    ['reset_result','XX000','RESET_FAILED'],
    ['COMMIT','08006','RESET_UNKNOWN']
  ]
  for(const [failOp,pgCode,expected] of cases){
    const c=new ResetSession({floor:5,latest:8,offsets:new Map([['billing',2]])})
    c.fail=failOp
    c.code=pgCode
    await assert.rejects(postgres(c).resetToFloor(source,'billing'),noLeak(expected),
      `erro ${pgCode} em ${failOp} deve mapear para ${expected} sem vazar detalhes`)
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    if(failOp!=='COMMIT')assert(!c.log.includes('COMMIT'))
    assert.equal(c.offsets.get('billing'),2n)
    assert.equal(c.resets.length,0)
  }

  // reset_done inválido -> RESET_FAILED com ROLLBACK, sem COMMIT e sem alterar progress/resets.
  for(const badDone of ['yes',null,'','1']){
    const c=new ResetSession({
      floor:5,
      latest:8,
      offsets:new Map([['billing',2]]),
      resetResultOverride:{from_pos:'2',to_pos:'5',skipped:'3',reset_done:badDone}
    })
    await assert.rejects(postgres(c).resetToFloor(source,'billing'),{code:'RESET_FAILED'},
      `reset_done inválido (${String(badDone)}) deve falhar com RESET_FAILED`)
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    assert(!c.log.includes('COMMIT'))
    assert.equal(c.offsets.get('billing'),2n)
    assert.equal(c.resets.length,0)
  }

  // Falha no ROLLBACK invalida a sessão para chamadas seguintes.
  const broken=new ResetSession({floor:5,latest:8,offsets:new Map([['billing',2]])})
  broken.fail='reset'
  broken.code='XX000'
  broken.failRollback=true
  const brokenApp=postgres(broken)
  await assert.rejects(brokenApp.resetToFloor(source,'billing'),{code:'RESET_FAILED'})
  broken.fail=null
  broken.failRollback=false
  await assert.rejects(brokenApp.resetToFloor(source,'billing'),{code:'SESSION_LOST'})
})

test('grupo desconhecido/typo (bililng) com floor > 0 ou floor === 0 falha fechado com UNKNOWN_GROUP sem criar progress nem resets e sem vazar detalhes',async()=>{
  const noLeak=err=>err.code==='UNKNOWN_GROUP'
    &&!String(err.message).includes('PRIVATE_SECRET_DETAIL')
    &&!JSON.stringify(err).includes('PRIVATE_SECRET_DETAIL')

  for(const floor of [5n,0n]){
    const c=new ResetSession({
      floor,
      latest:floor>0n?floor+2n:2n,
      offsets:new Map([['billing',2n]]),
      allowedGroups:['billing']
    })
    await assert.rejects(postgres(c).resetToFloor(source,'bililng'),noLeak,
      `grupo desconhecido 'bililng' com floor=${floor} deve falhar com UNKNOWN_GROUP sem vazar detalhes`)
    assert.equal(c.log[0],'BEGIN')
    assert.equal(c.log.at(-1),'ROLLBACK')
    assert(!c.log.includes('COMMIT'))
    assert.equal(c.offsets.has('bililng'),false,'não pode criar linha fantasma em progress para grupo desconhecido')
    assert.equal(c.offsets.get('billing'),2n,'não pode alterar grupo existente')
    assert.equal(c.resets.length,0,'não pode gravar auditoria falsa em resets para grupo desconhecido')
  }
})

test('modo papel único: grupo presente em progress e ausente de consumers ainda executa resetToFloor normalmente',async()=>{
  const c=new ResetSession({
    events:[{pos:6,payload:ok}],
    floor:5n,
    latest:6n,
    offsets:new Map([['billing',2n]]),
    allowedGroups:[]
  })
  const app=postgres(c)

  const res=await okRun(app.resetToFloor(source,'billing'),'resetToFloor papel único (em progress, fora de consumers)')
  assert.deepEqual(res,{group:'billing',fromPos:'2',toPos:'5',skipped:'3',reset:true})
  assert.deepEqual(c.log,['BEGIN','reset','reset_result','COMMIT'])
  assert.equal(c.offsets.get('billing'),5n)
  assert.equal(c.resets.length,1)
  assert.equal(c.resets[0].grp,'billing')
  assert.equal(c.resets[0].from_pos,'2')
  assert.equal(c.resets[0].to_pos,'5')
  assert.equal(c.resets[0].skipped,'3')

  const second=await okRun(app.resetToFloor(source,'billing'),'segunda chamada idempotente em papel único')
  assert.deepEqual(second,{group:'billing',fromPos:'5',toPos:'5',skipped:'0',reset:false})
  assert.equal(c.resets.length,1)
})
