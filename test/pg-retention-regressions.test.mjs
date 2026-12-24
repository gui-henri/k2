import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import {event,onInsert,postgres,previewPrune} from '../postgres.mts'
import {pruneEvents,signature} from '../pg-migration.mts'

const publicOrder=event('order.created','sales',{id:'number',paid:'boolean'})
const source=onInsert('orders',publicOrder)

test('parsePruneOptions rejeita chaves desconhecidas (typos) e lê getters uma única vez',async()=>{
  for(const bad of [
    {keepLast:100},
    {retain:10},
    {until:50},
    {keep:10,extra:true},
    {force:true,before:50,keepLast:10}
  ]){
    assert.throws(()=>pruneEvents(source,bad),{code:'INVALID_PRUNE'})
    assert.throws(()=>previewPrune(source,bad),{code:'INVALID_PRUNE'})
  }

  // Getter mutável em force/keep/before não pode driblar validação (TOCTOU).
  let forceReads=0
  const evilForce={get force(){return ++forceReads===1?undefined:'yes'},keep:10}
  const sql=pruneEvents(source,evilForce)
  assert.equal(forceReads,1,'options.force deve ser lido uma única vez')
  assert.match(sql,/"k2_order\.created"\.progress\b/i,'force=undefined na primeira leitura deve manter modo seguro')

  let keepReads=0
  const evilKeep={get keep(){return ++keepReads===1?10:-5}}
  assert.match(pruneEvents(source,evilKeep),/\b10::bigint\b/)
  assert.equal(keepReads,1,'options.keep deve ser lido uma única vez')

  let beforeReads=0
  const evilBefore={get before(){return ++beforeReads===1?50:-1}}
  assert.match(pruneEvents(source,evilBefore),/\b50::bigint\b/)
  assert.equal(beforeReads,1,'options.before deve ser lido uma única vez')
})

test('pruneEvents usa GET DIAGNOSTICS ROW_COUNT, guarda contra overflow int8 e pg_notify apenas no modo forçado',()=>{
  const safeSql=pruneEvents(source,{keep:10})
  assert.match(safeSql,/get\s+diagnostics\s+deleted_rows\s*=\s*row_count\s*;/i)
  assert.match(safeSql,/case\s+when\s+current_pos\s*>\s*10::bigint\s+then\s+current_pos\s*-\s*10::bigint\s+else\s+0::bigint\s+end/i)
  assert.doesNotMatch(safeSql,/pg_notify\s*\(/i,'modo seguro não precisa emitir pg_notify')

  const forcedSql=pruneEvents(source,{force:true,keep:0})
  assert.match(forcedSql,/get\s+diagnostics\s+deleted_rows\s*=\s*row_count\s*;/i)
  assert.match(forcedSql,/perform\s+pg_catalog\.pg_notify\s*\(\s*'k2_order\.created'\s*,\s*''\s*\)\s*;/i,
    'modo forçado deve notificar listeners ociosos via pg_notify')
})

test('query k2:read declara ORDER BY e.pos na consulta externa do LEFT JOIN LATERAL',async()=>{
  let readSql=''
  class Probe extends EventEmitter {
    async query(sql){
      if(sql.includes('k2:meta')){
        const contract=JSON.parse(signature(source));contract.splice(1,1)
        return {rows:[{contract}]}
      }
      if(sql.includes('k2:access')||sql.includes('k2:lock')||sql.includes('k2:unlock'))return {rows:[{ok:true}]}
      if(sql.includes('k2:status'))return {rows:[{position:'0'}]}
      if(sql.includes('k2:read')){
        readSql=sql
        return {rows:[{floor:'0',id:null,payload:null}]}
      }
      return {rows:[]}
    }
  }
  let consumed
  try{consumed=await postgres(new Probe()).consume(publicOrder,'inventory',()=>{})}
  catch(e){assert.fail(`consume falhou com ${e?.code??e}`)}
  assert.equal(consumed,false)
  assert.match(readSql,/on\s+true\s+order\s+by\s+e\.pos\s*$/i)
})

test('consume e listen com AbortSignal detectam RETENTION_GAP em events vazia e com BigInt (9 < 10)',async()=>{
  for(const [position,floor] of [['2','5'],['9','10']]){
    class GapProbe extends EventEmitter {
      async query(sql){
        if(sql.includes('k2:meta')){
          const contract=JSON.parse(signature(source));contract.splice(1,1)
          return {rows:[{contract}]}
        }
        if(sql.includes('k2:access')||sql.includes('k2:lock')||sql.includes('k2:unlock'))return {rows:[{ok:true}]}
        if(sql.includes('k2:status'))return {rows:[{position}]}
        if(sql.includes('k2:read'))return {rows:[{floor,id:null,payload:null}]}
        return {rows:[]}
      }
    }
    await assert.rejects(postgres(new GapProbe()).consume(publicOrder,'billing',()=>assert.fail()),{
      code:'RETENTION_GAP',position,floor
    })
  }
})
