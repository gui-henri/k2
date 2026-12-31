import test from 'node:test'
import assert from 'node:assert/strict'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {event,onInsert,onUpdate,onDelete,postgres,checkEvolution}=pg
const {signature,publicSignature,migration,evolution}=pgMigration

const v1Fields={id:'number'}
const baseDef=event('order.updated','sales',v1Fields)

function isInvalidSource(err){
  return err?.code==='INVALID_SOURCE'
}

function assertNoLeak(err,secrets,label){
  const msg=String(err?.message??'')
  const serialized=JSON.stringify(err)
  for(const secret of secrets){
    assert(!msg.includes(secret),`${label}: mensagem vazou "${secret}"`)
    assert(!serialized.includes(secret),`${label}: erro serializado vazou "${secret}"`)
  }
}

class RegressionSession extends EventEmitter {
  constructor({sig,contractRow,canReadMeta=false}={}){
    super()
    this.signature=sig
    this.contractRow=contractRow
    this.canReadMeta=canReadMeta
    this.log=[]
  }
  async query(sql){
    const tag=sql.match(/\/\* k2:(\w+) \*\//)?.[1]
    this.log.push(tag??sql)
    if(tag==='meta'){
      if(/\.meta\b/i.test(sql)){
        if(!this.canReadMeta)throw Object.assign(Error('permission denied for table meta'),{code:'42501'})
        return {rows:[{signature:this.signature}]}
      }
      if(/\.contract\b/i.test(sql)){
        return {rows:[{contract:this.contractRow}]}
      }
    }
    return {rows:[]}
  }
}

// ---------------------------------------------------------------------------
// 1. Red-first: pg-migration.mts rejeita operation herdada ou não-enumerável
// ---------------------------------------------------------------------------

test('pg-migration rejeita operation herdada do protótipo com INVALID_SOURCE',()=>{
  const inherited=Object.create({operation:'delete'})
  inherited.table='orders'
  inherited.topic='order.updated'
  inherited.owner='sales'
  inherited.fields={...v1Fields}

  assert.throws(()=>signature(inherited),isInvalidSource,'signature deve rejeitar operation herdada')
  assert.throws(()=>publicSignature(inherited),isInvalidSource,'publicSignature deve rejeitar operation herdada')
  assert.throws(()=>migration(inherited),isInvalidSource,'migration deve rejeitar operation herdada')
  assert.throws(()=>evolution(inherited),isInvalidSource,'evolution deve rejeitar operation herdada')
})

test('pg-migration rejeita operation própria não-enumerável com INVALID_SOURCE',()=>{
  const nonEnum={table:'orders',topic:'order.updated',owner:'sales',fields:{...v1Fields}}
  Object.defineProperty(nonEnum,'operation',{value:'delete',enumerable:false})

  assert.throws(()=>signature(nonEnum),isInvalidSource,'signature deve rejeitar operation não-enumerável')
  assert.throws(()=>publicSignature(nonEnum),isInvalidSource,'publicSignature deve rejeitar operation não-enumerável')
  assert.throws(()=>migration(nonEnum),isInvalidSource,'migration deve rejeitar operation não-enumerável')
  assert.throws(()=>evolution(nonEnum),isInvalidSource,'evolution deve rejeitar operation não-enumerável')
})

// ---------------------------------------------------------------------------
// 2. Red-first: postgres.mts snapshot() não vaza exceção de Proxy com trap has
// ---------------------------------------------------------------------------

test('snapshot() em postgres.mts converte exceção de Proxy com trap has em INVALID_SOURCE sem vazar detalhes',()=>{
  const evilProxy=new Proxy({},{has(){throw new Error('PROXY_SECRET_LEAK_123')}})
  const validNext=event('a','b',{id:'number'})

  const checkErr=label=>err=>{
    assert.equal(err?.code,'INVALID_SOURCE',`${label}: esperado INVALID_SOURCE, recebeu ${err?.code??err?.message}`)
    assertNoLeak(err,['PROXY_SECRET_LEAK_123'],label)
    return true
  }

  assert.throws(()=>onInsert('orders',evilProxy),checkErr('onInsert'))
  assert.throws(()=>onUpdate('orders',evilProxy),checkErr('onUpdate'))
  assert.throws(()=>onDelete('orders',evilProxy),checkErr('onDelete'))
  assert.throws(()=>checkEvolution(evilProxy,validNext),checkErr('checkEvolution'))
})

// ---------------------------------------------------------------------------
// 3. Guardas de regressão
// ---------------------------------------------------------------------------

test('evolution() lê getter mutável em operation uma única vez e gera SQL idêntico a onDelete',()=>{
  const expectedSql=evolution(onDelete('orders',baseDef))
  let reads=0
  const mutable={
    table:'orders',
    topic:'order.updated',
    owner:'sales',
    fields:{...v1Fields},
    get operation(){return ++reads===1?'delete':'insert'}
  }
  const actualSql=evolution(mutable)
  assert.equal(reads,1,'getter de operation deve ser lido exatamente uma vez')
  assert.equal(actualSql,expectedSql)
})

test('parseSignature rejeita formato 1 com elemento extra de operação em meta (6) e contract (5)',async()=>{
  const delSrc=onDelete('orders',baseDef)
  const fields=[['id','number']]

  const badMetaSession=new RegressionSession({
    sig:JSON.stringify([1,'orders','order.updated','sales',fields,'update']),
    canReadMeta:true
  })
  await assert.rejects(postgres(badMetaSession).status(delSrc,'inventory'),{code:'CONTRACT_MISMATCH'})
  assert.deepEqual(badMetaSession.log,['meta'])

  const badContractSession=new RegressionSession({
    contractRow:[1,'order.updated','sales',fields,'update']
  })
  await assert.rejects(postgres(badContractSession).status(baseDef,'inventory'),{code:'CONTRACT_MISMATCH'})
  assert.deepEqual(badContractSession.log,['meta'])
})

test('snapshot() em postgres.mts rejeita operation herdada do protótipo e não-enumerável',()=>{
  const inherited=Object.create({operation:'delete'})
  inherited.topic='order.updated'
  inherited.owner='sales'
  inherited.fields={...v1Fields}

  const nonEnum={topic:'order.updated',owner:'sales',fields:{...v1Fields}}
  Object.defineProperty(nonEnum,'operation',{value:'delete',enumerable:false})

  for(const [label,bad] of [['herdada',inherited],['não-enumerável',nonEnum]]){
    assert.throws(()=>onInsert('orders',bad),isInvalidSource,`onInsert deve rejeitar operation ${label}`)
    assert.throws(()=>onUpdate('orders',bad),isInvalidSource,`onUpdate deve rejeitar operation ${label}`)
    assert.throws(()=>onDelete('orders',bad),isInvalidSource,`onDelete deve rejeitar operation ${label}`)
    assert.throws(()=>checkEvolution(bad,baseDef),isInvalidSource,`checkEvolution(current) deve rejeitar operation ${label}`)
    assert.throws(()=>checkEvolution(baseDef,bad),isInvalidSource,`checkEvolution(next) deve rejeitar operation ${label}`)
  }
})
