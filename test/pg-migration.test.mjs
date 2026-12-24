import test from 'node:test'
import assert from 'node:assert/strict'
import {migration,signature} from '../pg-migration.mts'

const source = {table:'orders',topic:'order.created',owner:'shop',
  fields:{id:'number',code:'string',paid:'boolean'}}

test('migração PG limita a projeção e notifica apenas depois de registrar o evento',()=>{
  const sql=migration(source)
  assert.match(sql,/create schema "k2_order\.created"/i)
  assert.match(sql,/create constraint trigger .* after insert on public\."orders"/i)
  assert.match(sql,/deferrable initially deferred for each row/i)
  assert.deepEqual((sql.match(/new\."[^"]+"/gi)??[]).map(x=>x.toLowerCase()).sort(),
    ['new."code"','new."id"','new."paid"'])
  assert.doesNotMatch(sql,/to_jsonb\(new\)|row_to_json\(new\)/i)
  assert.match(sql,/security definer set search_path = pg_catalog/i)
  assert.match(sql,/update "k2_order\.created"\.head set pos\s*=\s*pos\s*\+\s*1[\s\S]+insert into "k2_order\.created"\.events[\s\S]+pg_notify\('k2_order.created',\s*''\)/i)
})

test('assinatura estável e incompatibilidade explícita sem substituir objetos do usuário',()=>{
  const sql=migration(source)
  assert.equal(signature(source),signature({...source,fields:{paid:'boolean',id:'number',code:'string'}}))
  for(const change of [{owner:'billing'},{table:'sales'},{topic:'other'},{fields:{id:'string'}}]){
    assert.notEqual(signature(source),signature({...source,...change}))
  }
  assert.match(sql,/create table "k2_order\.created"\.meta/i)
  assert.match(sql,/attnotnull/i)
  for(const code of ['K2001','K2002','K2003'])assert(sql.includes(code))
  assert.doesNotMatch(sql,/drop |truncate |create or replace /i)
})

test('identificadores são validados e o proprietário não injeta SQL',()=>{
  for(const patch of [{topic:'other";--'},{topic:'x'.repeat(49)},{table:'x.y'},{table:'orders;--'},
    {fields:{}},{fields:{id:'date'}},{fields:{'id"':'number'}},{owner:' '},
    {fields:Object.fromEntries(Array.from({length:51},(_,i)=>['f'+i,'number']))}]){
    assert.throws(()=>migration({...source,...patch}),/INVALID_SOURCE/)
  }
  const owner="equipe' $k2$; drop table users; --"
  const sql=migration({...source,owner})
  assert(!sql.includes('drop table users'))
  assert(signature({...source,owner}).includes(owner))
})

test('SQL usa exatamente o identificador validado, mesmo com getter mutável',()=>{
  let reads=0
  const sql=migration({...source,get table(){return ++reads===1?'orders':'troca";--'}})
  assert.equal(sql,migration(source))
})
