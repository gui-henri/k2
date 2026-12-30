import test from 'node:test'
import assert from 'node:assert/strict'
import {createHash} from 'node:crypto'
import {EventEmitter} from 'node:events'
import * as pg from '../postgres.mts'
import * as pgMigration from '../pg-migration.mts'

const {event,onInsert,postgres,checkEvolution}=pg
const {migration,evolution,signature}=pgMigration

const SECRET_ERR='SECRET_SAMPLE_991'
const LEGACY_MIGRATION_SHA256='042b0ac21202813fa8b058d8ff2d434e6acc58f88986a6fc63eda4a3b87f2839'
const LEGACY_EVOLUTION_SHA256='0a8868faa8dfdc92589d0a3db246c099794fb4023f6a0407c4ae539dc8146c41'

const LEGACY_MIGRATION_CAPTURE_TAIL=[
  '  -- search_path = pg_catalog keeps functions/operators safe; always schema-qualify tables and non-keyword types.',
  '  create function "k2_order.created".capture() returns trigger',
  '    language plpgsql security definer set search_path = pg_catalog as $capture$',
  '    declare next_pos bigint;',
  '    begin',
  '      update "k2_order.created".head set pos=pos+1 returning pos into strict next_pos;',
  '      insert into "k2_order.created".events(pos,payload) values(next_pos,pg_catalog.jsonb_build_object(\'code\', NEW."code", \'id\', NEW."id", \'paid\', NEW."paid"));',
  '      perform pg_catalog.pg_notify(\'k2_order.created\',\'\');',
  '      return null;',
  '    end;',
  '    $capture$;',
  '  revoke execute on function "k2_order.created".capture() from public;',
  '  create constraint trigger "k2_order.created" after insert on public."orders"',
  '    deferrable initially deferred for each row execute function "k2_order.created".capture();',
  'end;',
  '$install$;'
].join('\n')

const LEGACY_EVOLUTION_CAPTURE_TAIL=[
  '  -- search_path = pg_catalog keeps functions/operators safe; always schema-qualify tables and non-keyword types.',
  '  create or replace function "k2_order.created".capture() returns trigger',
  '    language plpgsql security definer set search_path = pg_catalog as $capture$',
  '    declare next_pos bigint;',
  '    begin',
  '      update "k2_order.created".head set pos=pos+1 returning pos into strict next_pos;',
  '      insert into "k2_order.created".events(pos,payload) values(next_pos,pg_catalog.jsonb_build_object(\'code\', NEW."code", \'id\', NEW."id", \'paid\', NEW."paid\"));',
  '      perform pg_catalog.pg_notify(\'k2_order.created\',\'\');',
  '      return null;',
  '    end;',
  '    $capture$;',
  '  revoke execute on function "k2_order.created".capture() from public;',
  '  update "k2_order.created".meta set signature = expected;',
  'end;',
  '$evolve$;'
].join('\n')

function sha256(text){
  return createHash('sha256').update(text,'utf8').digest('hex')
}

function assertNoLeak(err,secrets,label){
  const msg=String(err?.message??'')
  const serialized=JSON.stringify(err)
  for(const s of secrets){
    assert(!msg.includes(s),`${label}: mensagem de erro expôs valor proibido`)
    assert(!serialized.includes(s),`${label}: erro serializado expôs valor proibido`)
  }
}

function assertReportNoLeak(report,secrets,label){
  const serialized=JSON.stringify(report)
  for(const s of secrets){
    assert(!serialized.includes(s),`${label}: relatório expôs valor proibido`)
  }
}

function nullProto(entries){
  return Object.assign(Object.create(null),entries)
}

function nonPlainVariants(entries){
  class Box {}
  const box=new Box()
  Object.assign(box,entries)
  return [
    ['Object.create(proto com campos)',Object.create(entries)],
    ['Object.create(proto customizado + own)',Object.assign(Object.create({inherited:true}),entries)],
    ['Date com campos próprios',Object.assign(new Date(0),entries)],
    ['Map com campos próprios',Object.assign(new Map(),entries)],
    ['instância de classe',box]
  ]
}

class RegressionSession extends EventEmitter {
  constructor({items=[],sig,allowedGroups=['billing','audit'],offsets=new Map()}={}){
    super()
    this.items=items
    this.signature=sig
    this.allowedGroups=new Set(allowedGroups)
    this.offsets=new Map(offsets)
    this.log=[]
  }
  async query(sql,args=[]){
    const op=sql.match(/\/\* k2:(\w+) \*\//)?.[1]??sql
    this.log.push(op)
    const g=args[0]
    const pos=this.offsets.get(g)??0
    let rows=[]
    if(op==='meta'){
      const contract=JSON.parse(this.signature)
      contract.splice(1,1)
      rows=[{contract}]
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

// ---------------------------------------------------------------------------
// I1 — TOCTOU & getter error leakage in checkEvolution
// ---------------------------------------------------------------------------

test('I1: checkEvolution faz snapshot único de currentSample e nextSample com getters mutáveis',()=>{
  const v1=event('order.settled','sales',{order_id:'bigint',amount:'numeric'})
  const v2=event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'})

  // Ambos retornam '42.50' na primeira leitura e valores divergentes nas seguintes.
  let curReadsA=0
  let nxtReadsA=0
  const reportA=checkEvolution(v1,v2,[],{
    currentSample:{
      order_id:'9007199254740993',
      get amount(){return ++curReadsA===1?'42.50':'99.99'}
    },
    nextSample:{
      order_id:'9007199254740993',
      get amount(){return ++nxtReadsA===1?'42.50':'88.88'},
      paid:true
    }
  })
  assert.equal(curReadsA,1,'currentSample.amount deve ser lido exatamente uma vez')
  assert.equal(nxtReadsA,1,'nextSample.amount deve ser lido exatamente uma vez')
  assert.equal(reportA.compatible,true,'snapshot de valores iguais deve permanecer compatível')
  assert.deepEqual(reportA.issues,[])

  // Divergência de escala na 1ª leitura ('42.50' vs '42.5') mascarada por '99.99' nas seguintes.
  let curReadsB=0
  let nxtReadsB=0
  const reportB=checkEvolution(v1,v2,[],{
    currentSample:{
      order_id:'9007199254740993',
      get amount(){return ++curReadsB===1?'42.50':'99.99'}
    },
    nextSample:{
      order_id:'9007199254740993',
      get amount(){return ++nxtReadsB===1?'42.5':'99.99'},
      paid:true
    }
  })
  assert.equal(curReadsB,1,'currentSample.amount deve ser lido exatamente uma vez')
  assert.equal(nxtReadsB,1,'nextSample.amount deve ser lido exatamente uma vez')
  assert.equal(reportB.compatible,false,'snapshot divergente na escala deve detectar EXAMPLE_MISMATCH')
  assert(reportB.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.scope==='producer'&&i.field==='amount'))
  assertReportNoLeak(reportB,['42.50','42.5','99.99','9007199254740993'],'checkEvolution TOCTOU sample')

  // Getter válido na 1ª leitura e inválido ('NaN') na 2ª não pode burlar validação nem gerar falso mismatch.
  let curReadsC=0
  const reportC=checkEvolution(v1,v2,[],{
    currentSample:{
      order_id:'1',
      get amount(){return ++curReadsC===1?'42.50':'NaN'}
    },
    nextSample:{order_id:'1',amount:'42.50',paid:true}
  })
  assert.equal(curReadsC,1,'currentSample.amount deve ser lido exatamente uma vez')
  assert.equal(reportC.compatible,true)
  assert.deepEqual(reportC.issues,[])

  // Mesmo princípio para currentUnits / nextUnits / consumer.units.
  let cuReads=0
  let nuReads=0
  let consUReads=0
  const unitReport=checkEvolution(v1,v2,[
    {team:'billing',contract:v1,units:{get amount(){return ++consUReads===1?'BRL':'JPY'}}}
  ],{
    currentUnits:{get amount(){return ++cuReads===1?'BRL':'USD'}},
    nextUnits:{get amount(){return ++nuReads===1?'BRL':'EUR'}}
  })
  assert.equal(cuReads,1,'currentUnits.amount deve ser lido exatamente uma vez')
  assert.equal(nuReads,1,'nextUnits.amount deve ser lido exatamente uma vez')
  assert.equal(consUReads,1,'consumer.units.amount deve ser lido exatamente uma vez')
  assert.equal(unitReport.compatible,true)
  assert.deepEqual(unitReport.issues,[])
})

test('I1: checkEvolution faz snapshot único de consumer.expected (getter mutando na 3ª leitura)',()=>{
  const v1=event('order.settled','sales',{order_id:'bigint',amount:'numeric'})
  const v2=event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'})

  let expReads=0
  const report=checkEvolution(v1,v2,[
    {
      team:'billing',
      contract:v1,
      expected:{
        order_id:'9007199254740993',
        get amount(){return ++expReads<=2?'42.50':'NaN'}
      }
    }
  ],{
    currentSample:{order_id:'9007199254740993',amount:'42.50'},
    nextSample:{order_id:'9007199254740993',amount:'42.50',paid:true}
  })
  assert.equal(expReads,1,'consumer.expected.amount deve ser lido exatamente uma vez')
  assert.equal(report.compatible,true,'getter mutando após a 1ª leitura não pode gerar falso EXAMPLE_MISMATCH')
  assert.deepEqual(report.issues,[])

  // Divergência na 1ª leitura ('42.5') mascarada por '42.50' nas leituras seguintes.
  let expReadsB=0
  const reportB=checkEvolution(v1,v2,[
    {
      team:'billing',
      contract:v1,
      expected:{
        order_id:'9007199254740993',
        get amount(){return ++expReadsB===1?'42.5':'42.50'}
      }
    }
  ],{
    currentSample:{order_id:'9007199254740993',amount:'42.50'},
    nextSample:{order_id:'9007199254740993',amount:'42.50',paid:true}
  })
  assert.equal(expReadsB,1,'consumer.expected.amount deve ser lido exatamente uma vez')
  assert.equal(reportB.compatible,false)
  assert(reportB.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.scope==='consumer'&&i.team==='billing'&&i.field==='amount'))
  assertReportNoLeak(reportB,['42.5','42.50','9007199254740993'],'checkEvolution TOCTOU consumer.expected')
})

test('I1: checkEvolution converte getters que lançam exceção em INVALID_SOURCE/INVALID_CONSUMER sem vazamento',()=>{
  const v1=event('order.settled','sales',{order_id:'bigint',amount:'numeric'})
  const v2=event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'})
  const boom=()=>{throw Error(SECRET_ERR)}

  const sourceCases=[
    ['currentSample.amount',()=>checkEvolution(v1,v2,[],{currentSample:{get amount(){return boom()}}})],
    ['nextSample.amount',()=>checkEvolution(v1,v2,[],{nextSample:{get amount(){return boom()}}})],
    ['currentUnits.amount',()=>checkEvolution(v1,v2,[],{currentUnits:{get amount(){return boom()}}})],
    ['nextUnits.amount',()=>checkEvolution(v1,v2,[],{nextUnits:{get amount(){return boom()}}})],
    ['checks.currentSample',()=>checkEvolution(v1,v2,[],{get currentSample(){return boom()}})],
    ['checks.nextSample',()=>checkEvolution(v1,v2,[],{get nextSample(){return boom()}})],
    ['checks.currentUnits',()=>checkEvolution(v1,v2,[],{get currentUnits(){return boom()}})],
    ['checks.nextUnits',()=>checkEvolution(v1,v2,[],{get nextUnits(){return boom()}})]
  ]
  for(const [label,run] of sourceCases){
    assert.throws(run,err=>{
      assert.equal(err?.code,'INVALID_SOURCE',`${label} deve lançar INVALID_SOURCE`)
      assertNoLeak(err,[SECRET_ERR],label)
      return true
    },`${label} deve falhar com INVALID_SOURCE sem vazamento`)
  }

  const consumerCases=[
    ['consumer.expected.amount',()=>checkEvolution(v1,v2,[{team:'billing',contract:v1,expected:{get amount(){return boom()}}}])],
    ['consumer.units.amount',()=>checkEvolution(v1,v2,[{team:'billing',contract:v1,units:{get amount(){return boom()}}}])],
    ['consumer.expected getter',()=>checkEvolution(v1,v2,[{team:'billing',contract:v1,get expected(){return boom()}}])],
    ['consumer.units getter',()=>checkEvolution(v1,v2,[{team:'billing',contract:v1,get units(){return boom()}}])],
    ['consumer.team getter',()=>checkEvolution(v1,v2,[{get team(){return boom()},contract:v1}])],
    ['consumer.contract getter',()=>checkEvolution(v1,v2,[{team:'billing',get contract(){return boom()}}])]
  ]
  for(const [label,run] of consumerCases){
    assert.throws(run,err=>{
      assert.equal(err?.code,'INVALID_CONSUMER',`${label} deve lançar INVALID_CONSUMER`)
      assertNoLeak(err,[SECRET_ERR],label)
      return true
    },`${label} deve falhar com INVALID_CONSUMER sem vazamento`)
  }
})

test('I1: checkEvolution rejeita protótipos não planos em samples/units e aceita Object.create(null)',()=>{
  const v1=event('order.settled','sales',{order_id:'bigint',amount:'numeric'})
  const v2=event('order.settled','sales',{order_id:'bigint',amount:'numeric',paid:'boolean'})

  for(const [label,bad] of nonPlainVariants({amount:'42.50'})){
    assert.throws(
      ()=>checkEvolution(v1,v2,[],{currentSample:bad}),
      err=>err?.code==='INVALID_SOURCE',
      `currentSample deve rejeitar ${label}`
    )
    assert.throws(
      ()=>checkEvolution(v1,v2,[],{nextSample:bad}),
      err=>err?.code==='INVALID_SOURCE',
      `nextSample deve rejeitar ${label}`
    )
    assert.throws(
      ()=>checkEvolution(v1,v2,[{team:'billing',contract:v1,expected:bad}]),
      err=>err?.code==='INVALID_CONSUMER',
      `consumer.expected deve rejeitar ${label}`
    )
  }

  for(const [label,bad] of nonPlainVariants({amount:'BRL'})){
    assert.throws(
      ()=>checkEvolution(v1,v2,[],{currentUnits:bad}),
      err=>err?.code==='INVALID_SOURCE',
      `currentUnits deve rejeitar ${label}`
    )
    assert.throws(
      ()=>checkEvolution(v1,v2,[],{nextUnits:bad}),
      err=>err?.code==='INVALID_SOURCE',
      `nextUnits deve rejeitar ${label}`
    )
    assert.throws(
      ()=>checkEvolution(v1,v2,[{team:'billing',contract:v1,units:bad}]),
      err=>err?.code==='INVALID_CONSUMER',
      `consumer.units deve rejeitar ${label}`
    )
  }

  // Controle positivo: Object.create(null) é um registro plano válido.
  const okReport=checkEvolution(v1,v2,[
    {
      team:'billing',
      contract:v1,
      units:nullProto({amount:'BRL'}),
      expected:nullProto({order_id:'9007199254740993',amount:'42.50'})
    }
  ],{
    currentUnits:nullProto({amount:'BRL'}),
    nextUnits:nullProto({amount:'BRL'}),
    currentSample:nullProto({order_id:'9007199254740993',amount:'42.50'}),
    nextSample:nullProto({order_id:'9007199254740993',amount:'42.50',paid:true})
  })
  assert.equal(okReport.compatible,true)
  assert.deepEqual(okReport.issues,[])
})

// ---------------------------------------------------------------------------
// I2 — Multiple reads of record[key] in projectPayload & mutable return in event().check
// ---------------------------------------------------------------------------

test('I2: consume() e listen() fazem snapshot único do payload e nunca entregam valor não validado',async()=>{
  const def=event('order.settled','sales',{order_id:'bigint',paid:'boolean',amount:'numeric'})
  const src=onInsert('orders',def)
  const sig=signature(src)

  for(const mode of ['consume','listen']){
    for(const [label,switchAfter] of [['muta na 3ª leitura',2],['muta na 2ª leitura',1]]){
      let n=0
      const row={
        order_id:'1',
        paid:true,
        get amount(){return ++n<=switchAfter?'42.50':'NaN'}
      }
      const c=new RegressionSession({items:[row],sig})
      const seen=[]
      const stop=new AbortController()
      let rejected=null
      try{
        if(mode==='consume'){
          await postgres(c).consume(def,'billing',(data,id)=>{
            seen.push({id,amount:data.amount})
          },{attempts:1})
        }else{
          await postgres(c).listen(def,'audit',(data,id)=>{
            seen.push({id,amount:data.amount})
            stop.abort()
          },{attempts:1,signal:stop.signal})
        }
      }catch(err){
        rejected=err
      }
      for(const item of seen){
        assert.notEqual(item.amount,'NaN',`${mode} (${label}): handler nunca deve receber valor não validado`)
        assert.equal(item.amount,'42.50',`${mode} (${label}): handler deve receber o valor validado`)
      }
      if(rejected){
        assert.equal(rejected.code,'INVALID_PAYLOAD',`${mode} (${label}): falha deve ser INVALID_PAYLOAD`)
        assert.equal(seen.length,0)
      }else{
        assert.equal(seen.length,1)
        assert.equal(n,1,`${mode} (${label}): getter do payload deve ser lido exatamente uma vez`)
      }
    }
  }
})

test('I2: contract.check() retorna cópia plana com valor validado em strict=true e strict=false',()=>{
  const def=event('order.settled','sales',{order_id:'bigint',paid:'boolean',amount:'numeric'})

  // strict = true
  let nStrict=0
  const inputStrict={
    order_id:'1',
    paid:true,
    get amount(){return ++nStrict===1?'42.50':'NaN'}
  }
  const checkedStrict=def.check(inputStrict,true)
  assert.equal(nStrict,1,'check(data, true) deve ler cada propriedade exatamente uma vez')
  assert.notEqual(checkedStrict,inputStrict,'check(data, true) deve retornar cópia plana')
  assert.equal(checkedStrict.amount,'42.50')
  assert.equal(checkedStrict.amount,'42.50','leituras subsequentes do retorno não podem reexecutar o getter')
  assert.equal(Object.getOwnPropertyDescriptor(checkedStrict,'amount')?.value,'42.50')
  assert.equal(inputStrict.amount,'NaN','controle: getter original mutou após validação')
  assert.equal(checkedStrict.amount,'42.50','retorno permanece imune à mutação posterior do getter original')

  // Extra key continua rejeitada quando strict = true
  assert.throws(()=>def.check({order_id:'1',paid:true,amount:'42.50',extra:'x'},true),TypeError)

  // strict = false
  let nLoose=0
  const inputLoose={
    order_id:'1',
    paid:true,
    extra:'x',
    get amount(){return ++nLoose===1?'42.50':'NaN'}
  }
  const checkedLoose=def.check(inputLoose,false)
  assert.equal(nLoose,1,'check(data, false) deve ler cada propriedade exatamente uma vez')
  assert.notEqual(checkedLoose,inputLoose,'check(data, false) deve retornar cópia plana')
  assert.equal(checkedLoose.amount,'42.50')
  assert.equal(checkedLoose.amount,'42.50','leituras subsequentes do retorno não podem reexecutar o getter')
  assert.equal(Object.getOwnPropertyDescriptor(checkedLoose,'amount')?.value,'42.50')
  assert.equal(inputLoose.amount,'NaN','controle: getter original mutou após validação')
  assert.equal(checkedLoose.amount,'42.50','retorno permanece imune à mutação posterior do getter original')
})

// ---------------------------------------------------------------------------
// M1 — Very long numeric string in bigint
// ---------------------------------------------------------------------------

test('M1: bigint muito longo falha rápido sem crash e sem vazamento em check, consume e listen',async()=>{
  const def=event('order.settled','sales',{order_id:'bigint'})
  const src=onInsert('orders',def)
  const sig=signature(src)
  const huge='9'.repeat(10000)
  const negHuge='-'+huge

  // Limites válidos de int8 (19 e 20 chars) continuam aceitos.
  assert.equal(def.check({order_id:'9223372036854775807'}).order_id,'9223372036854775807')
  assert.equal(def.check({order_id:'-9223372036854775808'}).order_id,'-9223372036854775808')

  for(const bad of [huge,negHuge,'9'.repeat(25)]){
    const start=performance.now()
    let thrown=null
    try{
      def.check({order_id:bad})
    }catch(err){
      thrown=err
    }
    const elapsedMs=performance.now()-start
    assert(thrown instanceof TypeError,'check() deve rejeitar bigint muito longo com TypeError')
    assert(elapsedMs<100,`check() deve falhar rápido para bigint muito longo (levou ${elapsedMs.toFixed(2)}ms)`)
    assertNoLeak(thrown,[bad],'check() bigint muito longo')

    for(const mode of ['consume','listen']){
      const c=new RegressionSession({items:[{order_id:bad}],sig})
      let called=false
      const task=mode==='consume'
        ?postgres(c).consume(def,'billing',()=>{called=true},{attempts:1})
        :postgres(c).listen(def,'billing',()=>{called=true},{attempts:1})
      await assert.rejects(task,err=>{
        assert.equal(err?.code,'INVALID_PAYLOAD')
        assert.equal(err?.eventId,'1')
        assertNoLeak(err,[bad],`${mode} bigint muito longo`)
        return true
      })
      assert.equal(called,false)
      assert.equal(c.offsets.get('billing'),0)
      assert.equal(c.log.includes('ack'),false)
    }
  }

  // checkEvolution também rejeita sem vazamento.
  const nextDef=event('order.settled','sales',{order_id:'bigint',paid:'boolean'})
  assert.throws(
    ()=>checkEvolution(def,nextDef,[],{currentSample:{order_id:huge}}),
    err=>{
      assert.equal(err?.code,'INVALID_SOURCE')
      assertNoLeak(err,[huge],'checkEvolution currentSample bigint muito longo')
      return true
    }
  )
  assert.throws(
    ()=>checkEvolution(def,nextDef,[{team:'billing',contract:def,expected:{order_id:huge}}]),
    err=>{
      assert.equal(err?.code,'INVALID_CONSUMER')
      assertNoLeak(err,[huge],'checkEvolution consumer.expected bigint muito longo')
      return true
    }
  )
})

// ---------------------------------------------------------------------------
// M4 — Additional edge cases
// ---------------------------------------------------------------------------

test('M4: casos de borda inválidos para bigint e numeric falham fechado',async()=>{
  const bigintDef=event('order.settled','sales',{order_id:'bigint'})
  const numericDef=event('order.settled','sales',{amount:'numeric'})
  const bigintSig=signature(onInsert('orders',bigintDef))
  const numericSig=signature(onInsert('orders',numericDef))

  const invalidEdgeValues=[
    '-0.0',
    '-0.000000',
    '00',
    '-01',
    '1\n',
    '\n1',
    '1.2.',
    '1..2',
    new String('1.00'),
    undefined,
    []
  ]

  for(const bad of invalidEdgeValues){
    const label=bad instanceof String?'new String(...)':String(bad)

    assert.throws(()=>bigintDef.check({order_id:bad}),TypeError,`bigint check() deve rejeitar ${label}`)
    const bc=new RegressionSession({items:[{order_id:bad}],sig:bigintSig})
    let bCalled=false
    await assert.rejects(
      postgres(bc).consume(bigintDef,'billing',()=>{bCalled=true},{attempts:1}),
      {code:'INVALID_PAYLOAD',eventId:'1'},
      `bigint consume() deve rejeitar ${label}`
    )
    assert.equal(bCalled,false)
    assert.equal(bc.offsets.get('billing'),0)
    assert.equal(bc.log.includes('ack'),false)

    assert.throws(()=>numericDef.check({amount:bad}),TypeError,`numeric check() deve rejeitar ${label}`)
    const nc=new RegressionSession({items:[{amount:bad}],sig:numericSig})
    let nCalled=false
    await assert.rejects(
      postgres(nc).consume(numericDef,'billing',()=>{nCalled=true},{attempts:1}),
      {code:'INVALID_PAYLOAD',eventId:'1'},
      `numeric consume() deve rejeitar ${label}`
    )
    assert.equal(nCalled,false)
    assert.equal(nc.offsets.get('billing'),0)
    assert.equal(nc.log.includes('ack'),false)
  }
})

test('M4: checkEvolution detecta EXAMPLE_MISMATCH para number trocando 0 por -0',()=>{
  const v1=event('metric.recorded','sales',{count:'number'})
  const v2=event('metric.recorded','sales',{count:'number',flag:'boolean'})

  const prodReport=checkEvolution(v1,v2,[],{
    currentSample:{count:0},
    nextSample:{count:-0,flag:true}
  })
  assert.equal(prodReport.compatible,false,'troca de 0 para -0 em number deve ser incompatível via Object.is')
  assert(prodReport.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.scope==='producer'&&i.field==='count'))

  const consReport=checkEvolution(v1,v2,[
    {team:'analytics',contract:v1,expected:{count:0}}
  ],{
    currentSample:{count:-0},
    nextSample:{count:-0,flag:true}
  })
  assert.equal(consReport.compatible,false,'divergência de 0 vs -0 contra consumer.expected deve ser detectada')
  assert(consReport.issues.some(i=>i.code==='EXAMPLE_MISMATCH'&&i.severity==='error'&&i.scope==='consumer'&&i.team==='analytics'&&i.field==='count'))
})

test('M4: snapshot byte-a-byte de SQL legado (number/string/boolean) sem INVALID_NUMERIC, 22P02 ou ::pg_catalog.text',()=>{
  const legacySrc=onInsert('orders',event('order.created','sales',{id:'number',code:'string',paid:'boolean'}))
  const migSql=migration(legacySrc)
  const evoSql=evolution(legacySrc)

  for(const [label,sql] of [['migration',migSql],['evolution',evoSql]]){
    assert.equal(sql.includes('INVALID_NUMERIC'),false,`${label} legado não deve conter INVALID_NUMERIC`)
    assert.equal(sql.includes('22P02'),false,`${label} legado não deve conter 22P02`)
    assert.equal(sql.includes('::pg_catalog.text'),false,`${label} legado não deve conter ::pg_catalog.text`)
  }

  assert.equal(
    migSql.slice(migSql.indexOf('  -- search_path = pg_catalog')),
    LEGACY_MIGRATION_CAPTURE_TAIL,
    'bloco capture() de migration legada deve permanecer idêntico byte a byte'
  )
  assert.equal(
    evoSql.slice(evoSql.indexOf('  -- search_path = pg_catalog')),
    LEGACY_EVOLUTION_CAPTURE_TAIL,
    'bloco capture() de evolution legada deve permanecer idêntico byte a byte'
  )
  assert.equal(sha256(migSql),LEGACY_MIGRATION_SHA256,'DDL completo de migration legada mudou byte a byte')
  assert.equal(sha256(evoSql),LEGACY_EVOLUTION_SHA256,'DDL completo de evolution legada mudou byte a byte')
})
