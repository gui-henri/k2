import assert from 'node:assert/strict';
import { test } from 'node:test';
import { analyze } from '../contracts.mjs';

function baseline() {
  return {
    topic:'pedido.pago', owner:'pagamentos', subscribers:['financeiro','estoque'],
    producers:[{version:1, fields:{pedido:'string',amount:'BRL.cent'}, sample:{pedido:'p1',amount:4200}}],
    consumers:[
      {team:'financeiro',version:1,fields:{amount:'BRL.cent'},expected:{amount:4200}},
      {team:'estoque',version:1,fields:{pedido:'string'},expected:{pedido:'p1'}}
    ]
  };
}

test('as projeções usam apenas os campos exigidos por cada equipe', () => {
  const input = baseline();
  assert.deepEqual(analyze(input), {topic:input.topic,owner:input.owner,issues:[]});
});

test('a mesma unidade declarada com valor alterado quebra a expectativa de financeiro', () => {
  const input = baseline();
  input.producers[0].sample.amount = 42;
  const report = analyze(input);
  assert.equal(report.issues.length,1);
  assert.partialDeepStrictEqual(report.issues[0],{
    code:'EXAMPLE_MISMATCH',team:'financeiro',field:'amount',producerVersion:1,consumerVersion:1
  });
  assert.ok(report.issues[0].migration?.trim());
});

test('implantação gradual verifica também as duas combinações cruzadas de versões', () => {
  const input = baseline();
  input.producers.push({version:2,fields:{pedido:'string',amount:'BRL.real'},sample:{pedido:'p1',amount:42}});
  input.consumers.push({team:'financeiro',version:2,fields:{amount:'BRL.real'},expected:{amount:42}});
  const original = structuredClone(input);
  const report = analyze(input);
  assert.deepEqual(input, original);
  assert.deepEqual(analyze(input), report);
  assert.equal(report.issues.length,2);
  assert.deepEqual(report.issues.map(i => [i.producerVersion,i.consumerVersion]).sort(), [[1,2],[2,1]]);
  for (const issue of report.issues) {
    assert.partialDeepStrictEqual(issue,{code:'UNIT_MISMATCH',team:'financeiro',field:'amount'});
    assert.ok(issue.migration?.trim());
  }
});

test('manter os dois campos permite ativar o novo leitor após retirar os produtores antigos', () => {
  const input = baseline();
  input.producers.push({
    version:2,fields:{pedido:'string',amount:'BRL.cent',reais:'BRL.real'},
    sample:{pedido:'p1',amount:4200,reais:42}
  });
  assert.deepEqual(analyze(input).issues,[]);
  input.consumers.push({team:'financeiro',version:2,fields:{reais:'BRL.real'},expected:{reais:42}});
  const {issues} = analyze(input);
  assert.equal(issues.length,1);
  assert.partialDeepStrictEqual(issues[0],{
    code:'FIELD_MISSING',team:'financeiro',field:'reais',producerVersion:1,consumerVersion:2
  });
  input.producers.shift();
  assert.deepEqual(analyze(input).issues,[]);
});

test('ausência de contrato e equipe não registrada são diagnosticadas separadamente', () => {
  const input = baseline();
  input.subscribers = ['estoque','auditoria'];
  const {issues} = analyze(input);
  assert.deepEqual(issues.map(i=>[i.code,i.team]).sort(),[
    ['UNKNOWN_CONSUMER','auditoria'],['UNREGISTERED_CONSUMER','financeiro']
  ]);
  for (const issue of issues) assert.ok(issue.migration?.trim());
  input.consumers = [];
  assert.deepEqual(analyze(input).issues.map(i=>i.team).sort(),['auditoria','estoque']);
});

test('diagnósticos de tipo e de exemplo não incluem os valores de nenhum time', () => {
  const input = baseline();
  input.producers[0].sample.pedido = 'SEGREDO_ORIGEM';
  input.consumers[1].expected.pedido = 'SEGREDO_DESTINO';
  input.producers[0].fields.amount = 'string';
  input.producers[0].sample.amount = 'SEGREDO_TIPO';
  const report = analyze(input);
  assert.deepEqual(report.issues.map(i=>[i.code,i.team]).sort(),[
    ['EXAMPLE_MISMATCH','estoque'],['TYPE_MISMATCH','financeiro']
  ]);
  assert.doesNotMatch(JSON.stringify(report),/SEGREDO/);
});

test('descrições inválidas e amostras incompletas não passam como compatíveis', () => {
  for (const change of [
    i => { i.producers[0].version = 0; },
    i => { i.producers.push(structuredClone(i.producers[0])); },
    i => { i.consumers.push(structuredClone(i.consumers[0])); },
    i => { i.subscribers.push('estoque'); },
    i => { i.producers[0].sample.amount = 0.5; },
    i => { i.producers[0].sample.amount = Number.MAX_SAFE_INTEGER + 1; },
    i => { i.consumers[0].fields.amount = 'BRL.real'; i.consumers[0].expected.amount = Infinity; },
    i => { i.consumers[0].expected.extra = 'invalido'; },
    i => { delete i.producers[0].sample.pedido; },
    i => { i.producers[0].fields.pedido = 'str'; },
    i => { i.producers[0].fields.pedido = 'boolean'; },
    i => { i.consumers[0].ignored = true; }
  ]) {
    const input = baseline();
    change(input);
    assert.throws(()=>analyze(input), TypeError, change.toString());
  }
});
