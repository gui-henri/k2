import test from 'node:test';
import assert from 'node:assert/strict';
import { event } from '../kit.mts';
import { Log } from '../engine.mjs';

test('contrato rejeita entrada inválida e leitura incompatível sem confirmar', t => {
  const log = new Log(':memory:');
  t.after(() => log.close());
  const paid = event('paid','billing',{amount:'number'});
  for (const data of [{amount:'1'},{},{amount:1,x:2}]) {
    assert.throws(() => paid.emit(log,data), TypeError);
  }
  assert.equal(paid.status(log,'a').pending,0);
  paid.emit(log,{amount:1});
  const broken = event('paid','billing',{amount:'string'});
  assert.throws(() => broken.next(log,'a',()=>{}), /billing.*amount/);
  assert.equal(paid.status(log,'a').pending,1);
  const seen = [];
  paid.next(log,'a',data => { seen.push(data.amount); });
  assert.deepEqual(seen,[1]);
});

test('campos não enumeráveis e geradores não avançam o fluxo', t => {
  const log = new Log(':memory:');
  t.after(() => log.close());
  const paid = event('paid','billing',{amount:'number'});
  assert.throws(() => paid.emit(log,Object.defineProperty({},'amount',{value:2})), TypeError);
  paid.emit(log,{amount:2});
  for (const fn of [function* () {}, async function* () {}]) {
    assert.throws(() => paid.next(log,'a',fn),TypeError);
    assert.deepEqual(paid.status(log,'a'),{cursor:0,pending:1});
  }
});
