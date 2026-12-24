import test from 'node:test';
import assert from 'node:assert/strict';
import { Log } from '../engine.mjs';
import { analyze } from '../contracts.mjs';
import { publish } from '../examples/contracts/safe/pagamentos/publish.mjs';
import inventory from '../examples/contracts/safe/inventory.json' with { type:'json' };
import producers from '../examples/contracts/safe/pagamentos/producers.json' with { type:'json' };
import consumers from '../examples/contracts/safe/operacoes/consumers.json' with { type:'json' };

test('o produtor v2 publica exatamente a amostra verificada pelo financeiro', t => {
  const log = new Log(':memory:');
  t.after(()=>log.close());
  publish(log,'p1',4200);
  const active = producers.find(p=>p.version === 2);
  let sample;
  assert.ok(log.consume(inventory.topic,'contract-test',event=>{ sample = event.payload; }));
  const report = analyze({...inventory,consumers,producers:[{...active,sample}]});
  assert.deepEqual(report.issues,[]);
  assert.deepEqual(sample,active.sample);
  assert.equal(log.status(inventory.topic,'contract-test').pending,0);
});
