import { test } from 'node:test';
import assert from 'node:assert/strict';
import { impact } from '../impact.mjs';
import sample from '../examples/break.json' with { type:'json' };

test('quebra somente o consumidor do campo e a leitura do histórico', () => {
  assert.deepEqual(impact(sample).issues,[
    {code:'HISTORY_INCOMPATIBLE',key:'centavos',team:'pagamentos'},
    {code:'CONSUMER_BREAK',key:'centavos',team:'financeiro'}
  ]);
  assert.deepEqual(impact({...sample,after:sample.before}).issues,[]);
  assert.throws(()=>impact({...sample,after:{pedido:'str'}}), TypeError);
  assert.throws(()=>impact({...sample,consumers:{' ':sample.before}}), TypeError);
  assert.equal(impact({...sample,after:{pedido:'string'}}).issues[0].code,'CONSUMER_BREAK');
});
