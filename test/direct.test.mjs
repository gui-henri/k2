import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Log } from '../engine.mjs';

test('worker indisponível perde envio direto sem retenção, log permite leitura tardia', t => {
  const log = new Log(':memory:');
  t.after(()=>log.close());
  const received = [];
  let online = false;
  function deliver(value) {
    if (!online) throw Error('offline');
    received.push(value);
  }
  assert.throws(()=>deliver(42),/offline/);
  log.append('paid',42);
  online = true;
  assert.deepEqual(received,[]);
  log.consume('paid','billing',({payload})=>deliver(payload));
  assert.deepEqual(received,[42]);
});
