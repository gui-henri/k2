import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Store } from '../lab/store.mjs';
import { startWorker } from '../lab/worker.mjs';

function directory(t) {
  const dir = mkdtempSync(join(tmpdir(),'delivery-'));
  t.after(() => rmSync(dir,{recursive:true,force:true,maxRetries:3}));
  return dir;
}

const event = id => ({id,centavos:4200});

test('envio direto preserva pedidos sem guardar trabalho para a próxima execução', t => {
  const dir = directory(t);
  let store = new Store(dir,'direct',1);
  try {
    assert.equal(store.submit(7),true);
    assert.equal(store.submit(2),true);
  } finally { store.close(); }
  store = new Store(dir,'direct',1);
  try {
    assert.deepEqual(store.status(),{orders:[7,2],pending:0});
    assert.equal(store.peek(),null);
  } finally { store.close(); }
});

for (const strategy of ['direct','outbox','log','journal']) {
  test(strategy+' falha entre gravações expõe a fronteira da transação', t => {
    const dir = directory(t);
    const store = new Store(dir,strategy);
    const failure = Error('STOP');
    try {
      assert.throws(()=>store.submit(1,stage=>{
        if (stage === 'between') throw failure;
      }),error=>error===failure);
      assert.deepEqual(store.status(),{orders:['outbox','journal'].includes(strategy)?[]:[1],pending:0});
      assert.equal(store.peek(),null);
    } finally { store.close(); }
  });
}

test('indisponibilidade e timeout antes do efeito não registram cobrança', async t => {
  const worker = await startWorker(directory(t));
  try {
    for (const fault of ['offline','timeout']) {
      assert.equal(await worker.send(event(1),fault),fault);
      assert.deepEqual(worker.effects(),[]);
    }
    assert.equal(await worker.send(event(1)),'ok');
    assert.deepEqual(worker.effects(),[1]);
  } finally { await worker.close(); }
  assert.equal(await worker.send(event(2)),'down');
});

for (const dedupe of [false,true]) {
  test('resposta perdida e reinício do destino com deduplicação '+dedupe, async t => {
    const dir = directory(t);
    let worker = await startWorker(dir,dedupe);
    try {
      assert.equal(await worker.send(event(9),'lost'),'lost');
      assert.deepEqual(worker.effects(),[9]);
    } finally { await worker.close(); }
    worker = await startWorker(dir,dedupe);
    try {
      assert.equal(await worker.send(event(9)),'ok');
      assert.equal(await worker.send(event(1)),'ok');
      assert.deepEqual(worker.effects(),dedupe?[9,1]:[9,9,1]);
    } finally { await worker.close(); }
  });
}

test('journal separa os cursores e limita o produtor pelo atraso do financeiro', t => {
  const dir = directory(t);
  function reopen(group,run) {
    const store = new Store(dir,'journal',2,group);
    try { run(store); } finally { store.close(); }
  }
  reopen(undefined, store => {
    assert.equal(store.submit(8),true);
    assert.equal(store.submit(5),true);
    store.ack(8);
    store.ack(5);
    assert.equal(store.peek(),null);
  });
  reopen('auditoria', store => {
    assert.deepEqual(store.status(),{orders:[8,5],pending:2});
    assert.deepEqual(store.peek(),event(8));
    assert.equal(store.submit(9),true);
    assert.equal(store.submit(6),true);
    store.ack(8);
    store.ack(5);
    store.ack(9);
    assert.equal(store.status().pending,1);
    assert.equal(store.submit(4),false);
  });
  reopen('financeiro', store => {
    assert.deepEqual(store.status(),{orders:[8,5,9,6],pending:2});
    assert.deepEqual(store.peek(),event(9));
    store.ack(9);
    assert.equal(store.submit(4),true);
  });
  reopen('auditoria', store => {
    assert.deepEqual(store.status(),{orders:[8,5,9,6,4],pending:2});
    assert.deepEqual(store.peek(),event(6));
    store.ack(6);
    assert.deepEqual(store.peek(),event(4));
    store.ack(4);
    assert.equal(store.peek(),null);
  });
});

for (const strategy of ['outbox','log','journal']) {
  test(strategy+' limita pedidos antes da gravação e retoma a cabeça após reabrir', t => {
    const dir = directory(t);
    let store = new Store(dir,strategy,2);
    try {
      assert.equal(store.submit(1),true);
      assert.equal(store.submit(2),true);
      assert.equal(store.submit(3),false);
      assert.deepEqual(store.status(),{orders:[1,2],pending:2});
      assert.deepEqual(store.peek(),event(1));
    } finally { store.close(); }
    store = new Store(dir,strategy,2);
    try {
      assert.deepEqual(store.peek(),event(1));
      assert.throws(() => store.ack(2));
      assert.deepEqual(store.peek(),event(1));
      store.ack(1);
      assert.throws(() => store.ack(1));
      assert.equal(store.submit(3),true);
      assert.deepEqual(store.peek(),event(2));
      store.ack(2);
      assert.deepEqual(store.peek(),event(3));
      store.ack(3);
      assert.throws(() => store.ack(3));
      assert.equal(store.peek(),null);
      assert.deepEqual(store.status(),{orders:[1,2,3],pending:0});
    } finally { store.close(); }
  });
}
