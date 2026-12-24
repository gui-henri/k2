import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { event, openEvents } from '../sdk.mts';

const paid = event('order.paid','payments',{order:'number', cents:'number'});
const other = event('order.other','payments',{order:'number'});
const retry = {attempts:3, delayMs:0};
const empty = {cursor:0,pending:0,nextId:null};

function setup(t) {
  const dir = mkdtempSync(join(tmpdir(),'sdk-'));
  t.after(() => rmSync(dir,{recursive:true,force:true,maxRetries:3}));
  const path = join(dir,'app.sqlite');
  const db = new DatabaseSync(path);
  try { db.exec('CREATE TABLE orders (id INTEGER PRIMARY KEY) STRICT'); }
  finally { db.close(); }
  return path;
}

function orders(path) {
  const db = new DatabaseSync(path,{readOnly:true});
  try { return db.prepare('SELECT id FROM orders ORDER BY id').all().map(row=>row.id); }
  finally { db.close(); }
}

function write(tx,id) {
  tx.insert('orders',{id});
  tx.emit(paid,{order:id,cents:4200});
}

test('SDK entrega somente a projeção declarada pelo leitor em cada tentativa',async t=>{
  const path = setup(t);
  const api = openEvents(path);
  try {
    const extended = event(paid.topic,'payments',{...paid.fields,privateNote:'string'});
    api.transaction(tx=>{tx.emit(extended,{order:1,cents:4200,privateNote:'sensitive'});});
    const seen = [];
    await api.consume(paid,'billing',data=>{
      seen.push({...data});
      if (seen.length===1) throw Error('retry');
    },retry);
    assert.deepEqual(seen,[{order:1,cents:4200},{order:1,cents:4200}]);
    let full;
    await api.consume(extended,'audit',data=>{full=data;});
    assert.deepEqual(full,{order:1,cents:4200,privateNote:'sensitive'});
  } finally { api.close(); }
});

test('SDK aborta mesmo se o callback capturar erro de contrato ou de inserção', t=>{
  const path = setup(t);
  const api = openEvents(path);
  try {
    for (const fail of [
      tx=>tx.emit(paid,{order:1,cents:'4200'}),
      tx=>tx.insert('orders',{id:1})
    ]) {
      let caught = false;
      assert.throws(()=>api.transaction(tx=>{
        write(tx,1);
        try { fail(tx); } catch { caught = true; }
      }));
      assert.ok(caught);
      assert.deepEqual(orders(path),[]);
      assert.deepEqual(api.status(paid,'billing'),empty);
    }
  } finally { api.close(); }
});

test('SDK rejeita transação assíncrona inválida sem deixar rejeição não tratada', t=>{
  const path = setup(t);
  const child = spawnSync(process.execPath,['--unhandled-rejections=strict','--input-type=module','-e',`
    import {openEvents,event} from ${JSON.stringify(new URL('../sdk.mts',import.meta.url).href)};
    const api = openEvents(process.argv[1]);
    const paid = event('order.paid','payments',{order:'number'});
    try {
      api.transaction(async tx=>{
        tx.insert('orders',{id:1});
        tx.emit(paid,{order:'invalid'});
      });
    } catch { console.log('aborted'); }
    api.close();
  `,path],{encoding:'utf8',timeout:10000});
  assert.ifError(child.error);
  assert.equal(child.status,0,child.stderr);
  assert.equal(child.stdout.trim(),'aborted');
  assert.deepEqual(orders(path),[]);
});

test('SDK bloqueia mesmo grupo durante entrega e oculta erro do handler',async t=>{
  const path = setup(t);
  const api = openEvents(path);
  try {
    api.transaction(tx=>{write(tx,1);});
    const before = api.status(paid,'billing');
    const gate = Promise.withResolvers();
    const first = api.consume(paid,'billing',async ()=>{
      await gate.promise;
      throw Error('sensitive');
    },{attempts:1});
    const blocked = api.consume(paid,'billing',()=>{});
    gate.resolve();
    const [failure,busy] = await Promise.allSettled([first,blocked]);
    assert.equal(busy.status,'rejected');
    assert.equal(busy.reason.message,'CONSUMER_BUSY');
    assert.equal(failure.status,'rejected');
    assert.equal(failure.reason.message,'HANDLER_FAILED');
    assert.deepEqual({...failure.reason},{
      code:'HANDLER_FAILED',topic:paid.topic,group:'billing',eventId:before.nextId,attempts:1
    });
    assert.equal(failure.reason.cause,undefined);
    assert.deepEqual(api.status(paid,'billing'),before);
  } finally { api.close(); }
});

test('SDK mantém registro legado pendente se o contrato divergir ou o handler for gerador',async t=>{
  const path = setup(t);
  const api = openEvents(path);
  try {
    api.transaction(tx=>{write(tx,1);});
    const incompatible = event(paid.topic,'payments',{order:'number',amount:'number'});
    const before = api.status(paid,'billing');
    let calls = 0;
    await assert.rejects(api.consume(incompatible,'billing',()=>{calls++;}));
    assert.equal(calls,0);
    await assert.rejects(api.consume(paid,'billing',function* (){calls++;},retry));
    assert.equal(calls,0);
    assert.deepEqual(api.status(paid,'billing'),before);
    assert.equal(await api.consume(paid,'billing',()=>{calls++;}),true);
    assert.equal(calls,1);
  } finally { api.close(); }
});

test('SDK confirma negócio e evento juntos e reverte a transação em erro', t=>{
  const path = setup(t);
  const api = openEvents(path);
  try {
    assert.throws(()=>api.transaction(tx=>{
      write(tx,1);
      throw Error('abort');
    }));
    assert.deepEqual(orders(path),[]);
    assert.deepEqual(api.status(paid,'shipping'),empty);
    api.transaction(tx=>{ write(tx,2); });
    assert.deepEqual(orders(path),[2]);
    assert.equal(api.status(paid,'shipping').pending,1);
  } finally { api.close(); }
});

test('SDK rejeita payload inválido antes de confirmar o pedido', t=>{
  const path = setup(t);
  const api = openEvents(path);
  try {
    for (const data of [
      {order:1}, {order:1,cents:'4200'}, {order:1,cents:NaN},
      {order:1,cents:4200,extra:'unexpected'}
    ]) {
      assert.throws(()=>api.transaction(tx=>{
        tx.insert('orders',{id:1});
        tx.emit(paid,data);
      }));
      assert.deepEqual(orders(path),[]);
      assert.deepEqual(api.status(paid,'shipping'),empty);
    }
  } finally { api.close(); }
});

test('SDK restringe comandos, duração da transação e trabalho assíncrono', t=>{
  const path = setup(t);
  const db = new DatabaseSync(path);
  try { db.exec('CREATE TABLE k4_reserved_test (id INTEGER PRIMARY KEY) STRICT'); }
  finally { db.close(); }
  const api = openEvents(path);
  try {
    for (const table of ['k4_reserved_test','K4_RESERVED_TEST','orders(id) VALUES (1); --']) {
      assert.throws(()=>api.transaction(tx=>{tx.insert(table,{id:1});}));
    }
    assert.throws(()=>api.transaction(async tx=>{write(tx,1);}));
    assert.throws(()=>api.transaction(function* (tx){write(tx,1);}));
    let stale;
    api.transaction(tx=>{stale=tx;});
    assert.throws(()=>stale.insert('orders',{id:2}));
    assert.throws(()=>stale.emit(paid,{order:2,cents:4200}));
    assert.throws(()=>api.transaction(tx=>{
      write(tx,3);
      api.transaction(()=>{});
    }));
    assert.deepEqual(orders(path),[]);
    assert.deepEqual(api.status(paid,'shipping'),empty);
  } finally { api.close(); }
});

test('SDK aguarda handler, repete a mesma entrega sem mutações e só confirma um evento', async t=>{
  const path = setup(t);
  const api = openEvents(path);
  try {
    api.transaction(tx=>{
      write(tx,1);
      tx.emit(other,{order:1});
      write(tx,2);
    });
    const before = api.status(paid,'shipping');
    assert.equal(before.pending,2);
    assert.ok(Number.isSafeInteger(before.nextId) && before.nextId>0);
    const seen = [];
    const delivered = await api.consume(paid,'shipping',async (data,id)=>{
      await Promise.resolve();
      seen.push([data.order,data.cents,id,api.status(paid,'shipping').cursor]);
      data.cents=0;
      if (seen.length<3) throw Error('transient');
    },retry);
    assert.equal(delivered,true);
    assert.deepEqual(seen,Array(3).fill([1,4200,before.nextId,0]));
    const after = api.status(paid,'shipping');
    assert.equal(after.cursor,before.nextId);
    assert.equal(after.pending,1);
    assert.ok(after.nextId>after.cursor);
    assert.deepEqual(api.status(paid,'audit'),before);
    assert.equal(api.status(other,'shipping').pending,1);
    const received = [];
    await api.consume(paid,'shipping',data=>{received.push(data.order);});
    assert.deepEqual(received,[2]);
    assert.equal(await api.consume(paid,'shipping',assert.fail),false);
    assert.deepEqual(api.status(paid,'shipping'),{cursor:after.nextId,pending:0,nextId:null});
  } finally { api.close(); }
});

test('SDK esgota tentativas sem pular a cabeça e retoma após reabrir',async t=>{
  const path = setup(t);
  let api = openEvents(path);
  let before;
  try {
    api.transaction(tx=>{write(tx,1); write(tx,2);});
    before = api.status(paid,'billing');
    const ids = [];
    await assert.rejects(api.consume(paid,'billing',(_,id)=>{
      ids.push(id);
      throw Error('unavailable');
    },{attempts:2,delayMs:0}));
    assert.deepEqual(ids,[before.nextId,before.nextId]);
    assert.deepEqual(api.status(paid,'billing'),before);
  } finally { api.close(); }
  api = openEvents(path);
  try {
    assert.deepEqual(api.status(paid,'billing'),before);
    const received = [];
    await api.consume(paid,'billing',(data,id)=>{received.push([data.order,id]);});
    assert.deepEqual(received,[[1,before.nextId]]);
    assert.equal(api.status(paid,'billing').pending,1);
  } finally { api.close(); }
});

test('SDK reverte queda antes do commit e reentrega após queda dentro do handler',async t=>{
  const path = setup(t);
  function crash(phase) {
    const child = spawnSync(process.execPath,['--input-type=module','-e',`
      import {openEvents,event} from ${JSON.stringify(new URL('../sdk.mts',import.meta.url).href)};
      import {writeSync} from 'node:fs';
      const api = openEvents(process.argv[1]);
      const paid = event('order.paid','payments',{order:'number', cents:'number'});
      api.transaction(tx=>{
        tx.insert('orders',{id:1});
        tx.emit(paid,{order:1,cents:4200});
        if (process.argv[2] === 'write') process.exit(73);
      });
      await api.consume(paid,'billing',async (_,id)=>{
        writeSync(1,String(id));
        process.exit(73);
      });
    `,path,phase],{encoding:'utf8',timeout:10000});
    assert.ifError(child.error);
    assert.equal(child.status,73,child.stderr);
    return child.stdout;
  }
  assert.equal(crash('write'),'');
  assert.deepEqual(orders(path),[]);
  const attemptId = Number(crash('consume'));
  assert.deepEqual(orders(path),[1]);
  const api = openEvents(path);
  try {
    assert.deepEqual(api.status(paid,'billing'),{cursor:0,pending:1,nextId:attemptId});
    const ids = [];
    assert.equal(await api.consume(paid,'billing',(_,id)=>{ids.push(id);}),true);
    assert.deepEqual(ids,[attemptId]);
  } finally { api.close(); }
});
