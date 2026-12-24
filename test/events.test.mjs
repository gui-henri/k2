import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';

const cli = 'scripts/events.mjs';
const shop = 'examples/shop.mjs';
function setup(t) {
  const dir = mkdtempSync(join(tmpdir(),'pilot-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true,maxRetries:3}));
  for (const file of [shop,cli,'journal.mjs','sdk.mts','kit.mts']) {
    if (existsSync(file)) cpSync(file,join(dir,file));
  }
  return (status,...args)=>{
    const p = spawnSync(process.execPath,['--disable-warning=ExperimentalWarning',...args],{cwd:dir,encoding:'utf8',timeout:10000});
    assert.ifError(p.error);
    assert.equal(p.status,status,p.stderr);
    assert.doesNotMatch(p.stdout+p.stderr,/PRIVATE_PAYLOAD|4200|\bp1\b/);
    return JSON.parse(p.stdout);
  };
}
const blocked = {topic:'pedido.pago',group:'financeiro',cursor:0,pending:1,nextId:1};
const done = {...blocked,cursor:1,pending:0,nextId:null};
const failed = {code:'HANDLER_FAILED',attempts:3,eventId:1,receipts:1};
const resumed = {code:'PROCESSED',attempts:1,eventId:1,receipts:1};
const created = {code:'CREATED',eventId:1,receipts:0};

test('loja em pasta limpa recupera o mesmo evento sem duplicar recibo',t=>{
  const run = setup(t);
  const dir = mkdtempSync(join(tmpdir(),'receipt-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  const file = join(dir,'shop.sqlite');
  assert.deepEqual(run(0,shop,'create',file),created);
  assert.deepEqual(run(1,shop,'fail',file),failed);
  const before = readFileSync(file);
  assert.deepEqual(run(0,cli,'doctor',file,'--json'),[blocked]);
  assert.deepEqual(readFileSync(file),before);
  assert.deepEqual(run(0,shop,'resume',file),resumed);
  assert.deepEqual(run(0,cli,'doctor',file,'--json'),[done]);
  assert.deepEqual(run(0,shop,'resume',file),{code:'EMPTY',attempts:0,eventId:null,receipts:1});
  const db = new DatabaseSync(file,{readOnly:true});
  try {
    assert.deepEqual({...db.prepare('SELECT * FROM receipts').get()},{event_id:1,pedido:'p1',centavos:4200});
  } finally { db.close(); }
});

test('demo combina falha e recuperação sem intervenção',t=>{
  assert.deepEqual(setup(t)(0,cli,'demo'),{created,failed,before:[blocked],resumed,after:[done]});
});

test('doctor recusa origem ausente e métricas falsas sem expor conteúdo',t=>{
  const run = setup(t);
  const dir = mkdtempSync(join(tmpdir(),'fake-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  const file = join(dir,'PRIVATE_PAYLOAD');
  const doctor = ()=>assert.deepEqual(run(2,cli,'doctor',file,'--json'),{code:'DIAGNOSTIC_ERROR'});
  doctor();
  assert.equal(existsSync(file),false);
  const db = new DatabaseSync(file);
  db.exec(`CREATE TABLE k4_events(id,topic,payload);
    CREATE TABLE k4_readers(topic,consumer,cursor);
    INSERT INTO k4_readers VALUES ('a','b','PRIVATE_PAYLOAD')`);
  db.close();
  doctor();
});
test('recibo divergente nunca confirma o pedido',t=>{
  const run = setup(t);
  const dir = mkdtempSync(join(tmpdir(),'conflict-'));
  t.after(()=>rmSync(dir,{recursive:true,force:true}));
  const file = join(dir,'shop.sqlite');
  run(0,shop,'create',file);
  const db = new DatabaseSync(file);
  db.exec("INSERT INTO receipts VALUES (1,'p2',10)");
  db.close();
  assert.deepEqual(run(2,shop,'resume',file),{code:'SHOP_ERROR'});
  assert.deepEqual(run(0,cli,'doctor',file,'--json'),[blocked]);
});
