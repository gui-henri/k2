import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { chmodSync, existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { recover } from '../examples/recovery.mjs';

function run(args,status,cwd=process.cwd()) {
  const result = spawnSync(process.execPath,args,{cwd,encoding:'utf8',timeout:15000});
  assert.ifError(result.error);
  assert.equal(result.status,status,result.stderr+result.stdout);
  assert.doesNotMatch(result.stderr,/private-marker|valorCentavos|p1\b|p2\b/);
  return JSON.parse(result.stdout);
}

function pilot(command,dir,status,code) {
  assert.deepEqual(run(['scripts/pilot.mjs',command,dir],status),{code});
}

function prepare(t) {
  const root = mkdtempSync(join(tmpdir(),'pilot-'));
  t.after(()=>rmSync(root,{recursive:true,force:true,maxRetries:3}));
  const dir = join(root,'private-marker pilot');
  pilot('prepare',dir,0,'PREPARED');
  return dir;
}

test('piloto prepara cartões isolados em pasta nova e recusa sobrescrita',t=>{
  const dir = prepare(t);
  assert.ok(existsSync(join(dir,'observer.json')));
  for (const stage of ['A','B','C']) {
    const folder = join(dir,stage);
    assert.ok(readFileSync(join(folder,'README.md'),'utf8').trim());
    assert.equal(readdirSync(folder,{recursive:true}).some(name=>
      /(^|[\\/])(observer\.json|(pilot|recovery|verify|shop|solution)\.mjs)$/.test(name)),false);
  }
  const app = join(dir,'A/app');
  assert.deepEqual(readdirSync(app),[]);
  assert.deepEqual(run(['--input-type=module','-e',`
    import {event,openEvents} from '../kit/sdk.mts';
    const api = openEvents(':memory:');
    const sample = event('sample','demo',{n:'number'});
    api.transaction(tx=>{tx.emit(sample,{n:1});});
    await api.consume(sample,'demo',data=>{console.log(JSON.stringify(data));});
    api.close();
  `],0,app),{n:1});
  const marker = join(app,'note.txt');
  writeFileSync(marker,'keep');
  pilot('prepare',dir,2,'PILOT_ERROR');
  assert.equal(readFileSync(marker,'utf8'),'keep');
  const check = (id,status)=>run(['scripts/contracts.mjs','check',id],status,join(dir,'C')).issues;
  assert.deepEqual(check('01',0),[]);
  assert.deepEqual(check('02',1).map(i=>[i.code,i.team]),[['UNKNOWN_CONSUMER','estoque']]);
  assert.deepEqual(check('03',1).map(i=>[i.code,i.team,i.field,i.producerVersion,i.consumerVersion]),
    [['FIELD_MISSING','financeiro','amount',2,1]]);
});

test('piloto verifica a cópia sem executar código do participante',async t=>{
  const dir = prepare(t);
  const b = join(dir,'B');
  const source = join(b,'source.sqlite');
  const work = join(b,'work.sqlite');
  const original = readFileSync(source);
  assert.deepEqual(readFileSync(work),original);
  assert.deepEqual(run(['reader.mjs'],1,b),{code:'CONTRACT_MISMATCH'});
  const marker = join(dir,'executed');
  const sentinel = `import {writeFileSync} from 'node:fs'; writeFileSync(${JSON.stringify(marker)},'called');`;
  writeFileSync(join(b,'reader.mjs'),sentinel);
  writeFileSync(join(dir,'A/app/index.mjs'),sentinel);
  pilot('verify',dir,1,'PENDING');
  await recover(work);
  const completed = readFileSync(work);
  pilot('verify',dir,0,'VERIFIED');
  assert.equal(existsSync(marker),false);
  assert.deepEqual(readFileSync(source),original);
  assert.deepEqual(readFileSync(work),completed);
});

test('piloto rejeita origem alterada mesmo quando a cópia passou',async t=>{
  const dir = prepare(t);
  await recover(join(dir,'B/work.sqlite'));
  const source = join(dir,'B/source.sqlite');
  chmodSync(source,0o600);
  const bytes = readFileSync(source);
  bytes[63] ^= 1; // user_version do SQLite, sem alterar eventos ou cursor
  writeFileSync(source,bytes);
  pilot('verify',dir,2,'PILOT_ERROR');
});

test('piloto rejeita contrato alterado mesmo quando a cópia passou',async t=>{
  const dir = prepare(t);
  await recover(join(dir,'B/work.sqlite'));
  const file = join(dir,'C/01/operacoes/consumers.json');
  const consumers = JSON.parse(readFileSync(file,'utf8').replace(/^\uFEFF/,''));
  consumers.pop();
  chmodSync(file,0o600);
  writeFileSync(file,JSON.stringify(consumers));
  pilot('verify',dir,2,'PILOT_ERROR');
});

test('piloto rejeita bytes alterados mesmo sem mudança semântica no JSON',async t=>{
  const dir = prepare(t);
  await recover(join(dir,'B/work.sqlite'));
  const file = join(dir,'C/01/inventory.json');
  const before = readFileSync(file,'utf8');
  chmodSync(file,0o600);
  writeFileSync(file,before+' ');
  assert.deepEqual(JSON.parse(readFileSync(file,'utf8')),JSON.parse(before));
  pilot('verify',dir,2,'PILOT_ERROR');
});

test('piloto rejeita valores trocados com mesmo total e tentativas adulteradas',async t=>{
  const dir = prepare(t);
  const work = join(dir,'B/work.sqlite');
  await recover(work);
  const original = readFileSync(work);
  for (const sql of [
    'PRAGMA application_id=0',
    'UPDATE effects SET centavos=5750-centavos',
    'UPDATE attempts SET event_id=2 WHERE rowid=1',
    'DELETE FROM effects WHERE event_id=2'
  ]) {
    writeFileSync(work,original);
    const db = new DatabaseSync(work);
    try { db.exec(sql); }
    finally { db.close(); }
    pilot('verify',dir,2,'PILOT_ERROR');
  }
});
