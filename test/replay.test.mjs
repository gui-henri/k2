import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { Log } from '../engine.mjs';
import { replay } from '../replay.mjs';

const payload = {pedido:'p1',centavos:4200};
const fixture = Object.freeze({
  version:1, topic:'pedido.pago.v1', group:'financeiro', eventId:3, cursor:1, ...payload
});
const {topic,group,eventId,cursor} = fixture;
const secret = 'SEGREDO_SENTINELA';

function temp(t) {
  const dir = mkdtempSync(join(tmpdir(),'c1-'));
  t.after(() => rmSync(dir,{recursive:true,force:true,maxRetries:3}));
  return dir;
}
const hash = file => createHash('sha256').update(readFileSync(file)).digest('hex');
function cli(args,status,input='') {
  const script = fileURLToPath(new URL('../scripts/replay.mjs',import.meta.url));
  const child = spawnSync(process.execPath,['--no-warnings',script,...args],
    {encoding:'utf8',input,timeout:10000});
  assert.ifError(child.error);
  assert.ok(!(child.stdout+child.stderr).includes(secret),'CLI vazou a sentinela');
  assert.equal(child.status,status,child.stdout+child.stderr);
  const result = JSON.parse(child.stdout+child.stderr);
  if (status===2) assert.ok(typeof result.code === 'string' && result.code.length);
  return result;
}

test('replay exige destino simulado explícito e contrato sintético fechado', () => {
  for (const mode of [undefined,null,'live','toString','constructor',()=>{},{}]) {
    assert.throws(() => replay(fixture,mode));
  }
  for (const patch of [{version:2},{topic:secret},{group:secret},{eventId:0},{eventId:1.5},
    {eventId:2**53},{eventId:'3'},{cursor:3},{cursor:-1},{cursor:0.5},{cursor:null},
    {pedido:secret},{centavos:4201},{centavos:'4200'},{token:secret}]) {
    assert.throws(() => replay({...fixture,...patch},'fixed'));
  }
});

test('replay após efeito e antes do commit distingue dois destinos em execuções isoladas', () => {
  for (const mode of ['fixed','control','fixed','control']) {
    const result = replay(fixture,mode);
    assert.partialDeepStrictEqual(result,{
      code:mode==='control'?'DUPLICATE_EFFECT':'REPLAY_OK',
      attempts:2,effects:mode==='control'?2:1,eventId,cursor,topic,group
    });
    assert.deepEqual(replay(fixture,mode),result);
  }
});

test('CLI exporta apenas a cabeça pendente, preserva arquivo e cursor entre processos', t => {
  const dir = temp(t);
  const db = join(dir,'loja.sqlite');
  const file = join(dir,'caso.json');
  const log = new Log(db);
  try {
    log.append(topic,payload);
    log.consume(topic,group,()=>{});
    log.append('outro',{token:secret});
    log.append(topic,payload);
    log.append(topic,payload);
    assert.throws(()=>log.consume(topic,group,()=>{throw Error('queda');}),/queda/);
  } finally { log.close(); }
  const before = hash(db);
  for (const id of ['','1','2','4']) cli(['export',db,id],2);
  const exported = cli(['export',db,'3'],0);
  assert.deepEqual(exported,fixture);
  assert.deepEqual(cli(['export',db],0),exported);
  writeFileSync(file,JSON.stringify(exported));
  const original = hash(file);
  assert.partialDeepStrictEqual(cli(['control',file],1),{code:'DUPLICATE_EFFECT',effects:2});
  const fixed = cli(['fixed',file],0);
  assert.partialDeepStrictEqual(fixed,{code:'REPLAY_OK',effects:1,eventId,cursor});
  assert.deepEqual(cli(['fixed','-'],0,JSON.stringify(exported)),fixed);
  assert.equal(hash(file),original);
  assert.equal(hash(db),before);
  const reopened = new Log(db);
  try { assert.deepEqual(reopened.status(topic,group),{cursor,pending:2}); }
  finally { reopened.close(); }
});

test('demo compara os dois resultados sobre o mesmo evento e indica o teste', () => {
  const report = cli(['demo'],0);
  assert.partialDeepStrictEqual(report,{
    code:'DEMO_OK',
    control:{code:'DUPLICATE_EFFECT',attempts:2,effects:2,topic,group},
    fixed:{code:'REPLAY_OK',attempts:2,effects:1,topic,group},
    next:'node --test test/regressions.test.mjs'
  });
  assert.ok(Number.isSafeInteger(report.control.eventId));
  assert.equal(report.control.eventId,report.fixed.eventId);
  assert.equal(report.control.cursor,report.fixed.cursor);
});

test('CLI recusa origem inexistente e dados extras sem expor conteúdo', t => {
  const db = join(temp(t),secret+'.sqlite');
  cli(['export',db,'1'],2);
  assert.equal(existsSync(db),false);
  const log = new Log(db);
  try { log.append(topic,{...payload,token:secret}); }
  finally { log.close(); }
  const before = hash(db);
  cli(['export',db,'1'],2);
  assert.equal(hash(db),before);
  cli(['fixed','-'],2,JSON.stringify({...fixture,handler:secret}));
  cli(['fixed','-'],2,'{'+secret);
  cli(['live','-'],2,JSON.stringify(fixture));
});
