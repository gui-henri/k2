import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';

function cli(args,status) {
  const result = spawnSync(process.execPath,['scripts/recovery.mjs',...args],{encoding:'utf8',timeout:15000});
  assert.ifError(result.error);
  assert.equal(result.status,status,result.stderr);
  assert.doesNotMatch(result.stderr,/valorCentavos|private-marker|p1\b|p2\b/);
  return JSON.parse(result.stdout);
}

test('recuperação mostra bloqueio, reentrega e efeitos sem expor pedidos',()=>{
  assert.deepEqual(cli(['demo'],0),{
    code:'RECOVERED',blocked:{cursor:0,pending:2,nextId:1},sourceUnchanged:true,
    after:{cursor:2,pending:0,nextId:null},attempts:[1,1,2],effects:[1,2],totalCents:5750
  });
});

test('recuperação recusa caminhos e comandos desconhecidos',()=>{
  for (const args of [[],['recover'],['demo','private-marker.sqlite']]) {
    assert.deepEqual(cli(args,2),{code:'RECOVERY_ERROR'});
  }
});

async function fixture(t) {
  const { seed,recover } = await import('../examples/recovery.mjs');
  const dir = mkdtempSync(join(tmpdir(),'legacy-'));
  const source = join(dir,'source.sqlite');
  const copy = join(dir,'copy.sqlite');
  let original;
  t.after(()=>{
    try { if (original) assert.deepEqual(readFileSync(source),original); }
    finally { rmSync(dir,{recursive:true,force:true,maxRetries:3}); }
  });
  await seed(source);
  original = readFileSync(source);
  copyFileSync(source,copy);
  return {copy,recover};
}

function read(path,query) {
  const db = new DatabaseSync(path,{readOnly:true});
  try { return db.prepare(query).all().map(row=>({...row})); }
  finally { db.close(); }
}

const cursor = "SELECT cursor FROM k4_readers WHERE topic='pedido.pago' AND consumer='financeiro'";
const effects = 'SELECT event_id,pedido,centavos FROM effects ORDER BY rowid';
const attempts = 'SELECT event_id FROM attempts ORDER BY rowid';

test('recuperação preserva centavos, ordem e idempotência após reinício',async t=>{
  const {copy,recover} = await fixture(t);
  const events = read(copy,"SELECT id,payload FROM k4_events WHERE topic='pedido.pago' ORDER BY id");
  assert.deepEqual(events.map(({id,payload})=>[id,JSON.parse(payload)]),[
    [1,{pedido:'p1',valorCentavos:4200}],[2,{pedido:'p2',centavos:1550}]
  ]);
  assert.deepEqual(read(copy,cursor),[{cursor:0}]);
  for (let i=0;i<2;i++) {
    await recover(copy);
    assert.deepEqual(read(copy,effects),[
      {event_id:1,pedido:'p1',centavos:4200},{event_id:2,pedido:'p2',centavos:1550}
    ]);
    assert.deepEqual(read(copy,attempts).map(r=>r.event_id),[1,1,2]);
    assert.deepEqual(read(copy,cursor),[{cursor:2}]);
  }
});

test('recuperação rejeita formato ambíguo sem efeito nem confirmação',async t=>{
  const {copy,recover} = await fixture(t);
  const db = new DatabaseSync(copy);
  try {
    db.prepare('UPDATE k4_events SET payload=? WHERE id=1')
      .run(JSON.stringify({pedido:'p1',valorCentavos:4200,centavos:42}));
  } finally { db.close(); }
  await assert.rejects(recover(copy));
  assert.deepEqual(read(copy,cursor),[{cursor:0}]);
  assert.deepEqual(read(copy,effects),[]);
  assert.deepEqual(read(copy,attempts),[]);
});

test('recuperação retoma o segundo evento em novo processo após indisponibilidade',async t=>{
  const {copy,recover} = await fixture(t);
  function execute(statement) {
    const db = new DatabaseSync(copy);
    try { db.exec(statement); }
    finally { db.close(); }
  }
  execute(`CREATE TRIGGER unavailable BEFORE INSERT ON effects WHEN NEW.event_id=2
    BEGIN SELECT RAISE(ABORT,'offline'); END`);
  await assert.rejects(recover(copy));
  assert.deepEqual(read(copy,cursor),[{cursor:1}]);
  assert.deepEqual(read(copy,effects),[{event_id:1,pedido:'p1',centavos:4200}]);
  const previous = read(copy,attempts);
  execute('DROP TRIGGER unavailable');
  const child = spawnSync(process.execPath,['--input-type=module','-e',`
    import { recover } from ${JSON.stringify(new URL('../examples/recovery.mjs',import.meta.url).href)};
    await recover(process.argv[1]);
  `,copy],{encoding:'utf8',timeout:15000});
  assert.ifError(child.error);
  assert.equal(child.status,0,child.stderr);
  assert.deepEqual(read(copy,cursor),[{cursor:2}]);
  assert.deepEqual(read(copy,attempts),[...previous,{event_id:2}]);
  assert.deepEqual(read(copy,effects),[
    {event_id:1,pedido:'p1',centavos:4200},{event_id:2,pedido:'p2',centavos:1550}
  ]);
});
