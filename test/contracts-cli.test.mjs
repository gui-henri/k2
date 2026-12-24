import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

function cli(status,...args) {
  const p = spawnSync(process.execPath,['scripts/contracts.mjs',...args],{encoding:'utf8',timeout:10000});
  assert.ifError(p.error);
  assert.equal(p.status,status,p.stderr);
  return JSON.parse(p.stdout || p.stderr);
}

test('demo separa unidade, valor divergente e implantação compatível', () => {
  const demo = cli(0,'demo');
  for (const [scenario,code] of [['breaking','UNIT_MISMATCH'],['silent','EXAMPLE_MISMATCH']]) {
    assert.equal(demo[scenario].issues.length,1);
    assert.equal(demo[scenario].issues[0].code,code);
    assert.equal(demo[scenario].issues[0].team,'financeiro');
    assert.deepEqual(cli(1,'check','examples/contracts/'+scenario),demo[scenario]);
  }
  assert.deepEqual(demo.safe.issues,[]);
});

test('geração remove exemplos, não sobrescreve e bloqueia contratos inválidos',t => {
  const root = mkdtempSync(join(tmpdir(),'contracts-'));
  t.after(()=>rmSync(root,{recursive:true,force:true,maxRetries:3}));
  const dir = join(root,'case');
  cpSync('examples/contracts/breaking',dir,{recursive:true,filter:path=>!path.endsWith('generated')});
  const out = join(dir,'generated');
  cli(1,'generate',dir);
  assert.equal(existsSync(out),false);
  const source = join(dir,'pagamentos/producers.json');
  cpSync('examples/contracts/safe/pagamentos/producers.json',source);
  cli(0,'check',dir);
  cli(0,'generate',dir);
  const read = name => readFileSync(join(out,name),'utf8');
  const manifest = read('manifest.json');
  assert.doesNotMatch(manifest,/4200|p1|sample|expected/);
  assert.equal(JSON.parse(manifest).producers[1].fields.amountReais,'BRL.real');
  assert.match(read('types.d.ts'),/"amountReais": Reais/);
  assert.equal(cli(2,'generate',dir).code,'OUTPUT_EXISTS');
  assert.equal(read('manifest.json'),manifest);
  writeFileSync(source,'{SENSITIVE_EXAMPLE');
  assert.doesNotMatch(JSON.stringify(cli(2,'check',dir)),/SENSITIVE_EXAMPLE/);
});
