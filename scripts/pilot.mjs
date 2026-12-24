import assert from 'node:assert/strict';
import { chmodSync, copyFileSync, lstatSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { prepare } from '../examples/pilot.mjs';
import { analyze } from '../contracts.mjs';
import { digest, verify } from './verify-recovery.mjs';

function regular(root,relative) {
  let path = root;
  for (const part of relative.split('/')) {
    path = join(path,part);
    assert.ok(!lstatSync(path).isSymbolicLink());
  }
  const info = lstatSync(path);
  assert.ok(info.isFile() && info.nlink === 1);
  return path;
}

function reference(root) {
  const source = regular(root,'B/source.sqlite');
  const original = digest(source);
  verify(source,false);
  const contracts = {};
  const cases = ['01','02','03'].map(id=>{
    function load(name) {
      const key = 'C/'+id+'/'+name;
      const file = regular(root,key);
      contracts[key] = digest(file);
      return JSON.parse(readFileSync(file,'utf8'));
    }
    const report = analyze({...load('inventory.json'),producers:load('pagamentos/producers.json'),
      consumers:load('operacoes/consumers.json')});
    return report.issues.map(({migration,...issue})=>issue);
  });
  assert.deepEqual(cases,[
    [],
    [{code:'UNKNOWN_CONSUMER',team:'estoque'}],
    [{code:'FIELD_MISSING',team:'financeiro',field:'amount',producerVersion:2,consumerVersion:1}]
  ]);
  return {original,contracts};
}

async function run(args) {
  const [command,dir] = args;
  if (args.length!==2 || !dir.trim() || !['prepare','verify'].includes(command)) throw Error();
  const root = resolve(dir);
  if (command==='prepare') {
    mkdirSync(root);
    await prepare(root);
    for (const stage of ['A','B','C']) {
      copyFileSync(new URL('../docs/cards/'+stage+'.md',import.meta.url),join(root,stage,'README.md'));
    }
    chmodSync(join(root,'B/source.sqlite'),0o400);
    const baseline = reference(root);
    assert.equal(digest(regular(root,'B/work.sqlite')),baseline.original);
    writeFileSync(join(root,'observer.json'),JSON.stringify(baseline),{flag:'wx',mode:0o600});
    return 'PREPARED';
  }
  const expected = JSON.parse(readFileSync(regular(root,'observer.json'),'utf8'));
  const actual = reference(root);
  assert.equal(actual.original,expected.original);
  assert.deepEqual(actual.contracts,expected.contracts);
  const work = regular(root,'B/work.sqlite');
  const hash = digest(work);
  const complete = hash !== actual.original;
  verify(work,complete);
  assert.equal(digest(work),hash);
  if (!complete) {
    process.exitCode = 1;
    return 'PENDING';
  }
  return 'VERIFIED';
}

try {
  console.log(JSON.stringify({code:await run(process.argv.slice(2))}));
} catch {
  process.exitCode = 2;
  console.log(JSON.stringify({code:'PILOT_ERROR'}));
}
