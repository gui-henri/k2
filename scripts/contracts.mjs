import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { analyze } from '../contracts.mjs';

function load(dir) {
  const read = file => JSON.parse(readFileSync(join(dir,file),'utf8').replace(/^\uFEFF/,''));
  const inventory = read('inventory.json');
  if (!inventory || Object.keys(inventory).sort().join(',') !== 'owner,subscribers,topic') throw TypeError();
  return {...inventory, producers:read('pagamentos/producers.json'), consumers:read('operacoes/consumers.json')};
}

function generate(dir,input) {
  const {topic,owner,subscribers,producers,consumers} = input;
  const manifest = {topic,owner,subscribers,
    producers:producers.map(({version,fields})=>({version,fields})),
    consumers:consumers.map(({team,version,fields})=>({team,version,fields}))
  };
  // Explicit mapping keeps user input out of executable TypeScript positions.
  const types = new Map([['string','string'],['number','number'],['boolean','boolean'],
    ['BRL.cent','Centavos'],['BRL.real','Reais']]);
  const lines = [
    'export type Centavos = number & { readonly __unit: "BRL.cent" };',
    'export type Reais = number & { readonly __unit: "BRL.real" };'
  ];
  function emit(name,records) {
    lines.push('export interface '+name+' {');
    for (const {team,version,fields} of records) {
      const key = team ? team+'@'+version : 'v'+version;
      lines.push('  '+JSON.stringify(key)+': {');
      for (const [field,type] of Object.entries(fields)) {
        if (!types.has(type)) throw TypeError();
        lines.push('    readonly '+JSON.stringify(field)+': '+types.get(type)+';');
      }
      lines.push('  };');
    }
    lines.push('}');
  }
  emit('Producers',manifest.producers);
  emit('Consumers',manifest.consumers);
  const out = join(dir,'generated');
  mkdirSync(out);
  writeFileSync(join(out,'manifest.json'),JSON.stringify(manifest,null,2)+'\n',{flag:'wx'});
  writeFileSync(join(out,'types.d.ts'),lines.join('\n')+'\n',{flag:'wx'});
  return {code:'GENERATED',files:['generated/manifest.json','generated/types.d.ts']};
}

function main(args) {
  const [command,dir] = args;
  if (command === 'demo' && args.length === 1) {
    const root = fileURLToPath(new URL('../examples/contracts/',import.meta.url));
    return Object.fromEntries(['breaking','silent','safe'].map(name=>[name,analyze(load(join(root,name)))]));
  }
  if (args.length !== 2 || !dir || !['check','generate'].includes(command)) throw TypeError();
  const input = load(dir);
  const report = analyze(input);
  if (report.issues.length) process.exitCode = 1;
  else if (command === 'generate') return generate(dir,input);
  return report;
}

try {
  console.log(JSON.stringify(main(process.argv.slice(2))));
} catch (error) {
  console.error(JSON.stringify({code:error.code === 'EEXIST' ? 'OUTPUT_EXISTS' : 'INVALID_CONTRACT_OR_IO'}));
  process.exitCode = 2;
}
