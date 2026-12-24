import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

const cwd = fileURLToPath(new URL('../',import.meta.url));
const go = args => execFileSync('go',args,{
  cwd, encoding:'utf8', timeout:120000, env:{...process.env,GOWORK:'off'}
}).trim();
const runs = [];
function measure(pkg,benchmark,calls,round,expected) {
  const output = go(['test','./broker/'+pkg,'-run','^$','-bench','^Benchmark'+benchmark+'$',
    '-benchtime='+calls+'x','-count=1']);
  const lines = output.split(/\r?\n/).filter(line=>line.startsWith('Benchmark'));
  assert.equal(lines.length,expected,output);
  for (const line of lines) {
    const [name,count,...values] = line.trim().split(/\s+/);
    assert.equal(Number(count),calls);
    const row = {round,name,calls};
    for (let i=0;i<values.length;i+=2) {
      assert.ok(Number.isFinite(Number(values[i])) && values[i+1]);
      row[values[i+1]] = Number(values[i]);
    }
    runs.push(row);
  }
}
const transport = process.argv[2]==='--transport';
const paired = process.argv[2]==='--paired';
assert.ok(process.argv.length===(transport || paired ? 3 : 2),'Uso: node scripts/measure-go.mjs [--transport|--paired]');
for(let round=1;round<=(paired ? 6 : 5);round++) {
  if (paired) {
    for(const window of round%2 ? [1,8] : [8,1]) {
      measure('client','Transport$/^Batch100$/^Window'+window+'$/^Ready',500,round,1);
    }
    continue;
  }
  if (transport) {
    measure('client','Transport',500,round,5);
    continue;
  }
  measure('store','Commit',500,round,5);
  measure('client','Loopback',500,round,2);
  if(round<=3) {
    measure('store','CostCPU',5000000,round,3);
    measure('store','CostDisk',300,round,4);
  }
}
console.log(JSON.stringify({go:go(['version']),payloadBytes:256,runs},null,2));
