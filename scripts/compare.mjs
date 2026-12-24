import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir, cpus } from 'node:os';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

process.chdir(fileURLToPath(new URL('../',import.meta.url)));
const seconds=Number(process.argv[2]??3),rounds=Number(process.argv[3]??3);
assert.ok(Number.isInteger(seconds)&&seconds>=1&&seconds<=60&&Number.isInteger(rounds)&&rounds>=1&&rounds<=9);
const dir=mkdtempSync(join(tmpdir(),'compare-bin-')),exe=join(dir,process.platform==='win32'?'compare.exe':'compare');
const run=(file,args)=>execFileSync(file,args,{encoding:'utf8',timeout:180000,windowsHide:true,env:{...process.env,GOWORK:'off'}});
try{
  run('go',['build','-o',exe,'./cmd/k2compare']);
  const cases=[['store',1],['sqlite',1],['tcp',1],['store',100],['sqlite',100],['tcp',100]], results=[];
  for(let round=1;round<=rounds;round++){
    const order=round%2 ? cases : [...cases].reverse();
    for(const [backend,batch] of order){
      const raw=backend==='sqlite'
        ? run(process.execPath,['--disable-warning=ExperimentalWarning','scripts/compare-sqlite.mjs',String(batch),String(seconds)])
        : run(exe,['-backend',backend,'-batch',String(batch),'-seconds',String(seconds)]);
      const row=JSON.parse(raw);
      assert.ok(row.events>0 && row.verified===row.events && row.seconds>=seconds && row.batch===batch);
      results.push({round,...row});
      process.stderr.write(`${round} ${backend} batch=${batch} ${Math.round(row.eventsPerSecond)}/s\n`);
    }
  }
  console.log(JSON.stringify({cpu:cpus()[0]?.model,platform:process.platform,arch:process.arch,
    payloadBytes:256,secondsPerCase:seconds,rounds,jetstream:{status:'NOT_RUN',reason:'binary unavailable, GitHub DNS lookup failed'},results},null,2));
}finally{rmSync(dir,{recursive:true,force:true,maxRetries:3});}
