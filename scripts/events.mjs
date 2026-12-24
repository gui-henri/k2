import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { inspect } from '../journal.mjs';
import { runShop } from '../examples/shop.mjs';

async function demo() {
  const dir = mkdtempSync(join(tmpdir(),'shop-'));
  try {
    const path = join(dir,'demo.sqlite');
    const created = await runShop(['create',path]);
    const failed = await runShop(['fail',path]);
    const before = inspect(path);
    const resumed = await runShop(['resume',path]);
    return {created,failed,before,resumed,after:inspect(path)};
  } finally { rmSync(dir,{recursive:true,force:true,maxRetries:3}); }
}

const [command,path,flag,...extra] = process.argv.slice(2);
try {
  if (command === 'demo' && path === undefined) console.log(JSON.stringify(await demo()));
  else if (command === 'doctor' && flag === '--json' && !extra.length)
    console.log(JSON.stringify(inspect(path)));
  else throw Error();
} catch {
  process.exitCode = 2;
  console.log(JSON.stringify({code:command === 'doctor' ? 'DIAGNOSTIC_ERROR' : 'DEMO_ERROR'}));
}
