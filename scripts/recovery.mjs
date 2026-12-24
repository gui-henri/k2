import assert from 'node:assert/strict';
import { digest, verify } from './verify-recovery.mjs';
import { chmodSync, copyFileSync, existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { seed, reproduce, recover } from '../examples/recovery.mjs';

async function demo() {
  const dir = mkdtempSync(join(tmpdir(),'recovery-'));
  const source = join(dir,'source.sqlite');
  const copy = join(dir,'work.sqlite');
  try {
    await seed(source);
    chmodSync(source,0o400);
    const original = digest(source);
    const initial = verify(source,false);
    copyFileSync(source,copy);
    chmodSync(copy,0o600);
    assert.equal(digest(copy),original);
    const blocked = await reproduce(copy);
    assert.deepEqual(blocked,initial.after);
    assert.deepEqual(verify(copy,false),initial);
    await recover(copy);
    const result = verify(copy,true);
    await recover(copy);
    assert.deepEqual(verify(copy,true),result);
    assert.deepEqual(verify(source,false),initial);
    const sourceUnchanged = digest(source) === original;
    assert.ok(sourceUnchanged);
    return {code:'RECOVERED',blocked,sourceUnchanged,...result};
  } finally {
    if (existsSync(source)) chmodSync(source,0o600);
    rmSync(dir,{recursive:true,force:true,maxRetries:3});
  }
}

try {
  if (process.argv.length!==3 || process.argv[2]!=='demo') throw Error();
  console.log(JSON.stringify(await demo()));
} catch {
  process.exitCode = 2;
  console.log(JSON.stringify({code:'RECOVERY_ERROR'}));
}
