import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

function go(args,cwd=process.cwd(),status=0) {
  const r = spawnSync('go',args,{cwd,timeout:120000,encoding:'utf8',
    env:{...process.env,GOWORK:'off'}});
  if (r.error) throw r.error;
  assert.equal(r.status,status,r.stdout+r.stderr);
  return r.stdout+r.stderr;
}

export function checkGo() {
  go(['vet','./...']);
  const tests = go(['test','-v','-count=1','-timeout=60s','./...']);
  console.log('Go vet OK, testes e exemplos:',tests.match(/^--- PASS:/gm)?.length);
  const demo = go(['run','./cmd/k2demo']);
  assert.deepEqual(JSON.parse(demo),{code:'RECOVERED',offset:1,sameBytes:true,next:'EMPTY'});
  const batch = go(['run','./cmd/k2demo','-batch']);
  assert.deepEqual(JSON.parse(batch),{code:'RECOVERED',first:1,count:100,sameBytes:true,next:'EMPTY'});
  for (const [pkg,file,from,to,test,marker] of [
    ['store','log','total > MaxPayload','total > MaxPayload+1','TestBatchLimits','invariant: invalid batch accepted'],
    ['store','log','n != len(record) || l.file.Sync() != nil','n != len(record)','TestBatchSync','invariant: wrong sync count'],
    ['store','log','if g.err != nil {','if g.err != nil && delta == 0 {','TestGroupSyncFailure','invariant: follower acknowledged failed group'],
    ['store','log','return g.first + delta, nil','return g.first, nil','TestGroupCommit','invariant: wrong queued offset'],
    ['store','log','crc32.Checksum(buf[:size], castagnoli) != checksum',
      'crc32.Checksum(buf[:size], castagnoli) != checksum && false','TestCorruption','invariant: accepted corrupt byte'],
    ['store','log','l.file.Truncate(l.end)','l.file.Truncate(info.Size())','TestTail','invariant: wrong truncation'],
    ['wire','frame','header[3] != 0','false','TestRejectInvalidHeaders/flags','WIRE_INVALID_HEADER'],
    ['wire','frame','frame = frame[written:]','return nil','TestFragmentedFrames','WIRE_PARTIAL_WRITE'],
    ['server','server','out.Offset = offset','out.Offset = offset + 1','TestPublishFetchRestart','SERVER_OFFSET'],
    ['server','server','out.Code = "STORAGE_ERROR"','out.Code = "PUBLISHED"','TestClosedStore','SERVER_STORAGE_CODE'],
    ['client','client',' && res.RequestId == req.RequestId','','TestRejectWrongID','CLIENT_WRONG_ID'],
    ['client','client','res.Count == uint32(count)','true','TestBatchReplyCount','CLIENT_BATCH_COUNT'],
    ['client','client','window > 16','window > 17','TestWindowBounds','CLIENT_WINDOW_RANGE'],
    ['client','client','make(chan struct{}, window)','make(chan struct{}, window+1)','TestPipelineWindow','CLIENT_WINDOW_OVERRUN'],
    ['server','server','out.Count = uint32(len(payloads))','out.Count = 0','TestBatchRestart','SERVER_BATCH_COUNT']
  ]) {
    const dir = mkdtempSync(join(tmpdir(),'k2-go-'));
    try {
      for (const entry of ['go.mod','go.sum','broker','cmd']) cpSync(entry,join(dir,entry),{recursive:true});
      const path = join(dir,'broker',pkg,file+'.go');
      const source = readFileSync(path,'utf8');
      assert.ok(source.includes(from),'Atualizar mutação '+marker);
      writeFileSync(path,source.replace(from,to));
      const output = go(['test','-count=1','-timeout=30s','-run','^'+test+'$','./broker/'+pkg],dir,1);
      assert.ok(output.includes(marker) && output.includes('--- FAIL: '+test) &&
        !/panic:|timed out|build failed|setup failed|permission denied|access is denied/i.test(output),output);
      console.log('Mutação Go detectada:',marker);
    } finally { rmSync(dir,{recursive:true,force:true,maxRetries:3}); }
  }
}
