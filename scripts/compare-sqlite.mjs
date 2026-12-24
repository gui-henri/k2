import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { mkdtempSync, rmSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';

const batch=Number(process.argv[2]), seconds=Number(process.argv[3]);
assert.ok([1,100].includes(batch) && Number.isInteger(seconds) && seconds>=1 && seconds<=60);
const dir=mkdtempSync(join(tmpdir(),'sqlite-compare-'));
let db;
try {
  const path=join(dir,'events.sqlite');
  db=new DatabaseSync(path);
  db.exec('PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE events(id INTEGER PRIMARY KEY,payload BLOB NOT NULL) STRICT');
  assert.equal(db.prepare('PRAGMA synchronous').get().synchronous,2);
  assert.equal(db.prepare('PRAGMA journal_mode').get().journal_mode,'wal');
  const insert=db.prepare('INSERT INTO events(payload) VALUES (?)'), payload=Buffer.alloc(256,42);
  const times=[];
  const begin=performance.now();
  while(performance.now()-begin<seconds*1000){
    const start=performance.now();
    db.exec('BEGIN IMMEDIATE');
    for(let i=0;i<batch;i++) insert.run(payload);
    db.exec('COMMIT');
    times.push(performance.now()-start);
  }
  const elapsed=(performance.now()-begin)/1000, n=times.length*batch;
  db.close();
  db=new DatabaseSync(path,{readOnly:true});
  let verified=0;
  for(const row of db.prepare('SELECT id,payload FROM events ORDER BY id').iterate()){
    assert.equal(row.id,++verified);
    assert.deepEqual(Buffer.from(row.payload),payload);
  }
  assert.equal(verified,n);
  times.sort((a,b)=>a-b);
  const q=p=>times[Math.ceil(times.length*p/100)-1];
  console.log(JSON.stringify({backend:'sqlite',batch,events:n,seconds:elapsed,eventsPerSecond:n/elapsed,
    p50ms:q(50),p95ms:q(95),p99ms:q(99),fileBytes:statSync(path).size,verified,
    runtime:process.version,sqlite:db.prepare('SELECT sqlite_version() AS version').get().version,
    journalMode:'wal',synchronous:'full'}));
} finally {db?.close();rmSync(dir,{recursive:true,force:true,maxRetries:3});}
