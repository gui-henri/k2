/*
Node 24. Local smoke test: node k2-cursors.mjs --sqlite
PostgreSQL: npm install pg@8, set PGHOST PGPORT PGUSER PGDATABASE PGPASSWORD.
node k2-cursors.mjs --create [10|60] [--recovery-only]
Fresh database only, retained. Output is JSON lines. No production data.
4 writers, 5 rows/request, 200 rows/s target, one outstanding request per writer.
One reader per group. No business handler. SQLite is synchronous, wakeups simulated.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {mkdtempSync,rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {setTimeout as sleep} from 'node:timers/promises'

const [mode,duration='10']=process.argv.slice(2)
const local=mode==='--sqlite', seconds=Number(duration)
const now=()=>performance.now(), out=x=>console.log(JSON.stringify(x))
const clients=new Set()
let dbName,folder,pg,sqlite,fatal
function stats(values){
  if(!values.length)return null
  const a=[...values].sort((a,b)=>a-b)
  const q=p=>+a[Math.ceil(p*a.length)-1].toFixed(2)
  return {n:a.length,p50:q(.5),p95:q(.95),p99:q(.99)}
}
function signal(){
  let pending=false,wake
  return {
    send(){pending=true;wake?.()},
    async wait(){
      if(!pending)await new Promise(resolve=>{
        const timer=setTimeout(resolve,1000)
        wake=()=>{clearTimeout(timer);resolve()}
      })
      pending=false;wake=undefined
    }
  }
}
async function connect(admin=false){
  if(local){
    const c=new sqlite.DatabaseSync(join(folder,'temp.db'))
    c.exec('pragma journal_mode=wal;pragma synchronous=full;pragma foreign_keys=on')
    const db={async exec(sql){c.exec(sql)},async rows(sql){return c.prepare(sql).all()},
      async close(){clients.delete(db);c.close()}}
    clients.add(db)
    return db
  }
  const database=admin?process.env.PGDATABASE:dbName
  const c=new pg.Client({database,application_name:'k2_cursor_lab',connectionTimeoutMillis:6000,
    statement_timeout:5000,lock_timeout:1500,query_timeout:8000})
  c.on('error',e=>{fatal=e})
  const db={async exec(sql){await c.query(sql)},async rows(sql){return (await c.query(sql)).rows},
    listen:async (s,channel="k2_ready")=>{c.on('notification',()=>s.send());await c.query('listen '+channel)},
    async close(){clients.delete(db);await c.end()}}
  clients.add(db)
  await c.connect()
  assert.equal((await db.rows('select current_database() as db'))[0].db,database)
  return db
}
const values=(start,n)=>Array.from({length:n},(_,i)=>'('+(start+i)+",'"+'x'.repeat(256)+"')").join(',')
// All identifiers are fixed scenario names; data is synthetic.
const cursor=t=>/^(tx|async|grouped)_/.test(t)
const deferred=t=>t.startsWith('async_')
async function setup(c,t,g){
  await c.exec(`create table ${t}orders(id int primary key,data text not null);`)
  for(let i=-1000;i<0;i+=100)await c.exec('insert into '+t+'orders values '+values(i,100))
  if(g<0)return
  const log=cursor(t),later=deferred(t)
  await c.exec(`create table ${t}events(id int primary key,data text not null${log?', pos int unique':''});`)
  if(log){
    await c.exec(`create table ${t}progress(g int primary key,pos int not null);
      insert into ${t}progress values ${Array.from({length:g},(_,i)=>'('+(i+1)+',0)').join(',')};`)
    if(later)await c.exec(`create index ${t}waiting on ${t}events(id) where pos is null`)
    else await c.exec(`create table ${t}head(n int not null);insert into ${t}head values(0)`)
  }else await c.exec(`create table ${t}jobs(g int,id int references ${t}events,done boolean not null default false,primary key(g,id));
    create index ${t}pending on ${t}jobs(g,id) where not done;`)
  if(local){
    const reserve=log&&!later
    await c.exec(`create trigger ${t}cap after insert on ${t}orders begin
      ${reserve?'update '+t+'head set n=n+1;':''}
      insert into ${t}events values(new.id,new.data${reserve?',(select n from '+t+'head)':later?',null':''});
      ${log?'':Array.from({length:g},(_,i)=>'insert into '+t+'jobs(g,id) values('+(i+1)+',new.id);').join('')}
      end;`)
    return
  }
  const capture=log&&!later?
    `select count(*) into batch_n from added;
     update ${t}head set n=n+batch_n returning n-batch_n into prior_n;
     insert into ${t}events select id,data,prior_n+row_number() over(order by id) from added;`:
    `insert into ${t}events(id,data) select id,data from added;
     ${log?'':'insert into '+t+'jobs(g,id) select s.g,a.id from added a cross join generate_series(1,'+g+') s(g);'}`
  await c.exec(`create function ${t}capture() returns trigger language plpgsql as $$
    declare batch_n int; prior_n int;
    begin
      ${capture}
      perform pg_notify('${later?'k2_pending':'k2_ready'}','');
      return null;
    end; $$;
    create trigger ${t}cap after insert on ${t}orders referencing new table as added
    for each statement execute function ${t}capture();`)
}
// Exactly one sequencer. No deletion or retention during the experiment.
async function assign(db,t){
  const sql=`with batch as materialized (
      select id from ${t}events where pos is null order by id limit 100
    ), numbered as materialized (
      select id,coalesce((select max(pos) from ${t}events),0)+row_number() over(order by id) as p from batch
    )`
  const update=`update ${t}events set pos=numbered.p from numbered
    where ${t}events.id=numbered.id and ${t}events.pos is null returning 1`
  if(local)return (await db.rows(sql+' '+update)).length
  const rows=await db.rows(sql+`, changed as (${update})
    select count(*)::int as n,pg_notify('k2_ready','') from changed having count(*)>0`)
  return rows[0]?.n??0
}
function fetchSQL(t,g){
  return cursor(t)?
    `select id,data,pos from ${t}events where pos>(select pos from ${t}progress where g=${g}) order by pos limit 100`:
    `select j.id,e.data from ${t}jobs j join ${t}events e on e.id=j.id
      where j.g=${g} and not j.done order by j.id limit 100`
}
async function advance(db,t,items){
  const tuples=items.map(x=>'('+[x.g,x.prev,x.last].join(',')+')').join(',')
  const result=await db.rows(`with updates(grp,oldpos,newpos) as (values ${tuples})
    update ${t}progress set pos=updates.newpos from updates
    where ${t}progress.g=updates.grp and ${t}progress.pos=updates.oldpos
      and updates.newpos>updates.oldpos returning g`)
  assert.equal(result.length,items.length)
}
function acknowledger(t,shared){
  let waiting=[],statements=0
  async function flush(){
    const batch=waiting;waiting=[]
    try{
      statements++
      await advance(shared,t,batch)
      for(const x of batch)x.resolve()
    }catch(e){for(const x of batch)x.reject(e)}
  }
  return {count:()=>statements,async ack(w,rows){
    if(!cursor(t)){
      statements++
      const ids=rows.map(r=>r.id)
      const result=await w.db.rows(`update ${t}jobs set done=true where g=${w.i} and not done and id in (${ids.join(',')}) returning id`)
      assert.equal(result.length,ids.length)
      return
    }
    for(let i=0;i<rows.length;i++)assert.equal(rows[i].pos,w.pos+i+1)
    const x={g:w.i,prev:w.pos,last:rows.at(-1).pos}
    if(shared)await new Promise((resolve,reject)=>{
      waiting.push({...x,resolve,reject})
      if(waiting.length===1)setTimeout(flush,2)
    })
    else{statements++;await advance(w.db,t,[x])}
    w.pos=x.last
  }}
}
async function recovery(){
  for(const t of ['jobs_test_','tx_test_','async_test_','grouped_test_']){
    const a=await connect(),b=await connect()
    await setup(a,t,2)
    const insert=id=>'insert into '+t+'orders values '+values(id,1)
    await a.exec('begin;'+insert(7)+';rollback')
    for(const table of ['orders','events'])assert.equal((await a.rows('select * from '+t+table+' where id=7')).length,0)
    const read=(c,g)=>c.rows(fetchSQL(t,g))
    const ids=async(c,g)=>(await read(c,g)).map(r=>r.id)
    const serialized=cursor(t)&&!deferred(t)
    const ack=acknowledger(t,t.startsWith('grouped_')?a:null)
    if(!local)await a.exec('begin;'+insert(1))
    if(serialized&&!local){
      await b.exec("begin;set local lock_timeout='100ms'")
      await assert.rejects(b.exec(insert(2)),e=>e.code==='55P03')
      await b.exec('rollback')
      assert.deepEqual(await ids(b,1),[])
      await a.exec('commit')
    }
    await b.exec(insert(2))
    if(deferred(t))assert.equal(await assign(b,t),1)
    const first=await read(b,1)
    const expected=serialized&&!local?[1,2]:[2]
    assert.deepEqual(first.map(x=>x.id),expected)
    await ack.ack({db:b,i:1,pos:0},first)
    if(local)await a.exec(insert(1))
    else if(!serialized)await a.exec('commit')
    if(deferred(t))assert.equal(await assign(b,t),1)
    await a.exec(insert(3))
    if(deferred(t))assert.equal(await assign(b,t),1)
    const pending=expected.length===2?[3]:[1,3]
    assert.deepEqual(await ids(b,1),pending)
    await b.close()
    await a.exec(insert(4))
    const r=await connect()
    if(!local)await r.listen(signal())
    if(deferred(t))assert.equal(await assign(r,t),1)
    assert.deepEqual(await ids(r,1),pending.concat(4))
    assert.deepEqual((await ids(r,2)).sort(),[1,2,3,4])
    const batch=await Promise.all([read(r,1),read(r,2)])
    await Promise.all(batch.map((rows,i)=>ack.ack({db:r,i:i+1,pos:i?0:first.length},rows)))
    for(const g of [1,2])assert.deepEqual(await ids(r,g),[])
    await r.close();await a.close()
  }
  out({recovery:true,rollback:true,redelivery:true,independent:true,
    invertedCommits:local?'sequential out-of-order IDs':true,writerLock:local?'untested':true})
}
async function scenario(t,g){
  const connections=[]
  async function open(){const c=await connect();connections.push(c);return c}
  const probe=await open()
  await setup(probe,t,g)
  const writers=[]
  for(let i=0;i<4;i++)writers.push(await open())
  const acks=acknowledger(t,t==='grouped_'?await open():null)
  const sequencer=deferred(t)?await open():null,ready=signal()
  if(sequencer&&!local)await sequencer.listen(ready,'k2_pending')
  let rounds=0
  async function sequence(){
    while(!stopped){
      check()
      const n=await assign(sequencer,t)
      rounds++
      if(n&&local)for(const w of groups)w.s.send()
      if(n<100&&!stopped)await ready.wait()
    }
  }
  const groups=[]
  for(let i=1;i<=g;i++){
    const db=await open(),s=signal()
    if(!local)await db.listen(s)
    groups.push({db,s,i,seen:new Set(),lat:[],reads:0,empty:0,pos:0})
  }
  let stopped=false,committed=0,peak=0,next=1,writing=true
  const writes=[],reads=[],started=new Map()
  const check=()=>{if(fatal)throw fatal}
  function backlog(){return groups.length?Math.max(0,committed-Math.min(...groups.map(w=>w.seen.size))):0}
  async function consume(w){
    while(!stopped){
      check()
      const rows=await w.db.rows(fetchSQL(t,w.i))
      w.reads++
      if(!rows.length){w.empty++;if(!stopped)await w.s.wait();continue}
      for(const r of rows){
        assert.equal(r.data,'x'.repeat(256))
        assert(started.has(r.id) && !w.seen.has(r.id))
      }
      assert.equal(new Set(rows.map(r=>r.id)).size,rows.length)
      await acks.ack(w,rows)
      const end=now()
      for(const r of rows){w.seen.add(r.id);w.lat.push(end-started.get(r.id))}
      if(t!=='jobs_'&&rows.length<100&&!stopped)await w.s.wait()
    }
  }
  async function business(){
    while(writing){
      check()
      const id=-(reads.length*47%1000+1),ts=now()
      const result=await probe.rows('select data from '+t+'orders where id='+id)
      reads.push(now()-ts)
      assert.equal(result.length,1)
      if(reads.at(-1)>500)throw Error('slow probe')
      await sleep(50)
    }
  }
  async function wal(){
    return local?null:(await probe.rows("select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::text as n"))[0].n
  }
  const before=await wal()
  const start=now(),deadline=start+seconds*1000
  async function produce(db,i){
    for(let due=start+i*25;due<deadline;due+=100){
      if(due>now())await sleep(Math.ceil(due-now()))
      if(now()>=deadline)break
      if(now()-due>=100)continue // missed slot, avoid a catch-up burst
      check()
      const first=next;next+=5
      const sql='insert into '+t+'orders values '+values(first,5)
      const ts=now()
      for(let id=first;id<first+5;id++)started.set(id,ts)
      await db.exec(sql)
      const elapsed=now()-ts
      writes.push(elapsed);committed+=5
      if(local){
        if(sequencer)ready.send()
        else for(const w of groups)w.s.send()
      }
      peak=Math.max(peak,backlog())
      if(peak>500||elapsed>500)throw Error('load limit')
    }
  }
  const workers=groups.map(w=>consume(w).catch(e=>{fatal=e}))
  if(sequencer)workers.push(sequence().catch(e=>{fatal=e}))
  const concurrent=business().catch(e=>{fatal=e})
  let end,drain,atStop
  try{
    await Promise.all(writers.map(produce))
    if(now()<deadline)await sleep(Math.ceil(deadline-now()))
    end=now();atStop=backlog();writing=false
    while(backlog() && now()-end<5000){check();await sleep(5)}
    drain=now()-end
  }finally{
    stopped=true;writing=false;ready.send()
    for(const w of groups)w.s.send()
    await Promise.all([...workers,concurrent])
  }
  check()
  const after=await wal()
  assert(committed>0)
  for(const w of groups)assert.equal(w.seen.size,committed)
  const count=async sql=>Number((await probe.rows('select count(*) as n from '+t+sql))[0].n)
  assert.equal(await count('orders where id>0'),committed)
  if(g>0)assert.equal(await count('events'),committed)
  if(cursor(t)){
    assert.equal(await count('events where pos between 1 and '+committed),committed)
    assert.equal(await count('progress where pos='+committed),g)
  }else if(g>0){
    assert.equal(await count('jobs'),g*committed)
    assert.equal(await count('jobs where not done'),0)
  }
  out({scenario:t,committed,missed:seconds*200-committed,eventsPerSec:+(1000*committed/(end-start)).toFixed(1),
    writeMs:stats(writes),lookupMs:stats(reads),peakObservedLag:peak,lagAtStop:atStop,
    drainMs:+drain.toFixed(2),clusterWalBytes:local?null:Number(BigInt(after)-BigInt(before)),
    lagFinal:backlog(),ackStatements:acks.count(),sequencerStatements:rounds,
    groups:groups.map(w=>({group:w.i,reads:w.reads,empty:w.empty,ackMs:stats(w.lat)})),verified:true})
  await Promise.all(connections.map(c=>c.close()))
}
async function main(){
  if(process.argv.length>5||(process.argv.length===5&&process.argv[4]!=='--recovery-only'))throw Error('usage')
  if(!['--sqlite','--create'].includes(mode)||!['10','60'].includes(duration))throw Error('usage')
  if(local){
    sqlite=await import('node:sqlite')
    folder=mkdtempSync(join(tmpdir(),'k2-cursors-'))
  }else{
    for(const k of ['PGHOST','PGUSER','PGDATABASE'])if(!process.env[k])throw Error('PG config')
    pg=(await import('pg')).default
    dbName='k2_load_'+randomBytes(8).toString('hex')
    const admin=await connect(true)
    out({requested:dbName})
    await admin.exec('create database '+dbName+' template template0')
    await admin.close()
  }
  out({backend:local?'sqlite simulated wake':'postgres listen',seconds,target:200})
  await recovery()
  if(process.argv[4]==='--recovery-only')return
  for(const [t,g] of [['base_',-1],['jobs_',5],['fast_',5],['tx_',5],['async_',5],['grouped_',5]])await scenario(t,g)
}
try{await main()}catch(e){
  fatal=e
  const safe=['usage','PG config','slow probe','load limit']
  out({stopped:e.code|| (safe.includes(e.message)?e.message:e.name),line:e.stack?.match(/k2-cursors\.mjs:(\d+)/)?.[1]})
  process.exitCode=1
}finally{
  await Promise.allSettled([...clients].map(c=>c.close()))
  if(folder)rmSync(folder,{recursive:true})
}

