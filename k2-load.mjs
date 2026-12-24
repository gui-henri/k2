/*
Node 24. Local smoke test: node k2-load.mjs --sqlite
PostgreSQL: npm install pg@8, set PGHOST PGPORT PGUSER PGDATABASE PGPASSWORD.
node k2-load.mjs --create [10|60]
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
  const c=new pg.Client({database,application_name:'k2_load_lab',connectionTimeoutMillis:6000,
    statement_timeout:5000,lock_timeout:1500,query_timeout:8000})
  c.on('error',e=>{fatal=e})
  const db={async exec(sql){await c.query(sql)},async rows(sql){return (await c.query(sql)).rows},
    listen:async s=>{c.on('notification',()=>s.send());await c.query('listen k2_ready')},
    async close(){clients.delete(db);await c.end()}}
  clients.add(db)
  await c.connect()
  assert.equal((await db.rows('select current_database() as db'))[0].db,database)
  return db
}
const values=(start,n)=>Array.from({length:n},(_,i)=>'('+(start+i)+",'"+'x'.repeat(256)+"')").join(',')
async function setup(c,t,g){
  await c.exec(`create table ${t}orders(id int primary key,data text not null);
    create table ${t}events(id int primary key,data text not null);
    create table ${t}jobs(g int,id int references ${t}events,done boolean not null default false,primary key(g,id));
    create index ${t}pending on ${t}jobs(g,id) where not done;`)
  for(let i=-1000;i<0;i+=100)await c.exec('insert into '+t+'orders values '+values(i,100))
  if(g<0)return
  const capture=local?
    `create trigger ${t}cap after insert on ${t}orders begin
       insert into ${t}events values(new.id,new.data);
       ${Array.from({length:g},(_,i)=>'insert into '+t+'jobs(g,id) values('+(i+1)+',new.id);').join('')}
     end;`:
    `create function ${t}capture() returns trigger language plpgsql as $$
      begin
        insert into ${t}events select id,data from added;
        insert into ${t}jobs(g,id) select s.g,a.id from added a cross join generate_series(1,${g}) s(g);
        perform pg_notify('k2_ready','');
        return null;
      end; $$;
      create trigger ${t}cap after insert on ${t}orders referencing new table as added
      for each statement execute function ${t}capture();`
  await c.exec(capture)
}
const fetchSQL=(t,g)=>`select j.id,e.data from ${t}jobs j join ${t}events e on e.id=j.id
  where j.g=${g} and not j.done order by j.id limit 100`
async function ack(c,t,g,ids){
  const rows=await c.rows(`update ${t}jobs set done=true where g=${g} and not done and id in (${ids.join(',')}) returning id`)
  assert.equal(rows.length,ids.length)
}
async function recovery(){
  const a=await connect(),b=await connect()
  await setup(a,'test_',2)
  const insert=id=>'insert into test_orders values '+values(id,1)
  await a.exec('begin;'+insert(7)+';rollback')
  for(const table of ['orders','jobs','events'])
    assert.equal((await a.rows('select * from test_'+table+' where id=7')).length,0)
  if(!local)await a.exec('begin;'+insert(1))
  await b.exec(insert(2))
  const read=async(c,g)=>(await c.rows(fetchSQL('test_',g))).map(r=>r.id)
  assert.deepEqual(await read(b,1),[2])
  await ack(b,'test_',1,[2])
  if(local)await a.exec(insert(1))
  else await a.exec('commit')
  assert.deepEqual(await read(b,1),[1])
  await b.close() // disconnected before ack
  await a.exec(insert(3))
  const r=await connect()
  if(!local)await r.listen(signal())
  assert.deepEqual(await read(r,1),[1,3])
  assert.deepEqual(await read(r,2),[1,2,3])
  await ack(r,'test_',1,[1,3]);await ack(r,'test_',2,[1,2,3])
  assert.deepEqual(await read(r,1),[])
  assert.deepEqual(await read(r,2),[])
  await r.close();await a.close()
  out({rollback:true,readBeforeAckRedelivered:true,reconnect:true,independent:true,
    invertedCommits:local?'sequential IDs only':true})
}
async function scenario(t,g){
  const connections=[]
  async function open(){const c=await connect();connections.push(c);return c}
  const probe=await open()
  await setup(probe,t,g)
  const writers=[]
  for(let i=0;i<4;i++)writers.push(await open())
  const groups=[]
  for(let i=1;i<=g;i++){
    const db=await open(),s=signal()
    if(!local)await db.listen(s)
    groups.push({db,s,i,seen:new Set(),lat:[],reads:0})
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
      if(!rows.length){if(!stopped)await w.s.wait();continue}
      for(const r of rows){
        assert.equal(r.data,'x'.repeat(256))
        assert(started.has(r.id) && !w.seen.has(r.id))
      }
      await ack(w.db,t,w.i,rows.map(r=>r.id))
      const end=now()
      for(const r of rows){w.seen.add(r.id);w.lat.push(end-started.get(r.id))}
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
      if(local)for(const w of groups)w.s.send()
      peak=Math.max(peak,backlog())
      if(peak>500||elapsed>500)throw Error('load limit')
    }
  }
  const workers=groups.map(w=>consume(w).catch(e=>{fatal=e}))
  const concurrent=business().catch(e=>{fatal=e})
  let end,drain,atStop
  try{
    await Promise.all(writers.map(produce))
    if(now()<deadline)await sleep(Math.ceil(deadline-now()))
    end=now();atStop=backlog();writing=false
    while(backlog() && now()-end<5000){check();await sleep(5)}
    drain=now()-end
  }finally{
    stopped=true;writing=false
    for(const w of groups)w.s.send()
    await Promise.all([...workers,concurrent])
  }
  check()
  const after=await wal()
  assert(committed>0)
  for(const w of groups)assert.equal(w.seen.size,committed)
  const count=async sql=>Number((await probe.rows('select count(*) as n from '+t+sql))[0].n)
  assert.equal(await count('orders where id>0'),committed)
  assert.equal(await count('events'),g<0?0:committed)
  assert.equal(await count('jobs'),Math.max(g,0)*committed)
  assert.equal(await count('jobs where not done'),0)
  out({scenario:t,committed,missed:seconds*200-committed,eventsPerSec:+(1000*committed/(end-start)).toFixed(1),
    writeMs:stats(writes),lookupMs:stats(reads),peakObservedLag:peak,lagAtStop:atStop,
    drainMs:+drain.toFixed(2),clusterWalBytes:local?null:Number(BigInt(after)-BigInt(before)),
    groups:groups.map(w=>({group:w.i,reads:w.reads,ackMs:stats(w.lat)})),verified:true})
  await Promise.all(connections.map(c=>c.close()))
}
async function main(){
  if(!['--sqlite','--create'].includes(mode)||!['10','60'].includes(duration))throw Error('usage')
  if(local){
    sqlite=await import('node:sqlite')
    folder=mkdtempSync(join(tmpdir(),'k2-load-'))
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
  for(const [t,g] of [['base_',-1],['capture_',0],['one_',1],['five_',5]])await scenario(t,g)
}
try{await main()}catch(e){
  fatal=e
  const safe=['usage','PG config','slow probe','load limit']
  out({stopped:e.code|| (safe.includes(e.message)?e.message:e.name),line:e.stack?.match(/k2-load\.mjs:(\d+)/)?.[1]})
  process.exitCode=1
}finally{
  await Promise.allSettled([...clients].map(c=>c.close()))
  if(folder)rmSync(folder,{recursive:true})
}
