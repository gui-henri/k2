/*
Node 24, pg@8, PGHOST PGPORT PGUSER PGDATABASE PGPASSWORD.
node k2-lock.mjs --create
One fresh database, retained. No consumers. One 5-row transaction per writer
per burst. seq is a cost control only: it cannot ensure commit order.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {setTimeout as pause} from 'node:timers/promises'
const now=()=>performance.now()
const log=x=>console.log(JSON.stringify(x))
const plan=[[1,200],[4,200],[8,200],[4,800],[8,800],[8,1600]]
const duration=6000
const clients=new Set()
let fault,stage='args',pg
function stats(a){
  assert(a.length&&a.every(Number.isFinite))
  const b=[...a].sort((x,y)=>x-y)
  const q=p=>+b[Math.ceil(p*b.length)-1].toFixed(3)
  return {p50:q(.5),p95:q(.95),p99:q(.99),max:q(1)}
}
function schedule(n,rate){
  const interval=5000*n/rate
  return {interval,slots:duration/interval}
}
async function connect(database){
  const c=new pg.Client({database,application_name:'k2_lock_lab',connectionTimeoutMillis:5000,
    statement_timeout:3000,lock_timeout:500,query_timeout:5500})
  clients.add(c)
  c.on('error',e=>{fault=e})
  await c.connect()
  assert.equal((await c.query('select current_database() as db')).rows[0].db,database)
  return c
}
async function close(c){clients.delete(c);await c.end()}
function schema(t,tx){
  return `
    create table ${t}orders(id int primary key,data text not null);
    create table ${t}events(id int primary key,data text not null,pos int not null unique);
    ${tx?'create table '+t+'head(n int not null); insert into '+t+'head values(0);':
      'create sequence '+t+'seq increment by 5 start with 1;'}
    create function ${t}capture() returns trigger language plpgsql as $$
    declare started timestamptz; prior_n int; batch_n int;
    begin
      select count(*) into batch_n from added;
      if batch_n <> 5 then raise exception 'invalid batch'; end if;
      started := clock_timestamp();
      ${tx?'update '+t+'head set n=n+batch_n returning n-batch_n into strict prior_n;':
        "prior_n := nextval('"+t+"seq')-1;"}
      perform set_config('k2.reserve_ms',(extract(epoch from clock_timestamp()-started)*1000)::text,true);
      insert into ${t}events select id,data,prior_n+row_number() over(order by id) from added;
      perform pg_notify('k2_ready','');
      return null;
    end; $$;
    create trigger cap after insert on ${t}orders referencing new table as added
    for each statement execute function ${t}capture();
    create function ${t}write(first_id int) returns double precision language plpgsql as $$
    begin
      insert into ${t}orders select first_id+i,repeat('x',256) from generate_series(0,4) s(i);
      return current_setting('k2.reserve_ms')::double precision;
    end; $$;`
}
function verify(row,total,tx){
  for(const k of ['orders','events','matched','maxpos'])assert.equal(Number(row[k]),total)
  assert.equal(row.minpos,1)
  if(tx)assert.equal(row.head,total)
}
async function run(pool,n,rate,tx){
  const t='b'+n+'_'+rate+'_'+(tx?'tx_':'seq_')
  stage=t
  const writers=pool.slice(0,n),c=pool[0]
  const {interval,slots}=schedule(n,rate)
  await c.query(schema(t,tx))
  const write='select '+t+'write($1::int) as ms'
  // Warm up each backend, keeping the warmup rows out of latency samples.
  for(let i=0;i<n;i++)await writers[i].query(write,[i*5+1])
  let rows=0,missed=0
  const reserve=[],latency=[],burst=[]
  const begin=now()
  for(let k=0;k<slots;k++){
    const due=begin+k*interval
    if(now()<due)await pause(Math.ceil(due-now()))
    if(fault)throw fault
    if(now()-due>=interval){missed+=5*n;continue}
    const ts=now()
    const result=await Promise.allSettled(writers.map(async(db,i)=>{
      const started=now()
      const r=await db.query(write,[5*n+rows+5*i+1])
      latency.push(now()-started)
      reserve.push(r.rows[0].ms)
    }))
    for(const r of result)if(r.status==='rejected')throw r.reason
    burst.push(now()-ts)
    rows+=n*5
    if(burst.at(-1)>500)throw Error('slow burst')
  }
  if(now()<begin+duration)await pause(Math.ceil(begin+duration-now()))
  const elapsed=now()-begin
  assert.equal(rows+missed,rate*duration/1000)
  const result=await c.query(`select (select count(*) from ${t}orders) as orders,
    count(*) as events,count(o.id) as matched,min(e.pos) as minpos,max(e.pos) as maxpos,
    ${tx?'(select n from '+t+'head)':'null'} as head
    from ${t}events e left join ${t}orders o on o.id=e.id and o.data=e.data`)
  verify(result.rows[0],rows+n*5,tx)
  const record={mode:tx?'tx':'seq',writers:n,target:rate,rows,missed,
    perSec:+(1000*rows/elapsed).toFixed(1),samples:reserve.length,
    reserveMs:stats(reserve),writeMs:stats(latency),burstMs:stats(burst),verified:true}
  log(record)
  return record
}
async function main(){
  if(process.argv.length!==3)throw Error('usage')
  if(process.argv[2]==='--test'){
    for(const [n,r] of plan){
      const {slots,interval}=schedule(n,r)
      assert(Number.isInteger(slots)&&slots*5*n===r*6&&interval>=25)
    }
    const ok={orders:'5',events:'5',matched:'5',minpos:1,maxpos:5,head:5}
    verify(ok,5,true)
    for(const key of Object.keys(ok))assert.throws(()=>verify({...ok,[key]:0},5,true),assert.AssertionError)
    assert.equal(stats([9,1,3]).p95,9)
    log({localChecks:true})
    return
  }
  if(process.argv[2]!=='--create')throw Error('usage')
  stage='config'
  for(const k of ['PGHOST','PGUSER','PGDATABASE'])assert(process.env[k])
  pg=(await import('pg')).default
  const name='k2_lock_'+randomBytes(8).toString('hex')
  stage='create'
  const admin=await connect(process.env.PGDATABASE)
  log({requested:name})
  await admin.query('create database '+name+' template template0')
  await close(admin)
  const pool=[]
  for(let i=0;i<8;i++)pool.push(await connect(name))
  for(const [j,[n,r]] of plan.entries()){
    const pair={}
    for(const tx of (j%2?[true,false]:[false,true])){
      const row=await run(pool,n,r,tx)
      pair[row.mode]=row
      if(row.missed>r*6*.05||row.writeMs.p95>100)throw Error('load limit')
    }
    log({writers:n,target:r,writeP95DeltaMs:+(pair.tx.writeMs.p95-pair.seq.writeMs.p95).toFixed(3),
      txReserveP95Under5:pair.tx.reserveMs.p95<5,noMisses:!pair.tx.missed&&!pair.seq.missed})
  }
  if(fault)throw fault
}
try{await main()}catch(e){
  log({stage,stopped:e.code||(['usage','slow burst','load limit'].includes(e.message)?e.message:e.name)})
  process.exitCode=1
}finally{await Promise.allSettled([...clients].map(close))}
