/*
Node 24, pg@8, PGHOST PGPORT PGUSER PGDATABASE PGPASSWORD.
node k2-commit.mjs --create  (one fresh retained database)
node k2-commit.mjs --test    (offline checks only)
No consumers. 12 measured bursts per case, one warmup and one rollback.
Only plain and deferred can wait for all INSERTs before sending COMMIT.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {setTimeout as sleep} from 'node:timers/promises'
const now=()=>performance.now()
const log=x=>console.log(JSON.stringify(x))
const modes=['plain','statement','direct','deferred']
const plan=[],rounds=12
for(const batch of [1,5,100])for(const writers of [1,4,8]){
  const rotation=plan.length/2%4
  for(const mode of [...modes.slice(rotation),...modes.slice(0,rotation)])
    plan.push({batch,writers,mode,gate:'insert'})
  if(writers>1)for(const mode of (writers===4?['plain','deferred']:['deferred','plain']))
    plan.push({batch,writers,mode,gate:'commit'})
}
const clients=new Set()
let stage='args',pg,fault
async function open(database){
  const db=new pg.Client({database,application_name:'k2_commit_lab',connectionTimeoutMillis:5000,
    lock_timeout:1500,statement_timeout:4000,query_timeout:6500,idle_in_transaction_session_timeout:5000})
  clients.add(db)
  db.on('error',e=>{fault=e})
  await db.connect()
  assert.equal((await db.query('select current_database() as db')).rows[0].db,database)
  return db
}
function schema(t,mode){
  const table=`create table ${t}orders(id int primary key,data text not null);`
  if(mode==='plain')return table
  const d=mode==='deferred',stmt=mode==='statement'
  return table+`
    create table ${t}events(id int primary key,data text not null,pos int unique not null);
    create table ${t}head(n int not null);
    insert into ${t}head values(0);
    create function ${t}emit() returns trigger language plpgsql as $$
    declare p int; amount int;
    begin
      ${stmt?`
      select count(*) into amount from added;
      update ${t}head set n=n+amount returning n-amount into strict p;
      insert into ${t}events select id,data,p+row_number() over(order by id) from added;`:`
      update ${t}head set n=n+1 returning n into strict p;
      insert into ${t}events values(new.id,new.data,p);`}
      perform pg_notify('k2_ready','');
      return null;
    end; $$;
    create ${d?'constraint ':''}trigger capture after insert on ${t}orders
    ${stmt?'referencing new table as added':d?'deferrable initially deferred':''}
    for each ${stmt?'statement':'row'} execute function ${t}emit();`
}
function stats(values){
  assert(values.length&&values.every(x=>Number.isFinite(x)&&x>=0))
  const sorted=[...values].sort((a,b)=>a-b)
  const q=f=>+sorted[Math.ceil(f*values.length)-1].toFixed(3)
  return {p50:q(.5),p95:q(.95),max:q(1)}
}
async function all(items,fn){
  const r=await Promise.allSettled(items.map(fn))
  const bad=r.find(x=>x.status==='rejected')
  if(bad)throw bad.reason
  if(fault)throw fault
}
async function burst(pool,sql,first,{batch,gate,mode}){
  if(gate==='commit')assert(['plain','deferred'].includes(mode))
  const rows=pool.map(()=>({}))
  const insert=async(c,i)=>{
    const start=now()
    await c.query(sql,[first+i*batch,batch])
    rows[i].insertEnd=now()
    rows[i].insert=rows[i].insertEnd-start
  }
  const commit=async(c,i)=>{
    const r=rows[i]
    r.sent=now()
    await c.query('commit')
    r.commit=now()-r.sent
    r.active=r.insert+r.commit
    r.wait=r.sent-r.insertEnd
  }
  try{
    await all(pool,c=>c.query('begin'))
    const start=now()
    if(gate==='commit'){
      await all(pool,insert)
      await all(pool,commit)
    }else{
      await all(pool,async(c,i)=>{await insert(c,i);await commit(c,i)})
    }
    const sent=rows.map(r=>r.sent)
    return {rows,elapsed:now()-start,skew:Math.max(...sent)-Math.min(...sent)}
  }catch(e){
    await Promise.allSettled(pool.map(c=>c.query('rollback')))
    throw e
  }
}
function verify(row,n,capture){
  assert.equal(row.total,n)
  assert.equal(row.valid,n)
  if(capture){
    assert.equal(row.events,n)
    assert.equal(row.matched,n)
    assert.equal(row.head,n)
    assert.equal(row.positioned,n)
  }
}
async function validate(c,t,total,mode){
  const capture=mode!=='plain'
  const check=capture?`,
    (select count(*)::int from ${t}events) events,
    (select count(*)::int from ${t}events e join ${t}orders o using(id) where e.data=o.data) matched,
    (select n from ${t}head) head,
    (select count(*)::int from ${t}events where pos between 1 and $1) positioned`:''
  const result=await c.query(`select count(*)::int as total,
    (count(*) filter(where id between 1 and $1 and data=lpad(id::text,256,'x')))::int as valid
    ${check} from ${t}orders`,[total])
  verify(result.rows[0],total,capture)
}
async function run(connections,spec,index){
  const {mode,writers,batch,gate}=spec,t='k'+index+'_'
  stage=t+mode+'_'+gate
  const pool=connections.slice(0,writers),db=pool[0]
  await db.query(schema(t,mode))
  const sql=`insert into ${t}orders select i,lpad(i::text,256,'x')
    from generate_series($1::int,$1::int+$2::int-1) s(i)`
  await db.query('begin')
  try{await db.query(sql,[1,batch])}finally{await db.query('rollback')}
  await validate(db,t,0,mode)
  const size=batch*writers,interval=Math.max(50,Math.ceil(1000*size/1600))
  const samples=[],elapsed=[],skew=[]
  let first=1
  for(let k=0;k<=rounds;k++){
    const start=now()
    const r=await burst(pool,sql,first,spec)
    if(r.elapsed>500)throw Error('slow burst')
    if(k){samples.push(...r.rows);elapsed.push(r.elapsed);skew.push(r.skew)}
    first+=size
    const remaining=interval-(now()-start)
    if(remaining>0)await sleep(Math.ceil(remaining))
  }
  await validate(db,t,first-1,mode)
  assert.equal(samples.length,writers*rounds)
  const metric=k=>stats(samples.map(x=>x[k]))
  const result={...spec,samples:samples.length,measuredRows:size*rounds,
    insertMs:metric('insert'),commitMs:metric('commit'),activeMs:metric('active'),
    gateWaitMs:metric('wait'),commitDispatchSpreadMs:stats(skew),burstMs:stats(elapsed),verified:true}
  log(result)
  return result
}
async function offline(){
  assert.equal(new Set(plan.map(x=>JSON.stringify(x))).size,48)
  for(const spec of plan){
    const {mode,writers,gate}=spec
    assert.equal(/deferrable\s+initially\s+deferred/i.test(schema('test_',mode)),mode==='deferred')
    let inserts=0,commits=0
    const pool=Array.from({length:writers},(_,i)=>({async query(sql){
      if(sql==='insert'){
        if(i===writers-1)await sleep(1)
        inserts++
      }
      if(sql==='commit'){
        if(gate==='commit')assert.equal(inserts,writers)
        else if(writers>1&&commits===0)assert(inserts<writers)
        commits++
      }
    }}))
    await burst(pool,'insert',1,spec)
    assert.equal(commits,writers)
  }
  const row={total:5,valid:5,events:5,matched:5,head:5,positioned:5}
  verify(row,5,true)
  for(const k of Object.keys(row))assert.throws(()=>verify({...row,[k]:4},5,true),assert.AssertionError)
  let rollback=0,commits=0
  const broken=[0,1].map(i=>({async query(sql){
    if(i&&sql==='insert')throw Error('fixture')
    if(sql==='rollback')rollback++
    if(sql==='commit')commits++
  }}))
  await assert.rejects(burst(broken,'insert',1,{mode:'deferred',gate:'commit',batch:1}),/fixture/)
  assert.equal(rollback,2);assert.equal(commits,0)
  log({verified:true,scenarios:plan.length})
}
async function main(){
  if(process.argv.length!==3||!['--test','--create'].includes(process.argv[2]))throw Error('usage')
  if(process.argv[2]==='--test'){stage='offline';return offline()}
  stage='config'
  for(const k of ['PGHOST','PGUSER','PGDATABASE'])assert(process.env[k])
  pg=(await import('pg')).default
  const name='k2_commit_'+randomBytes(8).toString('hex')
  stage='create'
  const admin=await open(process.env.PGDATABASE)
  log({requested:name})
  await admin.query('create database '+name+' template template0')
  await admin.end();clients.delete(admin)
  const pool=[],results=[]
  for(let i=0;i<8;i++)pool.push(await open(name))
  for(const [i,spec] of plan.entries())results.push(await run(pool,spec,i))
  if(fault)throw fault
  for(const batch of [1,5,100]){
    const rows=results.filter(x=>x.batch===batch&&x.writers===8)
    const summary={}
    for(const x of rows)summary[x.gate+'_'+x.mode]=x.gate==='insert'?x.activeMs.p95:x.commitMs.p95
    log({batch,writers:8,p95Ms:summary})
  }
}
try{await main()}catch(e){
  log(stage==='args'?{stopped:'usage'}:{stage,stopped:e.code||(e.message==='slow burst'?e.message:e.name)})
  process.exitCode=1
}finally{await Promise.allSettled([...clients].map(c=>c.end()))}

