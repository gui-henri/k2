/*
Node 24, pg@8, PGHOST PGPORT PGUSER PGDATABASE PGPASSWORD
node k2-hold.mjs --create     fresh retained database, two sessions
node k2-hold.mjs --test       offline assertions only
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {setTimeout as sleep} from 'node:timers/promises'
const log=x=>console.log(JSON.stringify(x))
const now=()=>performance.now()
const modes=['plain','direct','deferred']
const cases=[0,50,100,500].flatMap(ms=>['commit','rollback'].flatMap(end=>modes.map(mode=>({mode,ms,end}))))
const clients=new Set()
let stage='args',pg,fault
function schema(m){
  const d=m==='deferred'
  return `create table ${m}_orders(id int primary key);
    create table ${m}_events(pos int primary key,id int unique not null);
    create table ${m}_head(n int not null);
    insert into ${m}_head values(0);`+(m==='plain'?'':`
    create function ${m}_emit() returns trigger language plpgsql as $$
    declare p int;
    begin
      update ${m}_head set n=n+1 returning n into strict p;
      insert into ${m}_events(pos,id) values(p,new.id);
      perform pg_notify('k2_ready','');
      return null;
    end; $$;
    create ${d?'constraint ':''}trigger capture after insert on ${m}_orders
    ${d?'deferrable initially deferred':''}
    for each row execute function ${m}_emit();`)
}
function verify({mode,end},id,previous,orders,events,head){
  const ids=end==='commit'?[id,id+1]:[id+1]
  assert.deepEqual(orders,ids)
  const expected=mode==='plain'?[]:ids
  assert.equal(head,previous+expected.length)
  assert.deepEqual(events.map(x=>x.pos),expected.map((_,i)=>previous+i+1))
  assert.deepEqual(events.map(x=>x.id).sort((a,b)=>a-b),expected)
  if(mode==='direct'&&end==='commit')assert.equal(events[0].id,id)
}
function offline(){
  assert.equal(new Set(cases.map(x=>JSON.stringify(x))).size,24)
  for(const spec of cases){
    const {mode,end}=spec
    const sql=schema(mode)
    assert.equal(/deferrable\s+initially\s+deferred/i.test(sql),mode==='deferred')
    assert.equal(sql.includes('for each row'),mode!=='plain')
    const ids=end==='rollback'?[10]:[9,10]
    const order=mode==='plain'?[]:mode==='deferred'?[...ids].reverse():ids
    const rows=order.map((id,i)=>({id,pos:i+4}))
    const check=(events,head)=>verify(spec,9,3,ids,events,head)
    check(rows,3+rows.length)
    assert.throws(()=>check(rows,4+rows.length),assert.AssertionError)
    if(rows.length)assert.throws(()=>check(rows.slice(1),3+rows.length),assert.AssertionError)
  }
  log({verified:true,cases:cases.length})
}
async function open(database){
  const c=new pg.Client({database,application_name:'k2_hold',connectionTimeoutMillis:5000,
    lock_timeout:2000,statement_timeout:4000,query_timeout:6000,idle_in_transaction_session_timeout:5000})
  clients.add(c)
  c.on('error',e=>{fault=e})
  await c.connect()
  assert.equal((await c.query('select current_database() as db')).rows[0].db,database)
  return c
}
async function trial(a,b,spec,id){
  const {mode:m,ms,end}=spec
  stage=m+'_'+end+'_'+ms
  const head=async()=> (await a.query('select n from '+m+'_head')).rows[0].n
  const before=await head()
  const insert='insert into '+m+'_orders values ($1)'
  await a.query('begin')
  const a0=now()
  await a.query(insert,[id])
  const start=now()
  const second=b.query(insert,[id+1]).then(()=>({finish:now()}),error=>({error}))
  if(ms)await sleep(ms)
  const release=now()
  await a.query(end)
  const ended=now()
  const {finish,error}=await second
  if(error||fault)throw error||fault
  const orders=await a.query('select id from '+m+'_orders where id >= $1 order by id',[id])
  const events=await a.query('select pos,id from '+m+'_events where pos > $1 order by pos',[before])
  verify(spec,id,before,orders.rows.map(x=>x.id),events.rows,await head())
  return {insertA:start-a0,hold:release-start,finishA:ended-release,writeB:finish-start,
    early:finish<release,first:events.rows.length?(events.rows[0].id===id?'A':'B'):null}
}
async function main(){
  if(process.argv.length!==3||!['--test','--create'].includes(process.argv[2]))throw Error('usage')
  if(process.argv[2]==='--test'){stage='offline';return offline()}
  stage='config'
  for(const key of ['PGHOST','PGUSER','PGDATABASE'])assert(process.env[key])
  pg=(await import('pg')).default
  stage='create'
  const db='k2_hold_'+randomBytes(8).toString('hex')
  const admin=await open(process.env.PGDATABASE)
  log({requested:db})
  await admin.query('create database '+db+' template template0')
  await admin.end();clients.delete(admin)
  const a=await open(db),b=await open(db)
  let id=1
  for(const mode of modes){
    await a.query(schema(mode))
    await trial(a,b,{mode,ms:0,end:'commit'},id);id+=2
  }
  const results=cases.map(()=>[])
  for(let round=0;round<3;round++){
    for(let i=0;i<cases.length;i++){
      const index=3*Math.floor(i/3)+(i+round)%3
      const row=await trial(a,b,cases[index],id)
      results[index].push(row);id+=2
    }
  }
  if(fault)throw fault
  for(const [i,rows] of results.entries()){
    const series=k=>rows.map(r=>+r[k].toFixed(2))
    const median=k=>series(k).sort((a,b)=>a-b)[1]
    log({...cases[i],insertAMedianMs:median('insertA'),heldMedianMs:median('hold'),
      finishAMedianMs:median('finishA'),writeBMedianMs:median('writeB'),writeBMs:series('writeB'),
      bDoneBeforeRelease:rows.filter(r=>r.early).length,firstEvent:rows.map(r=>r.first),verified:true})
  }
  for(const ms of [50,100,500]){
    const byMode=Object.fromEntries(modes.map(mode=>{
      const rows=results.flatMap((r,i)=>cases[i].ms===ms&&cases[i].mode===mode?r:[])
      return [mode,rows.filter(r=>r.early).length]
    }))
    log({holdMs:ms,attemptsPerMode:6,bDoneBeforeRelease:byMode})
  }
}
try{await main()}catch(e){
  log({stopped:stage==='args'?'usage':e.code||e.name,...(stage==='args'?{}:{stage})})
  process.exitCode=1
}finally{await Promise.allSettled([...clients].map(c=>c.end()))}

