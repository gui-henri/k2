/* Node 20+ | npm install pg@8
   Use PGHOST PGPORT PGDATABASE PGUSER PGPASSWORD and your usual TLS settings.
   node k2-vpn.mjs --create
   Creates ONE fresh database, leaves it intact. Synthetic data only.
   The simulated worker reads rows and acknowledges them without business work.
*/
import {randomBytes} from 'node:crypto'
import {setTimeout as sleep} from 'node:timers/promises'
import assert from 'node:assert/strict'
const now=()=>performance.now()
function stats(values){
  const a=[...values].sort((x,y)=>x-y)
  const q=p=>+a[Math.ceil(a.length*p)-1].toFixed(2)
  return {samples:a.length,p50_ms:q(.5),p95_ms:q(.95)}
}
function signal(){
  let pending=false, wake
  return {
    notify(){pending=true;wake?.()},
    async wait(ms){
      if(!pending) await new Promise(resolve=>{
        const timer=setTimeout(resolve,ms)
        wake=()=>{clearTimeout(timer);resolve()}
      })
      wake=undefined
      pending=false
    }
  }
}
async function main(){
  if(process.argv[2]==='--test'){
    const s=signal()
    s.notify();await s.wait(1000)
    const w=s.wait(1000);s.notify();await w
    await s.wait(5)
    assert.deepEqual(stats([2,1,3]),{samples:3,p50_ms:2,p95_ms:3})
    return console.log('Local helpers OK')
  }
  if(process.argv[2]!=='--create'||!process.env.PGHOST||!process.env.PGDATABASE||!process.env.PGUSER)
    throw Error('Set PGHOST PGDATABASE PGUSER and pass --create')
  const {default:pg}=await import('pg')
  const name='k2_lab_'+randomBytes(8).toString('hex')
  const clients=[]
  async function connect(database){
    const c=new pg.Client({database,connectionTimeoutMillis:8000,statement_timeout:6000,application_name:'k2_vpn_test'})
    clients.push(c)
    c.on('error',()=>console.error('Connection interrupted'))
    await c.connect()
    assert.equal((await c.query('select current_database() as db')).rows[0].db,database)
    return c
  }
  try{
    const admin=await connect(process.env.PGDATABASE)
    console.log('New database requested',name)
    await admin.query('CREATE DATABASE '+name+' TEMPLATE template0')
    const p=await connect(name), w=await connect(name)
    const s=signal()
    w.on('notification',()=>s.notify())
    await w.query('listen k2_ready')
    await p.query(`
      create schema k2;
      create table k2.orders(id bigint generated always as identity primary key, data text);
      create table k2.events(id bigint primary key, data text, done boolean default false);
      create index pending on k2.events(id) where not done;
      create function k2.capture() returns trigger language plpgsql as $$
        begin
          insert into k2.events(id,data) select id,data from added;
          if TG_ARGV[0]='push' then perform pg_notify('k2_ready',''); end if;
          return null;
        end; $$;`)
    const insert=n=>"insert into k2.orders(data) select repeat('a',256) from generate_series(1,"+n+")"
    const fetch='select id,data from k2.events where not done order by id limit 100'
    async function mode(m){
      if(m!=='base') await p.query("create trigger capture after insert on k2.orders referencing new table as added for each statement execute function k2.capture('"+m+"')")
    }
    async function reset(m){
      if(m!=='base') await p.query('drop trigger capture on k2.orders')
    }
    const rtt=[]
    for(let i=0;i<30;i++){const t=now();await p.query('select 1');rtt.push(now()-t)}
    console.log('SELECT 1',stats(rtt))
    await mode('push')
    await p.query('begin;'+insert(3)+';rollback')
    assert.equal((await w.query(fetch)).rowCount,0)
    await reset('push')
    // Isolate write cost. No reader in this phase.
    for(const n of [1,100]){
      const timings={base:[],poll:[],push:[]}
      for(let round=0;round<3;round++){
        const order=['base','poll','push']
        for(const m of [...order.slice(round),...order.slice(0,round)]){
          await mode(m)
          for(let i=0;i<10;i++){
            const t=now();await p.query(insert(n));timings[m].push(now()-t)
          }
          await reset(m)
        }
      }
      for(const [m,a] of Object.entries(timings))console.log('write',m,n,stats(a))
    }
    await w.query('update k2.events set done=true where not done')
    await s.wait(1)
    // Single worker. One outstanding batch. Wake on notice or periodic safety scan.
    for(const m of ['poll','push']){
      await mode(m)
      let stop=false,queries=0,received=0,started,expected,resolveBatch
      const delays=[],confirmed=[]
      async function worker(){
        while(!stop){
          queries++
          const {rows}=await w.query(fetch)
          if(rows.length){
            delays.push(now()-started)
            assert.equal(rows.length,expected)
            const result=await w.query('update k2.events set done=true where id=any($1::bigint[]) and not done',[rows.map(r=>r.id)])
            assert.equal(result.rowCount,expected)
            received+=rows.length
            confirmed.push(now()-started)
            resolveBatch()
          }else if(!stop){
            if(m==='push')await s.wait(5000)
            else await sleep(250)
          }
        }
      }
      const running=worker()
      running.catch(()=>{})
      try{
        await sleep(3000)
        console.log(m,'idle reads in 3s',queries)
        for(const n of [1,100]){
          delays.length=confirmed.length=0
          for(let i=0;i<20;i++){
            await sleep((i*137)%300)
            expected=n
            const ready=new Promise(resolve=>{resolveBatch=resolve})
            started=now()
            await p.query(insert(n))
            let timer
            try{
              await Promise.race([ready,running,new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('worker timeout')),15000)})])
            }finally{clearTimeout(timer)}
          }
          console.log(m,n,'insert to read',stats(delays),'insert to ack',stats(confirmed))
        }
        assert.equal(received,2020)
      }finally{stop=true;s.notify();await running}
      await reset(m)
    }
  }finally{await Promise.allSettled(clients.map(c=>c.end()))}
}
main().catch(e=>{console.error('Stopped',e.code||e.name,e.name==='AssertionError'?'verification failed':'Check pg installation, environment, VPN and CREATEDB permission.');process.exitCode=1})

