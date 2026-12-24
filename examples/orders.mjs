import {postgres} from '../postgres.mts'
import {created,installSQL,listen} from './orders.mts'

async function main(){
  const action=process.argv[2]
  if(process.argv.length!==3||!['preview','status','listen'].includes(action))throw Error('usage')
  if(action==='preview'){console.log(installSQL());return}
  if(!process.env.PGHOST||!process.env.PGUSER||!/^k2_demo_[0-9a-f]{16}$/.test(process.env.PGDATABASE??''))throw Error('demo')
  const {default:pg}=await import('pg')
  const c=new pg.Client({application_name:'k2_orders',connectionTimeoutMillis:5000,query_timeout:7000})
  const controller=new AbortController()
  const stop=()=>controller.abort()
  process.once('SIGINT',stop)
  let lost=false
  c.on('error',()=>{lost=true;stop()})
  try{
    await c.connect()
    const app=postgres(c)
    if(action==='listen')await listen(app,controller.signal)
    else console.log(await app.status(created,'audit'))
    if(lost)throw Error('lost')
  }finally{
    process.off('SIGINT',stop)
    await c.end()
  }
}
main().catch(e=>{
  if(e.message==='usage')console.error('node examples/orders.mjs preview | status | listen')
  else if(e.message==='demo')console.error('Defina PGHOST, PGUSER e PGDATABASE usando o banco k2_demo_ criado pela demonstração.')
  else console.error(/^[A-Z0-9_]{3,32}$/.test(e.code??'')?e.code:'CONNECTION_FAILED')
  process.exitCode=1
})
