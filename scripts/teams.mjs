import {cpSync,mkdtempSync,rmSync,readFileSync,writeFileSync} from 'node:fs'
import {join} from 'node:path'
import {tmpdir} from 'node:os'
import {fileURLToPath,pathToFileURL} from 'node:url'
import {spawnSync} from 'node:child_process'
import assert from 'node:assert/strict'

const root=fileURLToPath(new URL('..',import.meta.url))
const teamRoot=join(root,'examples','teams')
const contract=join(teamRoot,'sales-events')
const sdk=['kit.mts','engine.d.mts','pg-migration.mts','postgres.mts']
const read=p=>readFileSync(p,'utf8').replaceAll('\r','').trim()
const load=p=>import(pathToFileURL(p).href)

export async function verifyTeams(ts,checkTypes,useNpm=false){
  const temp=mkdtempSync(join(tmpdir(),'k2-teams-'))
  try{
    if(ts){
      const cfg=ts.getParsedCommandLineOfConfigFile(join(contract,'tsconfig.json'),{},{...ts.sys})
      const program=ts.createProgram(cfg.fileNames,cfg.options)
      const files=[]
      const result=program.emit(undefined,(path,code)=>{
        files.push(path)
        assert.equal(read(path),code.replaceAll('\r','').trim(),'Recompile o pacote de contratos')
      })
      assert(!result.emitSkipped&&files.length===2)
    }
    const tasks=['sales','inventory']
    for(const team of tasks){
      const project=join(temp,team)
      cpSync(join(teamRoot,team),project,{recursive:true})
      for(const file of sdk)cpSync(join(root,file),join(project,file))
      writeFileSync(join(project,'package.json'),JSON.stringify({name:team,private:true,type:'module'}))
      if(useNpm){
        const pkg=join(contract,'demo-sales-events-1.0.0.tgz')
        const install=spawnSync(process.execPath,[process.env.npm_execpath,'install','--offline','--no-audit','--no-fund','--ignore-scripts','--no-save',pkg],{cwd:project,encoding:'utf8',windowsHide:true,timeout:30000})
        if(install.error)throw install.error
        assert.equal(install.status,0,install.stderr)
      }else{
        const dest=join(project,'node_modules','@demo','sales-events')
        for(const entry of ['package.json','dist'])cpSync(join(contract,entry),join(dest,entry),{recursive:true})
      }
      const installed=join(project,'node_modules','@demo','sales-events')
      for(const file of ['index.mjs','index.d.mts']){
        assert.equal(read(join(installed,'dist',file)),read(join(contract,'dist',file)))
      }
      const {OrderCreated,OrderSettled}=await load(join(installed,'dist','index.mjs'))
      assert.deepEqual(OrderCreated,{topic:'order.created',owner:'sales',fields:{id:'number',paid:'boolean'}})
      assert.deepEqual(OrderSettled,{topic:'order.settled',owner:'sales',fields:{order_id:'bigint',amount:'numeric',paid:'boolean'}})
      if(checkTypes)checkTypes(team==='sales'?[join(project,'main.mts')]:[join(project,'main.mts'),join(project,'types.mts')])
    }
    const sales=await load(join(temp,'sales','main.mts'))
    const stock=await load(join(temp,'inventory','main.mts'))
    assert.match(sales.sql,/after insert on public\."orders"/i)
    assert.match(sales.settledSql,/pg_catalog\.int8/)
    assert.match(sales.settledSql,/pg_catalog\.numeric/)
    assert.match(sales.settledSql,/INVALID_NUMERIC/)
    assert.match(sales.settledSql,/\(NEW\."order_id"\)::pg_catalog\.text/)
    assert.match(sales.settledSql,/\(NEW\."amount"\)::pg_catalog\.text/)
    // Exercise the consumer's separate SDK copy against projected metadata, without a DB.
    const {postgres}=await load(join(temp,'inventory','postgres.mts'))
    const {EventEmitter}=await import('node:events')
    const client=new EventEmitter()
    client.query=async(sql,args)=>{
      if(sql.includes('k2:meta')){
        assert(sql.includes('.contract')&&!sql.includes('.meta'))
        return {rows:[{contract:[1,'order.created','sales',[['id','number'],['paid','boolean']]]}]}
      }
      if(sql.includes('k2:access')){
        assert.equal(args[0],'inventory')
        return {rows:[{ok:true}]}
      }
      assert(sql.includes('k2:status')&&args[0]==='inventory')
      return {rows:[{position:'0',latest:'1',pending:'1'}]}
    }
    assert.equal((await stock.status(postgres(client))).pending,'1')
    const settledClient=new EventEmitter()
    let settledPos=0
    const settledPayload={order_id:'9223372036854775807',amount:'12345.6789',paid:true}
    settledClient.query=async(sql,args)=>{
      if(sql.includes('k2:meta')){
        assert(sql.includes('.contract')&&!sql.includes('.meta'))
        return {rows:[{contract:[1,'order.settled','sales',[['amount','numeric'],['order_id','bigint'],['paid','boolean']]]}]}
      }
      if(sql.includes('k2:access')){
        assert.equal(args[0],'inventory')
        return {rows:[{ok:true}]}
      }
      if(sql.includes('k2:lock')||sql.includes('k2:unlock'))return {rows:[{ok:true}]}
      if(sql.includes('k2:register'))return {rows:[]}
      if(sql.includes('k2:status'))return {rows:[{position:String(settledPos),latest:'1',pending:String(1-settledPos)}]}
      if(sql.includes('k2:read')){
        const rows=settledPos===0?[{floor:'0',id:'1',payload:settledPayload}]:[{floor:'0',id:null,payload:null}]
        return {rows}
      }
      if(sql.includes('k2:ack')){
        settledPos=Number(args[2])
        return {rows:[{pos:args[2]}]}
      }
      throw Error('Unexpected query')
    }
    const received=[]
    assert.equal(await stock.consumeSettled(postgres(settledClient),(data,eventId)=>{
      received.push({eventId,data})
    }),true)
    assert.deepEqual(received,[{eventId:'1',data:{order_id:'9223372036854775807',amount:'12345.6789',paid:true}}])
    console.log('OK: sales + inventory, @demo/sales-events 1.0.0, status + settled simulados')
  }finally{rmSync(temp,{recursive:true,force:true,maxRetries:3})}
}
if(process.argv[1]===fileURLToPath(import.meta.url))await verifyTeams(null,null,Boolean(process.env.npm_execpath))
