import test from 'node:test'
import assert from 'node:assert/strict'
import {spawnSync} from 'node:child_process'

test('cursores recuperam posições independentes com ids fora de ordem',()=>{
  const r=spawnSync(process.execPath,['k2-cursors.mjs','--sqlite','10','--recovery-only'],
    {encoding:'utf8',timeout:15000,windowsHide:true})
  if(r.error)throw r.error
  const last=JSON.parse(r.stdout.trim().split(/\r?\n/).at(-1))
  if(r.status!==0&&(r.status!==1||last.stopped!=='ERR_ASSERTION'))throw Error('Falha no executor de recuperação')
  assert.equal(r.status,0)
  assert.equal(last.recovery,true)
  assert.equal(last.independent,true)
  assert.equal(last.redelivery,true)
})
