import test from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const file = fileURLToPath(new URL('../k2-hold.mjs', import.meta.url))
function run(...args) {
  const env = { ...process.env }
  for (const key of Object.keys(env)) if (/^PG/i.test(key)) delete env[key]
  const r = spawnSync(process.execPath, [file, ...args], {
    env, encoding: 'utf8', timeout: 15000, windowsHide: true
  })
  if (r.error) throw r.error
  if (r.signal || !r.stdout.trim()) throw Error(r.stderr || 'Executor sem resultado')
  return { status: r.status, result: JSON.parse(r.stdout) }
}

test('confere offline os 24 cenários de transações abertas', () => {
  const { status, result } = run('--test')
  if(status!==0&&result.stopped!=='ERR_ASSERTION')throw Error('Falha de infraestrutura no executor')
  assert.equal(status, 0)
  assert.equal(result.verified, true)
  assert.equal(result.cases, 24)
})

test('rejeita argumento inesperado antes de conectar ao PostgreSQL', () => {
  const { status, result } = run('--create', 'invalid')
  assert.equal(status, 1)
  assert.equal(result.stopped, 'usage')
})
