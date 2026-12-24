import test from 'node:test'
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const script = fileURLToPath(new URL('../k2-commit.mjs', import.meta.url))
function run(...args) {
  const env = { ...process.env }
  for (const key of Object.keys(env)) {
    if (/^(PG|DATABASE_URL)/i.test(key)) delete env[key]
  }
  const child = spawnSync(process.execPath, [script, ...args], {
    encoding: 'utf8', env, timeout: 15000, windowsHide: true
  })
  if (child.error) throw child.error
  if (child.signal || !child.stdout.trim()) throw Error(child.stderr || 'Executor sem resultado')
  const result = JSON.parse(child.stdout)
  if (child.status !== 0 && !(child.status === 1 && ['usage', 'ERR_ASSERTION'].includes(result.stopped))) {
    throw Error('Falha de execução fora do contrato de teste')
  }
  return { status: child.status, result }
}

test('verifica offline os 48 cenários de concorrência e lotes', () => {
  const { status, result } = run('--test')
  assert.equal(status, 0)
  assert.equal(result.verified, true)
  assert.equal(result.scenarios, 48)
})

test('benchmark de commits rejeita argumento extra antes da conexão', () => {
  const { status, result } = run('--create', 'extra')
  assert.equal(status, 1)
  assert.equal(result.stopped, 'usage')
})
