// Opt-in acceptance test, about a minute. No PostgreSQL access.
import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { fileURLToPath } from 'node:url'

const arg = process.argv.slice(2)
assert(arg.length === 0 || (arg.length === 1 && arg[0] === '--control'))
const script = arg.length ? '../k2-load.mjs' : '../k2-cursors.mjs'
const file = fileURLToPath(new URL(script, import.meta.url))
const result = spawnSync(process.execPath, [file, '--sqlite', '10'], {
  timeout: 180_000, encoding: 'utf8', windowsHide: true
})
if (result.error) throw result.error
assert.equal(result.status, 0, result.stderr + result.stdout)
process.stdout.write(result.stdout)
const records = result.stdout.trim().split(/\r?\n/).map(line => JSON.parse(line))
const header = records[0]
assert.match(header.backend, /^sqlite/i)
assert.equal(header.seconds, 10)
assert.equal(header.target, 200)
assert(records.some(row => row.recovery === true), 'missing successful cursor recovery test')
const scenarios = records.filter(row => row.scenario)
assert.deepEqual(scenarios.map(row => row.scenario).sort(),
  ['async_', 'base_', 'fast_', 'grouped_', 'jobs_', 'tx_'])
for (const row of scenarios) {
  const { scenario, committed, missed, groups } = row
  assert.equal(row.verified, true, scenario)
  assert(Number.isInteger(committed) && committed > 0, scenario)
  assert(Number.isInteger(missed) && missed >= 0, scenario)
  assert.equal(committed + missed, header.seconds * header.target, scenario)
  assert.equal(row.lagFinal ?? row.lagAtStop, 0, scenario)
  assert.deepEqual(groups.map(g => g.group).sort(), scenario === 'base_' ? [] : [1, 2, 3, 4, 5])
  for (const g of groups) {
    const id = scenario + g.group
    assert.equal(g.ackMs.n, committed, id)
    assert(Number.isInteger(g.reads) && g.reads > 0, id)
    assert(Number.isInteger(g.empty) && g.empty >= 0 && g.empty < g.reads, id)
    const { p50, p95, p99 } = g.ackMs
    assert([p50, p95, p99].every(Number.isFinite) && p50 >= 0 && p50 <= p95 && p95 <= p99, id)
  }
}
console.error('SQLite cursor acceptance passed')
