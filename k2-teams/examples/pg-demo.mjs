/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD.
node examples/pg-demo.mjs --create
Creates and retains a fresh synthetic database. No access to existing app tables.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {setTimeout as sleep} from 'node:timers/promises'

const log = data => console.log(JSON.stringify(data))
const clients = new Set()
let stage = 'args'
let fault = false

async function open(pg, database) {
  const client = new pg.Client({
    database, application_name: 'k2_pg_demo', connectionTimeoutMillis: 5000,
    lock_timeout: 2000, statement_timeout: 5000, query_timeout: 7500,
    idle_in_transaction_session_timeout: 15000
  })
  clients.add(client)
  client.on('error', () => { fault = true })
  await client.connect()
  assert.equal((await client.query('select current_database() as db')).rows[0].db, database)
  return client
}

async function close(client) {
  await client.end()
  clients.delete(client)
}

async function main() {
  if (process.argv.length !== 3 || process.argv[2] !== '--create') throw Error('usage')
  stage = 'sdk'
  const {onInsert, postgres} = await import('../postgres.mts')
  const {OrderCreated} = await import('./teams/sales-events/dist/index.mjs')
  const created = onInsert('orders', OrderCreated)

  stage = 'config'
  for (const key of ['PGHOST','PGUSER','PGDATABASE']) assert(process.env[key])
  stage = 'pg'
  const {default: pg} = await import('pg')

  stage = 'create'
  const admin = await open(pg, process.env.PGDATABASE)
  const database = 'k2_demo_' + randomBytes(8).toString('hex')
  await admin.query('create database ' + database + ' template template0')
  log({database, retained:true})
  await close(admin)

  stage = 'setup'
  const shop = await open(pg, database)
  const ledger = await open(pg, database)
  await shop.query(`
    create table public.orders(id integer primary key, paid boolean not null, secret text not null);
    create table public.receipts(event_id bigint primary key, order_id integer not null)`)
  const firstClient = await open(pg, database)
  const worker = postgres(firstClient)
  await worker.apply(created)
  await worker.apply(created)

  // The existing producer only uses SQL. Its private column must never leave orders.
  stage = 'rollback'
  const insert = id => shop.query('insert into public.orders values ($1, true, $2)', [id, 'synthetic-private'])
  await shop.query('begin')
  await insert(999)
  await shop.query('rollback')
  assert.equal((await shop.query('select id from public.orders')).rowCount, 0)
  stage = 'capture'
  await insert(101)
  const records = await shop.query('select payload from "k2_order.created".events')
  assert.deepEqual(records.rows, [{payload:{id:101, paid:true}}])
  log({rollback:true, captured:1, privateColumnExcluded:true})

  // A unique event ID makes receipt creation safe after a lost response.
  const attempts = []
  async function receipt(data, id) {
    assert.deepEqual(data, {id:101, paid:true})
    assert.equal(id, '1')
    await ledger.query('insert into public.receipts values ($1,$2) on conflict(event_id) do nothing', [id, data.id])
    attempts.push(id)
    if (attempts.length === 1) throw Error('simulated lost response')
  }

  stage = 'failure'
  await assert.rejects(worker.consume(OrderCreated, 'billing', receipt, {attempts:1}), {code:'HANDLER_FAILED'})
  const before = await worker.status(OrderCreated, 'billing')
  assert.equal(before.position, '0')
  assert.equal(before.latest, '1')
  assert.equal(before.pending, '1')
  log({group:'billing', code:'HANDLER_FAILED', pending:before.pending})
  await close(firstClient)

  stage = 'resume'
  const restarted = postgres(await open(pg, database))
  assert.equal(await restarted.consume(OrderCreated, 'billing', receipt), true)
  assert.equal(await restarted.consume(OrderCreated, 'billing', receipt), false)
  assert.deepEqual(attempts, ['1','1'])
  assert.deepEqual((await ledger.query('select order_id from public.receipts')).rows, [{order_id:101}])
  const after = await restarted.status(OrderCreated, 'billing')
  assert.equal(after.position, '1')
  assert.equal(after.pending, '0')
  log({group:'billing', attempts:attempts.length, receipts:1, pending:after.pending, recovered:true})

  stage = 'listen'
  const audit = postgres(await open(pg, database))
  const controller = new AbortController()
  const seen = []
  const deadline = new AbortController()
  const timeout = sleep(15000, null, {signal:deadline.signal}).then(() => { throw Error('timeout') })
  try {
    const live = audit.listen(OrderCreated, 'audit', async (data, id) => {
      assert.equal(id, String(seen.length + 1))
      assert.deepEqual(data, {id:101 + seen.length, paid:true})
      seen.push(id)
      if (id === '1') await insert(102)
      if (id === '2') controller.abort()
    }, {signal:controller.signal})
    await Promise.race([live, timeout])
  } finally {
    deadline.abort()
    controller.abort()
  }
  assert.deepEqual(seen, ['1','2'])
  const auditStatus = await audit.status(OrderCreated, 'audit')
  const billingStatus = await restarted.status(OrderCreated, 'billing')
  assert.equal(auditStatus.position, '2')
  assert.equal(auditStatus.pending, '0')
  assert.equal(billingStatus.position, '1')
  assert.equal(billingStatus.pending, '1')
  stage = 'finish'
  assert.equal(await restarted.consume(OrderCreated, 'billing', async (data, id) => {
    assert.equal(id, '2')
    assert.deepEqual(data, {id:102, paid:true})
  }), true)
  assert.equal((await restarted.status(OrderCreated, 'billing')).pending, '0')
  assert(!fault)
  log({independent:true, auditEvents:seen.length, billingPending:0, verified:true})
}

try {
  await main()
} catch (error) {
  const code = typeof error?.code === 'string' &&
    /^(?:[A-Z0-9]{5}|ERR_MODULE_NOT_FOUND|ERR_ASSERTION|ECONNREFUSED|ENOTFOUND|EACCES|HANDLER_FAILED)$/.test(error.code)
    ? error.code : 'FAILED'
  log({stage, stopped:stage === 'args' ? 'usage' : code})
  process.exitCode = 1
} finally {
  await Promise.allSettled([...clients].map(close))
}
