/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD (superuser, or CREATEDB + CREATEROLE with SET on created roles).
node examples/pg-retention-demo.mjs --create
Creates a temporary database and four non-superuser roles, verifies safe prune, forced prune and RETENTION_GAP detection, then cleans up.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {setTimeout as sleep} from 'node:timers/promises'

const log = data => console.log(JSON.stringify(data))
const clients = new Set()
let stage = 'args'
let fault = false

async function open(pg, {database, user, password}) {
  const client = new pg.Client({
    database, user, password, application_name: 'k2_pg_retention',
    connectionTimeoutMillis: 5000, lock_timeout: 2000, statement_timeout: 5000,
    query_timeout: 7500, idle_in_transaction_session_timeout: 15000
  })
  clients.add(client)
  client.on('error', () => { fault = true })
  await client.connect()
  assert.equal((await client.query('select current_database() as db')).rows[0].db, database)
  return client
}

async function close(client) {
  if (!clients.has(client)) return
  clients.delete(client)
  await client.end()
}

async function main() {
  if (process.argv.length !== 3 || process.argv[2] !== '--create') throw Error('usage')
  stage = 'sdk'
  const {onInsert, postgres} = await import('../postgres.mts')
  const {OrderCreated} = await import('./teams/sales-events/dist/index.mjs')
  const ordersSource = onInsert('orders', OrderCreated)

  stage = 'config'
  for (const key of ['PGHOST', 'PGUSER', 'PGDATABASE']) assert(process.env[key])
  stage = 'pg'
  const {default: pg} = await import('pg')

  const id = randomBytes(6).toString('hex')
  const database = 'k2_ret_' + id
  const roles = {
    owner: 'k2_rown_' + id,
    producer: 'k2_rprd_' + id,
    stock: 'k2_rstk_' + id,
    billing: 'k2_rbil_' + id
  }
  const secret = () => randomBytes(18).toString('hex')
  const passwords = Object.fromEntries(Object.keys(roles).map(k => [k, secret()]))

  const adminConfig = {database: process.env.PGDATABASE, user: process.env.PGUSER, password: process.env.PGPASSWORD}
  let createdDb = false
  const createdRoles = []

  try {
    stage = 'provision'
    const admin = await open(pg, adminConfig)
    for (const [key, role] of Object.entries(roles)) {
      await admin.query(`create role "${role}" login nosuperuser nocreatedb nocreaterole nobypassrls password '${passwords[key]}'`)
      createdRoles.push(role)
    }
    await admin.query(`create database "${database}" owner "${roles.owner}" template template0`)
    createdDb = true
    await admin.query(`revoke connect on database "${database}" from public`)
    for (const role of Object.values(roles)) {
      await admin.query(`grant connect on database "${database}" to "${role}"`)
    }
    await close(admin)
    log({database, nonSuperuser: true})

    stage = 'setup'
    const ownerConn = await open(pg, {database, user: roles.owner, password: passwords.owner})
    await ownerConn.query(`
      create table public.orders(id integer primary key, paid boolean not null, secret text not null);
      grant usage on schema public to "${roles.producer}";
      grant insert on public.orders to "${roles.producer}"`)
    const ownerApp = postgres(ownerConn)
    await ownerApp.apply(ordersSource)
    await ownerApp.apply(ordersSource)

    const producer = await open(pg, {database, user: roles.producer, password: passwords.producer})
    const insertOrder = n => producer.query('insert into public.orders(id, paid, secret) values ($1, true, $2)', [n, 'synthetic-private'])
    for (let n = 101; n <= 105; n++) await insertOrder(n)

    // Safe prune with zero registered/authorized consumers must delete nothing.
    assert.deepEqual(await ownerApp.prune(ordersSource), {deleted: '0', floor: '0', latest: '5', retained: '5'})

    await ownerApp.grant(ordersSource, 'inventory', roles.stock)
    await ownerApp.grant(ordersSource, 'billing', roles.billing)
    const stockConn = await open(pg, {database, user: roles.stock, password: passwords.stock})
    const stockApp = postgres(stockConn)
    const billConn = await open(pg, {database, user: roles.billing, password: passwords.billing})
    const billApp = postgres(billConn)

    // Even after inventory drains 1..5, billing (authorized in consumers with no progress row) protects all 5 events.
    for (let i = 0; i < 5; i++) assert.equal(await stockApp.consume(OrderCreated, 'inventory', () => {}), true)
    assert.deepEqual(await ownerApp.prune(ordersSource), {deleted: '0', floor: '0', latest: '5', retained: '5'})
    log({noConsumerProtected: true, unstartedConsumerProtected: true})

    stage = 'safe_prune'
    for (let i = 0; i < 3; i++) assert.equal(await billApp.consume(OrderCreated, 'billing', () => {}), true)
    // keep: 3 with latest 5 caps cutoff at 2 even though min progress is 3.
    assert.deepEqual(await ownerApp.prune(ordersSource, {keep: 3}), {deleted: '2', floor: '2', latest: '5', retained: '3'})
    const afterKeep = await ownerConn.query('select pos::text as pos from "k2_order.created".events order by pos')
    assert.deepEqual(afterKeep.rows.map(r => r.pos), ['3', '4', '5'])

    // Safe prune without keep advances floor to 3 (slowest consumer) and is idempotent.
    assert.deepEqual(await ownerApp.prune(ordersSource), {deleted: '1', floor: '3', latest: '5', retained: '2'})
    assert.deepEqual(await ownerApp.prune(ordersSource), {deleted: '0', floor: '3', latest: '5', retained: '2'})
    assert.deepEqual(await billApp.retention(OrderCreated), {floor: '3', latest: '5', retained: '2'})
    assert.deepEqual(await billApp.retention(OrderCreated, 'billing'), {floor: '3', latest: '5', retained: '2', position: '3', expired: '0'})
    assert.equal(await billApp.consume(OrderCreated, 'billing', (_, eventId) => { assert.equal(eventId, '4') }), true)

    // Consumer cannot prune.
    await assert.rejects(stockApp.prune(ordersSource), e => e?.code === 'PERMISSION_DENIED' || e?.code === 'CONTRACT_MISMATCH')
    log({safePruneVerified: true, idempotent: true})

    stage = 'forced_prune'
    // billing is at 4, inventory is at 5. Insert 6, inventory reads 6, then force-prune everything (keep: 0) leaving events empty.
    await insertOrder(106)
    assert.equal(await stockApp.consume(OrderCreated, 'inventory', (_, eventId) => { assert.equal(eventId, '6') }), true)
    assert.deepEqual(await ownerApp.prune(ordersSource, {force: true, keep: 0}), {deleted: '3', floor: '6', latest: '6', retained: '0'})
    const remaining = await ownerConn.query('select count(*)::text as c from "k2_order.created".events')
    assert.equal(remaining.rows[0].c, '0')

    // billing sees expired: '2' in retention() and fails closed with RETENTION_GAP on consume & listen even when events is empty!
    assert.deepEqual(await billApp.retention(OrderCreated, 'billing'), {floor: '6', latest: '6', retained: '0', position: '4', expired: '2'})
    await assert.rejects(billApp.consume(OrderCreated, 'billing', () => assert.fail()), {
      code: 'RETENTION_GAP', topic: 'order.created', group: 'billing', position: '4', floor: '6'
    })
    await assert.rejects(billApp.listen(OrderCreated, 'billing', () => assert.fail()), {
      code: 'RETENTION_GAP', topic: 'order.created', group: 'billing', position: '4', floor: '6'
    })

    // Caught-up consumer (position === floor === 6) returns false when empty and reads event 7 cleanly.
    assert.equal(await stockApp.consume(OrderCreated, 'inventory', () => assert.fail()), false)
    await insertOrder(107)
    const seen7 = []
    assert.equal(await stockApp.consume(OrderCreated, 'inventory', (data, eventId) => { seen7.push({eventId, data}) }), true)
    assert.deepEqual(seen7, [{eventId: '7', data: {id: 107, paid: true}}])

    // Idle listener wakes promptly (< 2s, faster than 5s polling) via pg_notify when forced prune advances floor past its cursor.
    const {pruneEvents} = await import('../pg-migration.mts')
    const idleDeadline = new AbortController()
    const idleTimeout = sleep(2000, null, {signal: idleDeadline.signal}).then(() => { throw Error('timeout') })
    const idleListen = stockApp.listen(OrderCreated, 'inventory', () => assert.fail())
    await sleep(150)
    await ownerConn.query('begin')
    await ownerConn.query('insert into public.orders(id, paid, secret) values ($1, true, $2)', [108, 'synthetic-private'])
    await ownerConn.query('set constraints "k2_order.created" immediate')
    await ownerConn.query(pruneEvents(ordersSource, {force: true, keep: 0}))
    await ownerConn.query('commit')
    try {
      await assert.rejects(Promise.race([idleListen, idleTimeout]), {
        code: 'RETENTION_GAP', topic: 'order.created', group: 'inventory', position: '7', floor: '8'
      })
    } finally {
      idleDeadline.abort()
      await idleListen.catch(() => {})
    }
    assert(!fault)
    log({forcedPruneEmptyEventsGapDetected: true, caughtUpConsumerContinued: true, idleListenerWokenByForcePrune: true})
  } finally {
    await Promise.allSettled([...clients].map(close))
    if (createdDb || createdRoles.length) {
      const cleanup = await open(pg, adminConfig)
      try {
        if (createdDb) await cleanup.query(`drop database if exists "${database}" with (force)`)
        for (const role of createdRoles) await cleanup.query(`drop role if exists "${role}"`)
      } finally {
        await close(cleanup)
      }
    }
  }
  log({cleaned: true, verified: true})
}

try {
  await main()
} catch (error) {
  const code = typeof error?.code === 'string' &&
    /^(?:[A-Z0-9_]{3,32}|ERR_MODULE_NOT_FOUND|ERR_ASSERTION|ECONNREFUSED|ENOTFOUND|EACCES)$/.test(error.code)
    ? error.code : 'FAILED'
  log({stage, stopped: stage === 'args' ? 'usage' : code})
  process.exitCode = 1
} finally {
  await Promise.allSettled([...clients].map(close))
}
