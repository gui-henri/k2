/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD (superuser, or CREATEDB + CREATEROLE with SET on created roles).
node examples/pg-reset-demo.mjs --create
Creates a temporary database and four non-superuser roles, verifies resetToFloor, audit trail, permission checks, GROUP_BUSY and idempotency, then cleans up.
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
    database, user, password, application_name: 'k2_pg_reset',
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
  const database = 'k2_rst_' + id
  const roles = {
    owner: 'k2_sown_' + id,
    producer: 'k2_sprd_' + id,
    stock: 'k2_sstk_' + id,
    billing: 'k2_sbil_' + id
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

    await ownerApp.grant(ordersSource, 'inventory', roles.stock)
    await ownerApp.grant(ordersSource, 'billing', roles.billing)
    await ownerApp.grant(ordersSource, 'fresh', roles.billing)

    const stockConn = await open(pg, {database, user: roles.stock, password: passwords.stock})
    const stockApp = postgres(stockConn)
    const billConn = await open(pg, {database, user: roles.billing, password: passwords.billing})
    const billApp = postgres(billConn)

    // Advance inventory to 5, billing to 2, and leave fresh with no progress row.
    for (let i = 0; i < 5; i++) assert.equal(await stockApp.consume(OrderCreated, 'inventory', () => {}), true)
    for (let i = 0; i < 2; i++) assert.equal(await billApp.consume(OrderCreated, 'billing', () => {}), true)

    // Force-prune up to 4 (keep: 1), leaving only event 5 retained.
    assert.deepEqual(await ownerApp.prune(ordersSource, {force: true, keep: 1}), {
      deleted: '4', floor: '4', latest: '5', retained: '1'
    })

    stage = 'retention_gap'
    await assert.rejects(billApp.consume(OrderCreated, 'billing', () => assert.fail()), {
      code: 'RETENTION_GAP', topic: 'order.created', group: 'billing', position: '2', floor: '4'
    })
    await assert.rejects(billApp.consume(OrderCreated, 'fresh', () => assert.fail()), {
      code: 'RETENTION_GAP', topic: 'order.created', group: 'fresh', position: '0', floor: '4'
    })
    log({retentionGapConfirmed: true})

    stage = 'permissions'
    await assert.rejects(billApp.resetToFloor(ordersSource, 'billing'), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.apply(ordersSource), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.evolve(ordersSource), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.prune(ordersSource), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.grant(ordersSource, 'extra', roles.billing), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.revoke(ordersSource, 'billing', roles.billing), {code: 'PERMISSION_DENIED'})
    await assert.rejects(billConn.query('select * from "k2_order.created".resets'), {code: '42501'})
    log({nonOwnerDenied: true, resetsAuditPrivate: true})

    stage = 'group_busy'
    const [{pid: stockPid}] = (await stockConn.query('select pg_catalog.pg_backend_pid() as pid')).rows
    const stopStock = new AbortController()
    const stockListen = stockApp.listen(OrderCreated, 'inventory', () => {}, {signal: stopStock.signal})
    let locked = false
    for (let attempt = 0; attempt < 100 && !locked; attempt++) {
      const check = await ownerConn.query(
        `select 1 from pg_catalog.pg_locks
         where locktype = 'advisory' and objsubid = 1 and granted and pid = $1`,
        [stockPid]
      )
      locked = check.rows.length > 0
      if (!locked) await sleep(25)
    }
    assert(locked, 'listener não adquiriu advisory lock a tempo')
    try {
      await assert.rejects(ownerApp.resetToFloor(ordersSource, 'inventory'), {code: 'GROUP_BUSY'})
    } finally {
      stopStock.abort()
      await stockListen.catch(() => {})
    }
    log({groupBusyVerified: true})

    stage = 'reset_and_audit'
    await assert.rejects(ownerApp.resetToFloor(ordersSource, 'bililng'), {code: 'UNKNOWN_GROUP'})
    const ghostCheck = await ownerConn.query(
      "select (select count(*) from \"k2_order.created\".progress where name = 'bililng')::text as p, (select count(*) from \"k2_order.created\".resets where grp = 'bililng')::text as r"
    )
    assert.deepEqual(ghostCheck.rows[0], {p: '0', r: '0'})
    assert.deepEqual(await ownerApp.resetToFloor(ordersSource, 'billing'), {
      group: 'billing', fromPos: '2', toPos: '4', skipped: '2', reset: true
    })
    assert.deepEqual(await ownerApp.resetToFloor(ordersSource, 'fresh'), {
      group: 'fresh', fromPos: '0', toPos: '4', skipped: '4', reset: true
    })

    const audit = await ownerConn.query(
      'select grp, from_pos::text as from_pos, to_pos::text as to_pos, skipped::text as skipped, reset_at, reset_by from "k2_order.created".resets order by id'
    )
    assert.equal(audit.rows.length, 2)
    assert.deepEqual(
      audit.rows.map(r => ({grp: r.grp, from_pos: r.from_pos, to_pos: r.to_pos, skipped: r.skipped, reset_by: r.reset_by})),
      [
        {grp: 'billing', from_pos: '2', to_pos: '4', skipped: '2', reset_by: roles.owner},
        {grp: 'fresh', from_pos: '0', to_pos: '4', skipped: '4', reset_by: roles.owner}
      ]
    )
    assert(audit.rows.every(r => r.reset_at !== null && r.reset_at !== undefined))
    assert(audit.rows.every(r => !('payload' in r)))

    // Idempotent when pos === floor and when pos > floor.
    assert.deepEqual(await ownerApp.resetToFloor(ordersSource, 'billing'), {
      group: 'billing', fromPos: '4', toPos: '4', skipped: '0', reset: false
    })
    assert.deepEqual(await ownerApp.resetToFloor(ordersSource, 'inventory'), {
      group: 'inventory', fromPos: '5', toPos: '5', skipped: '0', reset: false
    })
    const auditCount = await ownerConn.query('select count(*)::text as c from "k2_order.created".resets')
    assert.equal(auditCount.rows[0].c, '2')
    log({resetAndAuditVerified: true, idempotent: true})

    stage = 'resume'
    assert.deepEqual(await billApp.retention(OrderCreated, 'billing'), {
      floor: '4', latest: '5', retained: '1', position: '4', expired: '0'
    })
    assert.deepEqual(await billApp.retention(OrderCreated, 'fresh'), {
      floor: '4', latest: '5', retained: '1', position: '4', expired: '0'
    })

    const billSeen = []
    assert.equal(await billApp.consume(OrderCreated, 'billing', (data, eventId) => { billSeen.push({eventId, data}) }), true)
    assert.deepEqual(billSeen, [{eventId: '5', data: {id: 105, paid: true}}])

    await insertOrder(106)
    const billListenSeen = []
    const stopBill = new AbortController()
    await billApp.listen(OrderCreated, 'billing', (data, eventId) => {
      billListenSeen.push({eventId, data})
      stopBill.abort()
    }, {signal: stopBill.signal})
    assert.deepEqual(billListenSeen, [{eventId: '6', data: {id: 106, paid: true}}])

    const freshSeen = []
    assert.equal(await billApp.consume(OrderCreated, 'fresh', (data, eventId) => { freshSeen.push({eventId, data}) }), true)
    assert.deepEqual(freshSeen, [{eventId: '5', data: {id: 105, paid: true}}])

    assert(!fault)
    log({resumedAtFloorPlusOne: true})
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
