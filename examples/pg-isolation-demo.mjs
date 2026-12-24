/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD (superuser, or CREATEDB + CREATEROLE with SET on created roles).
node examples/pg-isolation-demo.mjs --create
Creates a temporary database and four non-superuser roles, verifies isolation and cleans up on exit.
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
    database, user, password, application_name: 'k2_pg_isolation',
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

async function deny(promise, code = '42501') {
  await assert.rejects(promise, e => e?.code === code)
}

async function main() {
  if (process.argv.length !== 3 || process.argv[2] !== '--create') throw Error('usage')
  stage = 'sdk'
  const {event, onInsert, postgres} = await import('../postgres.mts')
  const {OrderCreated} = await import('./teams/sales-events/dist/index.mjs')
  const PaymentSettled = event('payment.settled', 'finance', {id: 'number', paid: 'boolean'})
  const ordersSource = onInsert('orders', OrderCreated)
  const paymentsSource = onInsert('payments', PaymentSettled)

  stage = 'config'
  for (const key of ['PGHOST', 'PGUSER', 'PGDATABASE']) assert(process.env[key])
  stage = 'pg'
  const {default: pg} = await import('pg')

  const id = randomBytes(6).toString('hex')
  const database = 'k2_iso_' + id
  const roles = {
    owner: 'k2_own_' + id,
    producer: 'k2_prd_' + id,
    stock: 'k2_stk_' + id,
    billing: 'k2_bil_' + id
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
    // PostgreSQL 16+ NOINHERIT membership must never grant RLS access to another group's cursor.
    await admin.query(`grant "${roles.billing}" to "${roles.stock}" with inherit false, set false`)
    await close(admin)
    log({database, roles: Object.keys(roles).length, nonSuperuser: true})

    stage = 'setup'
    const ownerConn = await open(pg, {database, user: roles.owner, password: passwords.owner})
    await ownerConn.query(`
      create table public.orders(id integer primary key, paid boolean not null, secret text not null);
      create table public.payments(id integer primary key, paid boolean not null, secret text not null);
      grant usage on schema public to "${roles.producer}";
      grant insert on public.orders, public.payments to "${roles.producer}"`)
    const ownerApp = postgres(ownerConn)
    await ownerApp.apply(ordersSource)
    await ownerApp.apply(ordersSource)
    await ownerApp.apply(paymentsSource)

    // Unknown role and schema owner itself rejected before any privilege change.
    await assert.rejects(ownerApp.grant(ordersSource, 'inventory', 'missing_' + id), {code: 'INVALID_ROLE'})
    await assert.rejects(ownerApp.grant(ordersSource, 'inventory', roles.owner), {code: 'INVALID_ROLE'})
    await assert.rejects(ownerApp.revoke(ordersSource, 'inventory', roles.owner), {code: 'INVALID_ROLE'})
    await ownerApp.grant(ordersSource, 'inventory', roles.stock)
    await ownerApp.grant(ordersSource, 'inventory', roles.stock)
    await ownerApp.grant(ordersSource, 'inventory.shadow', roles.stock)
    await ownerApp.grant(ordersSource, 'inventory.idle', roles.stock)
    await ownerApp.grant(ordersSource, 'billing', roles.billing)
    await ownerApp.grant(paymentsSource, 'billing', roles.billing)
    log({installed: true, granted: true, ownerSelfRevokeBlocked: true})

    stage = 'producer'
    const producer = await open(pg, {database, user: roles.producer, password: passwords.producer})
    const insertOrder = n => producer.query('insert into public.orders values ($1, true, $2)', [n, 'synthetic-private'])
    const insertPayment = n => producer.query('insert into public.payments values ($1, true, $2)', [n, 'synthetic-private'])
    await producer.query('begin')
    await insertOrder(999)
    await producer.query('rollback')
    await insertOrder(101)
    await insertOrder(102)
    await insertPayment(501)
    // Producer has zero direct access to the event schema.
    await deny(producer.query('select * from "k2_order.created".events'))
    await deny(producer.query(`insert into "k2_order.created".events values (999, '{}'::jsonb)`))
    log({producerIsolated: true, rollbackPreserved: true})

    stage = 'negative_sql'
    const stockConn = await open(pg, {database, user: roles.stock, password: passwords.stock})
    const stockApp = postgres(stockConn)
    const billConn = await open(pg, {database, user: roles.billing, password: passwords.billing})
    const billApp = postgres(billConn)

    // Consumer cannot read business tables, raw meta, or other topics.
    await deny(stockConn.query('select * from public.orders'))
    await deny(stockConn.query('select * from public.payments'))
    await deny(stockConn.query('select * from "k2_order.created".meta'))
    await deny(stockConn.query('select * from "k2_payment.settled".events'))
    await deny(stockConn.query(`insert into "k2_order.created".events values (999, '{}'::jsonb)`))
    await deny(stockConn.query('update "k2_order.created".head set pos = 999'))
    const contractRow = await stockConn.query('select contract from "k2_order.created".contract')
    assert.equal(contractRow.rows.length, 1)
    assert(!JSON.stringify(contractRow.rows[0].contract).includes('orders'))

    // SDK rejects unauthorized group and topic before lock or fake status.
    await assert.rejects(stockApp.status(OrderCreated, 'billing'), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.consume(OrderCreated, 'billing', () => {}), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.status(PaymentSettled, 'inventory'), {code: 'PERMISSION_DENIED'})
    await assert.rejects(stockApp.consume(PaymentSettled, 'inventory', () => {}), {code: 'PERMISSION_DENIED'})
    log({businessTablesDenied: true, rawMetaDenied: true, otherTopicDenied: true})

    stage = 'consume_isolated'
    const stockIds = []
    assert.equal(await stockApp.consume(OrderCreated, 'inventory', (data, eventId) => {
      assert.deepEqual(data, {id: 101, paid: true})
      stockIds.push(eventId)
    }), true)
    assert.equal(await stockApp.consume(OrderCreated, 'inventory', (data, eventId) => {
      assert.deepEqual(data, {id: 102, paid: true})
      stockIds.push(eventId)
    }), true)
    assert.deepEqual(stockIds, ['1', '2'])

    assert.equal(await billApp.consume(OrderCreated, 'billing', (data, eventId) => {
      assert.deepEqual(data, {id: 101, paid: true})
      assert.equal(eventId, '1')
    }), true)
    assert.equal(await billApp.consume(PaymentSettled, 'billing', (data, eventId) => {
      assert.deepEqual(data, {id: 501, paid: true})
      assert.equal(eventId, '1')
    }), true)

    // RLS hides other groups in both progress and consumers, and blocks cross-group writes and deletes.
    const visibleProgress = await stockConn.query('select name from "k2_order.created".progress order by name')
    assert.deepEqual(visibleProgress.rows, [{name: 'inventory'}])
    const visibleConsumers = await stockConn.query('select group_name, role_name from "k2_order.created".consumers order by group_name')
    assert.deepEqual(visibleConsumers.rows, [
      {group_name: 'inventory', role_name: roles.stock},
      {group_name: 'inventory.idle', role_name: roles.stock},
      {group_name: 'inventory.shadow', role_name: roles.stock}
    ])
    await deny(stockConn.query(`insert into "k2_order.created".progress(name, pos) values ('billing', 99)`))
    const crossUpdate = await stockConn.query(`update "k2_order.created".progress set pos = 99 where name = 'billing'`)
    assert.equal(crossUpdate.rowCount, 0)
    await deny(stockConn.query(`delete from "k2_order.created".progress where name = 'inventory'`))
    assert.equal((await billApp.status(OrderCreated, 'billing')).position, '1')
    log({crossGroupDenied: true, noInheritBlocked: true, rlsVerified: true})

    stage = 'revoke'
    // 1. Live revoke of one group while sibling group remains: RLS blocks ACK (0 rows) -> CURSOR_CONFLICT.
    assert.equal(await stockApp.consume(OrderCreated, 'inventory.shadow', (_, id) => { assert.equal(id, '1') }), true)
    const stopShadow = new AbortController()
    const shadowTask = stockApp.listen(OrderCreated, 'inventory.shadow', async (_, eventId) => {
      assert.equal(eventId, '2')
      await ownerApp.revoke(ordersSource, 'inventory.shadow', roles.stock)
      stopShadow.abort()
    }, {signal: stopShadow.signal})
    await assert.rejects(shadowTask, {code: 'CURSOR_CONFLICT'})
    assert.equal((await ownerApp.status(OrderCreated, 'inventory.shadow')).position, '1')
    await assert.rejects(stockApp.status(OrderCreated, 'inventory.shadow'), {code: 'PERMISSION_DENIED'})
    assert.equal((await stockApp.status(OrderCreated, 'inventory')).position, '2')

    // 2. Partial revoke while another group's listener is idle: wakes on event 3 and fails PERMISSION_DENIED before handler.
    assert.equal(await stockApp.consume(OrderCreated, 'inventory.idle', () => {}), true)
    assert.equal(await stockApp.consume(OrderCreated, 'inventory.idle', () => {}), true)
    let idleHandlerCalls = 0
    const idleDeadline = new AbortController()
    const idleTimeout = sleep(15000, null, {signal: idleDeadline.signal}).then(() => { throw Error('timeout') })
    const idleTask = stockApp.listen(OrderCreated, 'inventory.idle', () => { idleHandlerCalls++ })
    await sleep(150)
    await ownerApp.revoke(ordersSource, 'inventory.idle', roles.stock)
    await insertOrder(103)
    try {
      await assert.rejects(Promise.race([idleTask, idleTimeout]), {code: 'PERMISSION_DENIED'})
    } finally {
      idleDeadline.abort()
    }
    assert.equal(idleHandlerCalls, 0)
    assert.equal((await ownerApp.status(OrderCreated, 'inventory.idle')).position, '2')

    // 3. Live revoke of the last group during listen: schema/table REVOKE blocks ACK (42501) -> PERMISSION_DENIED.
    const stop = new AbortController()
    const deadline = new AbortController()
    const timeout = sleep(15000, null, {signal: deadline.signal}).then(() => { throw Error('timeout') })
    const liveTask = stockApp.listen(OrderCreated, 'inventory', async (data, eventId) => {
      assert.equal(eventId, '3')
      assert.deepEqual(data, {id: 103, paid: true})
      await ownerApp.revoke(ordersSource, 'inventory', roles.stock)
      stop.abort()
    }, {signal: stop.signal})
    try {
      await assert.rejects(Promise.race([liveTask, timeout]), {code: 'PERMISSION_DENIED'})
    } finally {
      deadline.abort()
      stop.abort()
    }
    assert.equal((await ownerApp.status(OrderCreated, 'inventory')).position, '2')

    // After last group is revoked, schema usage itself is revoked.
    await assert.rejects(stockApp.status(OrderCreated, 'inventory'), {code: 'PERMISSION_DENIED'})
    await deny(stockConn.query('select * from "k2_order.created".events'))
    assert(!fault)
    log({partialRevokeBlockedAckByRls: true, idlePartialRevokeBlockedBeforeHandler: true, siblingPreserved: true, fullRevokeBlockedAckByAcl: true, fullRevokeClearedSchema: true})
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
