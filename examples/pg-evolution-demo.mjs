/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD (superuser, or CREATEDB + CREATEROLE with SET on created roles).
node examples/pg-evolution-demo.mjs --create
Creates a temporary database and four non-superuser roles, verifies additive evolution, breaking guards and mixed v1/v2 consumption, then cleans up.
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
    database, user, password, application_name: 'k2_pg_evolution',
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
  const {checkEvolution, event, onInsert, postgres} = await import('../postgres.mts')
  const {OrderCreated} = await import('./teams/sales-events/dist/index.mjs')
  const OrderCreatedV2 = event('order.created', 'sales', {id: 'number', paid: 'boolean', currency: 'string'})
  const sourceV1 = onInsert('orders', OrderCreated)
  const sourceV2 = onInsert('orders', OrderCreatedV2)

  // Offline compatibility check before touching the database.
  const plan = checkEvolution(OrderCreated, OrderCreatedV2, [
    {team: 'inventory', contract: OrderCreated},
    {team: 'billing', contract: OrderCreatedV2}
  ])
  assert.equal(plan.compatible, true)
  assert.equal(plan.issues.length, 1)
  assert.equal(plan.issues[0].code, 'DEPLOY_ORDER')
  assert.equal(plan.issues[0].team, 'billing')

  const breakingCheck = checkEvolution(OrderCreatedV2, OrderCreated, [{team: 'billing', contract: OrderCreatedV2}])
  assert.equal(breakingCheck.compatible, false)
  assert(breakingCheck.issues.some(i => i.code === 'FIELD_REMOVED' && i.field === 'currency'))

  stage = 'config'
  for (const key of ['PGHOST', 'PGUSER', 'PGDATABASE']) assert(process.env[key])
  stage = 'pg'
  const {default: pg} = await import('pg')

  const id = randomBytes(6).toString('hex')
  const database = 'k2_evo_' + id
  const roles = {
    owner: 'k2_eown_' + id,
    producer: 'k2_eprd_' + id,
    stock: 'k2_estk_' + id,
    billing: 'k2_ebil_' + id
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
    log({database, offlineChecked: true, nonSuperuser: true})

    stage = 'v1_setup'
    const ownerConn = await open(pg, {database, user: roles.owner, password: passwords.owner})
    await ownerConn.query(`
      create table public.orders(id integer primary key, paid boolean not null, secret text not null);
      create table public.other_orders(id integer primary key, paid boolean not null, currency text not null);
      grant usage on schema public to "${roles.producer}";
      grant insert on public.orders to "${roles.producer}"`)
    const ownerApp = postgres(ownerConn)
    await ownerApp.apply(sourceV1)
    await ownerApp.grant(sourceV1, 'inventory', roles.stock)
    await ownerApp.grant(sourceV1, 'billing', roles.billing)

    const producer = await open(pg, {database, user: roles.producer, password: passwords.producer})
    await producer.query('insert into public.orders(id, paid, secret) values ($1, true, $2)', [101, 'synthetic-private'])

    const stockConn = await open(pg, {database, user: roles.stock, password: passwords.stock})
    const stockApp = postgres(stockConn)
    const billConn = await open(pg, {database, user: roles.billing, password: passwords.billing})
    const billApp = postgres(billConn)

    // Consumer v2 cannot start before producer evolves.
    await assert.rejects(billApp.status(OrderCreatedV2, 'billing'), {code: 'CONTRACT_MISMATCH'})
    await assert.rejects(billApp.consume(OrderCreatedV2, 'billing', () => assert.fail()), {code: 'CONTRACT_MISMATCH'})
    log({v1Installed: true, earlyV2Blocked: true})

    stage = 'breaking_guards'
    await ownerConn.query(`alter table public.orders add column currency text not null default 'BRL'`)
    // apply() never silently evolves an installed topic.
    await assert.rejects(ownerApp.apply(sourceV2), {code: 'CONTRACT_MISMATCH'})
    // Removing a field, changing owner, or switching physical table are rejected with BREAKING_CHANGE (K2005).
    const removedField = onInsert('orders', event('order.created', 'sales', {id: 'number'}))
    const changedOwner = onInsert('orders', event('order.created', 'finance', {id: 'number', paid: 'boolean', currency: 'string'}))
    const changedTable = onInsert('other_orders', OrderCreatedV2)
    await assert.rejects(ownerApp.evolve(removedField), {code: 'BREAKING_CHANGE'})
    await assert.rejects(ownerApp.evolve(changedOwner), {code: 'BREAKING_CHANGE'})
    await assert.rejects(ownerApp.evolve(changedTable), {code: 'BREAKING_CHANGE'})
    // Non-owner consumer cannot evolve the topic.
    await assert.rejects(stockApp.evolve(sourceV2), e => e?.code === 'PERMISSION_DENIED' || e?.code === 'CONTRACT_MISMATCH')
    log({breakingBlocked: true, applyRemainsStrict: true})

    stage = 'evolve_v2'
    // Start v1 listener BEFORE evolution to prove zero-downtime live evolution without reconnecting.
    const v1Seen = []
    const stopV1 = new AbortController()
    const deadlineV1 = new AbortController()
    const timeoutV1 = sleep(15000, null, {signal: deadlineV1.signal}).then(() => { throw Error('timeout') })
    let v1Ready
    const sawEvent1 = new Promise(resolve => { v1Ready = resolve })
    const liveV1 = stockApp.listen(OrderCreated, 'inventory', async (data, eventId) => {
      assert.deepEqual(Object.keys(data).sort(), ['id', 'paid'])
      v1Seen.push({eventId, data})
      if (eventId === '1') v1Ready()
      if (eventId === '3') stopV1.abort()
    }, {signal: stopV1.signal})
    try {
      await Promise.race([sawEvent1, liveV1, timeoutV1])
      await ownerApp.evolve(sourceV2)
      await ownerApp.evolve(sourceV2)
      // Producer still has zero privileges on the k2 schema after CREATE OR REPLACE FUNCTION capture().
      await producer.query('insert into public.orders(id, paid, currency, secret) values ($1, true, $2, $3)', [102, 'USD', 'synthetic-private'])
      await producer.query('insert into public.orders(id, paid, currency, secret) values ($1, true, $2, $3)', [103, 'EUR', 'synthetic-private'])
      await assert.rejects(producer.query('select * from "k2_order.created".events'), e => e?.code === '42501')
      await Promise.race([liveV1, timeoutV1])
    } finally {
      deadlineV1.abort()
      stopV1.abort()
      await liveV1.catch(() => {})
    }
    log({evolvedV2: true, idempotent: true, zeroDowntimeV1Listener: true, producerStillIsolated: true})

    stage = 'consume_mixed'
    assert.deepEqual(v1Seen, [
      {eventId: '1', data: {id: 101, paid: true}},
      {eventId: '2', data: {id: 102, paid: true}},
      {eventId: '3', data: {id: 103, paid: true}}
    ])

    // v2 consumer fails closed on legacy event 1 (missing currency), then reads v2 events 2 and 3 after draining event 1 with v1.
    await assert.rejects(billApp.consume(OrderCreatedV2, 'billing', () => assert.fail()), {code: 'INVALID_PAYLOAD', eventId: '1'})
    assert.equal((await billApp.status(OrderCreatedV2, 'billing')).position, '0')
    assert.equal(await billApp.consume(OrderCreated, 'billing', (data, eventId) => {
      assert.equal(eventId, '1')
      assert.deepEqual(data, {id: 101, paid: true})
    }), true)

    const v2Seen = []
    assert.equal(await billApp.consume(OrderCreatedV2, 'billing', (data, eventId) => {
      v2Seen.push({eventId, data})
    }), true)
    assert.equal(await billApp.consume(OrderCreatedV2, 'billing', (data, eventId) => {
      v2Seen.push({eventId, data})
    }), true)
    assert.deepEqual(v2Seen, [
      {eventId: '2', data: {id: 102, paid: true, currency: 'USD'}},
      {eventId: '3', data: {id: 103, paid: true, currency: 'EUR'}}
    ])
    assert(!fault)
    log({v1ProjectedEvents: v1Seen.length, v2BlockedOnLegacy: true, v2Events: v2Seen.length})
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
