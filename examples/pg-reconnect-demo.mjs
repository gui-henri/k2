/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD (superuser, or CREATEDB + CREATEROLE with SET on created roles).
node examples/pg-reconnect-demo.mjs --create
Creates a temporary database and three non-superuser roles, verifies safe listener reconnection across pg_terminate_backend,
idempotent redelivery when dropping before ACK, fail-closed PERMISSION_DENIED and RETENTION_GAP on reconnect, and AbortSignal cleanup.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'
import {setTimeout as sleep} from 'node:timers/promises'

const log = data => console.log(JSON.stringify(data))
const clients = new Set()
let stage = 'args'

async function open(pg, {database, user, password}) {
  const client = new pg.Client({
    database, user, password, application_name: 'k2_pg_reconnect',
    connectionTimeoutMillis: 5000, lock_timeout: 2000, statement_timeout: 5000,
    query_timeout: 7500, idle_in_transaction_session_timeout: 15000
  })
  clients.add(client)
  client.on('error', () => {})
  await client.connect()
  assert.equal((await client.query('select current_database() as db')).rows[0].db, database)
  return client
}

async function close(client) {
  if (!clients.has(client)) return
  clients.delete(client)
  try { await client.end() } catch {}
}

async function waitForLock(ownerConn, pid) {
  for (let attempt = 0; attempt < 120; attempt++) {
    const check = await ownerConn.query(
      `select 1 from pg_catalog.pg_locks
       where locktype = 'advisory' and objsubid = 1 and granted and pid = $1`,
      [pid]
    )
    if (check.rows.length > 0) return true
    await sleep(25)
  }
  return false
}

async function waitForDisconnect(client) {
  await new Promise(resolve => {
    const done = () => {
      clearTimeout(timer)
      client.removeListener('error', done)
      client.removeListener('end', done)
      resolve()
    }
    const timer = setTimeout(done, 500)
    client.on('error', done)
    client.on('end', done)
  })
}

async function backendPid(client) {
  const [row] = (await client.query('select pg_catalog.pg_backend_pid() as pid')).rows
  return row.pid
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
  const database = 'k2_rcn_' + id
  const roles = {
    owner: 'k2_rown_' + id,
    producer: 'k2_rprd_' + id,
    consumer: 'k2_rcon_' + id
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
      create table public.receipts(event_id text primary key, order_id integer not null);
      grant usage on schema public to "${roles.producer}", "${roles.consumer}";
      grant insert on public.orders to "${roles.producer}";
      grant select, insert on public.receipts to "${roles.consumer}"`)
    const ownerApp = postgres(ownerConn)
    await ownerApp.apply(ordersSource)

    const producer = await open(pg, {database, user: roles.producer, password: passwords.producer})
    const insertOrder = n => producer.query('insert into public.orders(id, paid, secret) values ($1, true, $2)', [n, 'synthetic-private'])

    await ownerApp.grant(ordersSource, 'inventory', roles.consumer)
    await ownerApp.grant(ordersSource, 'revoked_grp', roles.consumer)
    await ownerApp.grant(ordersSource, 'gap_grp', roles.consumer)

    const consumerCfg = {database, user: roles.consumer, password: passwords.consumer}

    // 1. Idle listener terminated by pg_terminate_backend; events inserted during outage are delivered in order after reconnect.
    stage = 'idle_disconnect'
    const c1 = await open(pg, consumerCfg)
    const c1Pid = await backendPid(c1)
    let c2Pid = null
    const seen = []
    const reconnects = []
    const stop1 = new AbortController()
    let gotFirstResolve
    const gotFirst = new Promise(resolve => { gotFirstResolve = resolve })

    const listen1 = postgres(c1).listen(OrderCreated, 'inventory', (data, eventId) => {
      seen.push({eventId, orderId: data.id})
      if (eventId === '1') gotFirstResolve()
      if (eventId === '3') stop1.abort()
    }, {
      signal: stop1.signal,
      reconnect: {
        connect: async () => {
          const next = await open(pg, consumerCfg)
          c2Pid = await backendPid(next)
          return next
        },
        maxAttempts: 5,
        initialDelayMs: 50,
        maxDelayMs: 250,
        onReconnect: info => {
          reconnects.push({attempt: info.attempt, delayMs: info.delayMs, reason: info.reason})
        }
      }
    })

    await insertOrder(101)
    await gotFirst
    assert(await waitForLock(ownerConn, c1Pid), 'listener inicial não adquiriu advisory lock')
    await ownerConn.query('select pg_catalog.pg_terminate_backend($1)', [c1Pid])
    await sleep(25)
    await insertOrder(102)
    await insertOrder(103)
    await listen1

    assert.deepEqual(seen, [
      {eventId: '1', orderId: 101},
      {eventId: '2', orderId: 102},
      {eventId: '3', orderId: 103}
    ])
    assert.ok(reconnects.length >= 1)
    assert.notEqual(c2Pid, null)
    assert.notEqual(c2Pid, c1Pid)
    assert.deepEqual(await ownerApp.status(OrderCreated, 'inventory'), {position: '3', latest: '3', pending: '0'})
    log({idleDisconnectRecovered: true, reconnectCount: reconnects.length})

    // 2. Drop after external side effect before ACK: redelivery occurs, unique receipt keeps exactly 1 effect.
    stage = 'ack_drop_idempotency'
    const receiptConn = await open(pg, consumerCfg)
    const d1 = await open(pg, consumerCfg)
    const d1Pid = await backendPid(d1)
    const stop2 = new AbortController()
    const ackDeliveries = []
    let droppedOnce = false

    const listen2 = postgres(d1).listen(OrderCreated, 'inventory', async (data, eventId) => {
      ackDeliveries.push(eventId)
      await receiptConn.query(
        'insert into public.receipts(event_id, order_id) values ($1, $2) on conflict (event_id) do nothing',
        [eventId, data.id]
      )
      if (eventId === '4' && !droppedOnce) {
        droppedOnce = true
        const disconnected = waitForDisconnect(d1)
        await ownerConn.query('select pg_catalog.pg_terminate_backend($1)', [d1Pid])
        await disconnected
        return
      }
      if (eventId === '4' && droppedOnce) stop2.abort()
    }, {
      signal: stop2.signal,
      reconnect: {
        connect: () => open(pg, consumerCfg),
        maxAttempts: 5,
        initialDelayMs: 50,
        maxDelayMs: 250
      }
    })

    await insertOrder(104)
    await listen2
    const receipts = await ownerConn.query('select event_id, order_id from public.receipts order by event_id')
    assert.deepEqual(receipts.rows, [{event_id: '4', order_id: 104}])
    assert.deepEqual(ackDeliveries, ['4', '4'])
    assert.deepEqual(await ownerApp.status(OrderCreated, 'inventory'), {position: '4', latest: '4', pending: '0'})
    log({ackDropIdempotent: true, deliveries: ackDeliveries.length, receipts: receipts.rows.length})

    // 3. Revoked access during outage fails closed with PERMISSION_DENIED after reconnect.
    stage = 'fail_closed_revoke'
    const r1 = await open(pg, consumerCfg)
    const r1Pid = await backendPid(r1)
    const listen3 = postgres(r1).listen(OrderCreated, 'revoked_grp', () => {}, {
      reconnect: {
        connect: () => open(pg, consumerCfg),
        maxAttempts: 5,
        initialDelayMs: 50,
        maxDelayMs: 250
      }
    })
    assert(await waitForLock(ownerConn, r1Pid), 'revoked_grp não adquiriu lock')
    await ownerApp.revoke(ordersSource, 'revoked_grp', roles.consumer)
    await ownerConn.query('select pg_catalog.pg_terminate_backend($1)', [r1Pid])
    await assert.rejects(listen3, {code: 'PERMISSION_DENIED'})
    log({revokeFailedClosed: true})

    // 4. Forced prune creating a retention gap during outage fails closed with RETENTION_GAP after reconnect.
    stage = 'fail_closed_retention_gap'
    const g1 = await open(pg, consumerCfg)
    const g1Pid = await backendPid(g1)
    let gapSeen = false
    let g1Dropped = false
    let prunedDuringOutage = false
    const listen4 = postgres(g1).listen(OrderCreated, 'gap_grp', async () => {
      gapSeen = true
      if (!g1Dropped) {
        g1Dropped = true
        const disconnected = waitForDisconnect(g1)
        await ownerConn.query('select pg_catalog.pg_terminate_backend($1)', [g1Pid])
        await disconnected
      }
    }, {
      reconnect: {
        connect: async () => {
          if (!prunedDuringOutage) {
            prunedDuringOutage = true
            await ownerApp.prune(ordersSource, {force: true, keep: 1})
          }
          return open(pg, consumerCfg)
        },
        maxAttempts: 5,
        initialDelayMs: 50,
        maxDelayMs: 250
      }
    })
    await assert.rejects(listen4, {code: 'RETENTION_GAP', topic: 'order.created', group: 'gap_grp', position: '0', floor: '3'})
    assert.equal(gapSeen, true)
    assert.equal(prunedDuringOutage, true)
    log({retentionGapFailedClosed: true})

    // 5. Clean shutdown via AbortSignal.
    stage = 'abort_clean'
    const a1 = await open(pg, consumerCfg)
    const a1Pid = await backendPid(a1)
    const stop5 = new AbortController()
    const listen5 = postgres(a1).listen(OrderCreated, 'inventory', () => {}, {
      signal: stop5.signal,
      reconnect: {
        connect: () => open(pg, consumerCfg),
        maxAttempts: 5,
        initialDelayMs: 50,
        maxDelayMs: 250
      }
    })
    assert(await waitForLock(ownerConn, a1Pid), 'inventory não adquiriu lock para abort')
    stop5.abort()
    await listen5
    const lockLeft = await ownerConn.query(
      `select 1 from pg_catalog.pg_locks
       where locktype = 'advisory' and objsubid = 1 and granted and pid = $1`,
      [a1Pid]
    )
    assert.equal(lockLeft.rows.length, 0)
    log({abortClean: true})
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
