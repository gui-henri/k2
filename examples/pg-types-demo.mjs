/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD (superuser, or CREATEDB + CREATEROLE with SET on created roles).
node examples/pg-types-demo.mjs --create
Creates a temporary database and three non-superuser roles, verifies bigint and numeric precision/scale, INVALID_NUMERIC rollback, additive evolution and isolated consumption, then cleans up.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'

const log = data => console.log(JSON.stringify(data))
const clients = new Set()
let stage = 'args'
let fault = false

async function open(pg, {database, user, password}) {
  const client = new pg.Client({
    database, user, password, application_name: 'k2_pg_types',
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
  const {event, onInsert, postgres} = await import('../postgres.mts')
  const settledV1 = event('order.settled', 'sales', {
    order_id: 'bigint',
    amount: 'numeric',
    discount: 'numeric',
    paid: 'boolean'
  })
  const settledV2 = event('order.settled', 'sales', {
    order_id: 'bigint',
    amount: 'numeric',
    discount: 'numeric',
    fee: 'numeric',
    paid: 'boolean'
  })
  const sourceV1 = onInsert('settlements', settledV1)
  const sourceV2 = onInsert('settlements', settledV2)

  stage = 'config'
  for (const key of ['PGHOST', 'PGUSER', 'PGDATABASE']) assert(process.env[key])
  stage = 'pg'
  const {default: pg} = await import('pg')

  const id = randomBytes(6).toString('hex')
  const database = 'k2_types_' + id
  const roles = {
    owner: 'k2_town_' + id,
    producer: 'k2_tprd_' + id,
    consumer: 'k2_tcns_' + id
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

    stage = 'schema_checks'
    const ownerConn = await open(pg, {database, user: roles.owner, password: passwords.owner})
    await ownerConn.query(`
      create table public.settlements(
        order_id bigint not null,
        amount numeric(24,6) not null,
        discount decimal(12,3) not null,
        paid boolean not null,
        internal_note text not null
      );
      create table public.bad_int4(order_id integer not null, amount numeric(24,6) not null, discount decimal(12,3) not null, paid boolean not null);
      create table public.bad_float8(order_id bigint not null, amount double precision not null, discount decimal(12,3) not null, paid boolean not null);
      create table public.bad_null_bigint(order_id bigint, amount numeric(24,6) not null, discount decimal(12,3) not null, paid boolean not null);
      create table public.bad_null_numeric(order_id bigint not null, amount numeric(24,6), discount decimal(12,3) not null, paid boolean not null);
      grant usage on schema public to "${roles.producer}";
      grant insert on public.settlements to "${roles.producer}"`)
    const ownerApp = postgres(ownerConn)

    for (const table of ['bad_int4', 'bad_float8', 'bad_null_bigint', 'bad_null_numeric']) {
      const badSource = onInsert(table, settledV1)
      await assert.rejects(ownerApp.apply(badSource), {code: 'INVALID_COLUMNS'})
    }
    await ownerApp.apply(sourceV1)
    await ownerApp.grant(sourceV1, 'billing', roles.consumer)
    log({installed: true, invalidSchemasRejected: 4})

    stage = 'insert_values'
    const producer = await open(pg, {database, user: roles.producer, password: passwords.producer})
    const validRows = [
      ['9007199254740993', '123456789012345678.123450', '-0.001', true],
      ['9223372036854775807', '0.000000', '0.000', true],
      ['-9223372036854775808', '42.500000', '-12.345', false]
    ]
    for (const [orderId, amount, discount, paid] of validRows) {
      await producer.query(
        'insert into public.settlements(order_id, amount, discount, paid, internal_note) values ($1, $2, $3, $4, $5)',
        [orderId, amount, discount, paid, 'synthetic-private']
      )
    }
    log({insertedValidRows: validRows.length})

    stage = 'invalid_numeric_guard'
    for (const col of ['amount', 'discount']) {
      await producer.query('BEGIN')
      const amountVal = col === 'amount' ? 'NaN' : '1.000000'
      const discountVal = col === 'discount' ? 'NaN' : '0.000'
      await producer.query(
        'insert into public.settlements(order_id, amount, discount, paid, internal_note) values ($1, $2::numeric, $3::numeric, true, $4)',
        ['1', amountVal, discountVal, 'synthetic-private']
      )
      await assert.rejects(
        producer.query('COMMIT'),
        err => err?.code === '22P02' && err?.message === 'INVALID_NUMERIC'
      )
      await producer.query('ROLLBACK')

      for (const inf of ['Infinity', '-Infinity']) {
        await producer.query('BEGIN')
        const infAmount = col === 'amount' ? inf : '1.000000'
        const infDiscount = col === 'discount' ? inf : '0.000'
        await assert.rejects(
          producer.query(
            'insert into public.settlements(order_id, amount, discount, paid, internal_note) values ($1, $2::numeric, $3::numeric, true, $4)',
            ['1', infAmount, infDiscount, 'synthetic-private']
          ),
          err => err?.code === '22003'
        )
        await producer.query('ROLLBACK')
      }
    }
    const headAfterBad = await ownerConn.query('select pos::text as pos from "k2_order.settled".head')
    assert.equal(headAfterBad.rows[0].pos, '3')
    const eventsAfterBad = await ownerConn.query('select count(*)::text as cnt from "k2_order.settled".events')
    assert.equal(eventsAfterBad.rows[0].cnt, '3')
    const rowsAfterBad = await ownerConn.query('select count(*)::text as cnt from public.settlements')
    assert.equal(rowsAfterBad.rows[0].cnt, '3')

    // Unconstrained numeric accepts NaN/Infinity/-Infinity at column level; capture() rejects all three with 22P02 / INVALID_NUMERIC.
    await ownerConn.query(`
      create table public.unconstrained_metrics(val numeric not null);
      grant insert on public.unconstrained_metrics to "${roles.producer}"`)
    await ownerApp.apply(onInsert('unconstrained_metrics', event('metrics.raw', 'sales', {val: 'numeric'})))
    for (const badNumeric of ['NaN', 'Infinity', '-Infinity']) {
      await producer.query('BEGIN')
      await producer.query('insert into public.unconstrained_metrics(val) values ($1::numeric)', [badNumeric])
      await assert.rejects(
        producer.query('COMMIT'),
        err => err?.code === '22P02' && err?.message === 'INVALID_NUMERIC'
      )
      await producer.query('ROLLBACK')
    }
    assert.equal((await ownerConn.query('select pos::text as pos from "k2_metrics.raw".head')).rows[0].pos, '0')
    assert.equal((await ownerConn.query('select count(*)::text as cnt from "k2_metrics.raw".events')).rows[0].cnt, '0')
    assert.equal((await ownerConn.query('select count(*)::text as cnt from public.unconstrained_metrics')).rows[0].cnt, '0')
    log({invalidNumericRejected: 9, headUnchanged: '3', eventsUnchanged: '3', tableRowsUnchanged: '3', unconstrainedHeadUnchanged: '0'})

    stage = 'consume_v1'
    const consumerConn = await open(pg, {database, user: roles.consumer, password: passwords.consumer})
    const consumerApp = postgres(consumerConn)
    const seenV1 = []
    for (let i = 0; i < validRows.length; i++) {
      assert.equal(await consumerApp.consume(settledV1, 'billing', (data, eventId) => {
        seenV1.push({eventId, data})
      }), true)
    }
    assert.deepEqual(seenV1, [
      {eventId: '1', data: {order_id: '9007199254740993', amount: '123456789012345678.123450', discount: '-0.001', paid: true}},
      {eventId: '2', data: {order_id: '9223372036854775807', amount: '0.000000', discount: '0.000', paid: true}},
      {eventId: '3', data: {order_id: '-9223372036854775808', amount: '42.500000', discount: '-12.345', paid: false}}
    ])
    log({consumedV1: seenV1.length, exactStrings: true})

    stage = 'evolution'
    await ownerConn.query('alter table public.settlements add column fee numeric(10,2) not null default 0.00')
    await ownerApp.evolve(sourceV2)
    await producer.query(
      'insert into public.settlements(order_id, amount, discount, fee, paid, internal_note) values ($1, $2, $3, $4, true, $5)',
      ['9007199254740994', '100.250000', '0.500', '2.75', 'synthetic-private']
    )
    const seenV2 = []
    assert.equal(await consumerApp.consume(settledV2, 'billing', (data, eventId) => {
      seenV2.push({eventId, data})
    }), true)
    assert.deepEqual(seenV2, [
      {eventId: '4', data: {order_id: '9007199254740994', amount: '100.250000', discount: '0.500', fee: '2.75', paid: true}}
    ])

    // Verify BREAKING_CHANGE (K2005) specifically on column type changes (int4 -> bigint -> numeric -> text).
    const swapTransitions = [
      {from: 'number', to: 'bigint', sqlType: 'bigint'},
      {from: 'bigint', to: 'numeric', sqlType: 'numeric(20,2)'},
      {from: 'numeric', to: 'string', sqlType: 'text'}
    ]
    for (let i = 0; i < swapTransitions.length; i++) {
      const {from, to, sqlType} = swapTransitions[i]
      const topic = 'type.swap_' + i
      const table = 'type_swap_' + i
      await ownerConn.query(`create table public."${table}"(v ${i === 0 ? 'integer' : swapTransitions[i - 1].sqlType} not null)`)
      const current = onInsert(table, event(topic, 'sales', {v: from}))
      await ownerApp.apply(current)
      await ownerConn.query(`alter table public."${table}" alter column v type ${sqlType}`)
      const next = onInsert(table, event(topic, 'sales', {v: to}))
      await assert.rejects(ownerApp.evolve(next), {code: 'BREAKING_CHANGE'})
    }
    assert(!fault)
    log({evolvedV2: true, breakingChangesBlocked: swapTransitions.length, consumedV2: seenV2.length})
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
