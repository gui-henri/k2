/*
Node 24 + pg 8. Use PGHOST, PGPORT, PGUSER, PGDATABASE and PGPASSWORD (superuser, or CREATEDB + CREATEROLE with SET on created roles).
node examples/pg-mutations-demo.mjs --create
Creates a temporary database and four non-superuser roles, installs onInsert/onUpdate/onDelete on the same table, verifies tgtype, role isolation, zero-row/rollback silence, exact bigint/numeric NEW/OLD capture without secret, secret-only UPDATE emission, INVALID_NUMERIC (22P02) guards on UPDATE and DELETE, additive evolution, all six cross-operation BREAKING_CHANGE rejections, prune, resetToFloor and revoke, then cleans up.
*/
import assert from 'node:assert/strict'
import {randomBytes} from 'node:crypto'

const log = data => console.log(JSON.stringify(data))
const clients = new Set()
let stage = 'args'
let fault = false

async function open(pg, {database, user, password}) {
  const client = new pg.Client({
    database, user, password, application_name: 'k2_pg_mutations',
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
  const {event, onDelete, onInsert, onUpdate, postgres} = await import('../postgres.mts')

  const orderCreated = event('order.created', 'sales', {
    id: 'number',
    ext_id: 'bigint',
    total: 'numeric',
    paid: 'boolean'
  })
  const orderUpdated = event('order.updated', 'sales', {
    id: 'number',
    ext_id: 'bigint',
    total: 'numeric',
    paid: 'boolean'
  })
  const orderUpdatedV2 = event('order.updated', 'sales', {
    id: 'number',
    ext_id: 'bigint',
    total: 'numeric',
    paid: 'boolean',
    currency: 'string'
  })
  const orderDeleted = event('order.deleted', 'sales', {
    id: 'number',
    ext_id: 'bigint',
    total: 'numeric',
    paid: 'boolean'
  })
  const orderDeletedV2 = event('order.deleted', 'sales', {
    id: 'number',
    ext_id: 'bigint',
    total: 'numeric',
    paid: 'boolean',
    currency: 'string'
  })

  const insertSrc = onInsert('orders', orderCreated)
  const updateSrc = onUpdate('orders', orderUpdated)
  const updateSrcV2 = onUpdate('orders', orderUpdatedV2)
  const deleteSrc = onDelete('orders', orderDeleted)
  const deleteSrcV2 = onDelete('orders', orderDeletedV2)

  stage = 'config'
  for (const key of ['PGHOST', 'PGUSER', 'PGDATABASE']) assert(process.env[key])
  stage = 'pg'
  const {default: pg} = await import('pg')

  const id = randomBytes(6).toString('hex')
  const database = 'k2_mut_' + id
  const roles = {
    owner: 'k2_mown_' + id,
    producer: 'k2_mprd_' + id,
    updater: 'k2_mupd_' + id,
    auditor: 'k2_maud_' + id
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

    stage = 'install'
    const ownerConn = await open(pg, {database, user: roles.owner, password: passwords.owner})
    await ownerConn.query(`
      create table public.orders(
        id integer not null primary key,
        ext_id bigint not null,
        total numeric(14,2) not null,
        paid boolean not null,
        secret text not null
      );
      grant usage on schema public to "${roles.producer}";
      grant select, insert, update, delete on public.orders to "${roles.producer}"`)
    const ownerApp = postgres(ownerConn)

    await ownerApp.apply(insertSrc)
    await ownerApp.apply(updateSrc)
    await ownerApp.apply(deleteSrc)
    // Idempotência na reinstalação.
    await ownerApp.apply(insertSrc)
    await ownerApp.apply(updateSrc)
    await ownerApp.apply(deleteSrc)

    const tgRows = (await ownerConn.query(`
      select tgname, tgtype::int as tgtype
      from pg_trigger
      where tgrelid = 'public.orders'::regclass
        and tgname in ('k2_order.created', 'k2_order.updated', 'k2_order.deleted')
      order by tgname`)).rows
    assert.deepEqual(tgRows, [
      {tgname: 'k2_order.created', tgtype: 5},
      {tgname: 'k2_order.deleted', tgtype: 9},
      {tgname: 'k2_order.updated', tgtype: 17}
    ])

    await ownerApp.grant(updateSrc, 'updater', roles.updater)
    await ownerApp.grant(deleteSrc, 'auditor', roles.auditor)
    log({installed: true, triggers: tgRows})

    stage = 'isolation'
    const producer = await open(pg, {database, user: roles.producer, password: passwords.producer})
    const updater = await open(pg, {database, user: roles.updater, password: passwords.updater})
    const auditor = await open(pg, {database, user: roles.auditor, password: passwords.auditor})

    for (const topic of ['k2_order.created', 'k2_order.updated', 'k2_order.deleted']) {
      await assert.rejects(producer.query(`select * from "${topic}".events`), {code: '42501'})
    }
    for (const [conn, ownTopic, otherTopic] of [
      [updater, 'k2_order.updated', 'k2_order.deleted'],
      [auditor, 'k2_order.deleted', 'k2_order.updated']
    ]) {
      await assert.rejects(conn.query('select * from public.orders'), {code: '42501'})
      await assert.rejects(conn.query(`select * from "${ownTopic}".meta`), {code: '42501'})
      await assert.rejects(conn.query(`select * from "${ownTopic}".resets`), {code: '42501'})
      await assert.rejects(conn.query(`select * from "${otherTopic}".events`), {code: '42501'})
    }
    log({isolated: true})

    stage = 'zero_and_rollback'
    await producer.query('update public.orders set paid = true where id = 9999')
    await producer.query('delete from public.orders where id = 9999')

    await producer.query('BEGIN')
    await producer.query(
      'insert into public.orders(id, ext_id, total, paid, secret) values (1, $1, $2, false, $3)',
      ['9007199254740993', '10.50', 'tok-rolled-back']
    )
    await producer.query('ROLLBACK')

    await producer.query(
      'insert into public.orders(id, ext_id, total, paid, secret) values (1, $1, $2, false, $3)',
      ['9007199254740993', '10.50', 'tok-initial']
    )
    await producer.query('BEGIN')
    await producer.query('update public.orders set total = $1, paid = true where id = 1', ['99.99'])
    await producer.query('ROLLBACK')

    await producer.query('BEGIN')
    await producer.query('delete from public.orders where id = 1')
    await producer.query('ROLLBACK')

    assert.equal((await ownerConn.query('select pos::text as pos from "k2_order.created".head')).rows[0].pos, '1')
    assert.equal((await ownerConn.query('select pos::text as pos from "k2_order.updated".head')).rows[0].pos, '0')
    assert.equal((await ownerConn.query('select pos::text as pos from "k2_order.deleted".head')).rows[0].pos, '0')
    log({zeroRowAndRollbackSilent: true})

    stage = 'mutations'
    await producer.query('update public.orders set total = $1, paid = true, secret = $2 where id = 1', ['123.45', 'tok-updated'])
    // UPDATE alterando apenas coluna privada fora da projeção deve emitir evento (sem UPDATE OF) e ocultar secret.
    await producer.query('update public.orders set secret = $1 where id = 1', ['tok-secret-only'])
    await producer.query('delete from public.orders where id = 1')

    const updaterApp = postgres(updater)
    const auditorApp = postgres(auditor)

    const updatedSeen = []
    for (let i = 0; i < 2; i++) {
      assert.equal(await updaterApp.consume(orderUpdated, 'updater', (data, eventId) => {
        assert.equal('secret' in data, false)
        updatedSeen.push({eventId, data})
      }), true)
    }
    assert.deepEqual(updatedSeen, [
      {eventId: '1', data: {id: 1, ext_id: '9007199254740993', total: '123.45', paid: true}},
      {eventId: '2', data: {id: 1, ext_id: '9007199254740993', total: '123.45', paid: true}}
    ])

    const deletedSeen = []
    assert.equal(await auditorApp.consume(orderDeleted, 'auditor', (data, eventId) => {
      assert.equal('secret' in data, false)
      deletedSeen.push({eventId, data})
    }), true)
    assert.deepEqual(deletedSeen, [
      {eventId: '1', data: {id: 1, ext_id: '9007199254740993', total: '123.45', paid: true}}
    ])
    log({insertUpdateDeleteVerified: true, secretOnlyUpdateEmitted: true, secretHidden: true})

    stage = 'invalid_numeric_guard'
    await ownerConn.query(`
      create table public.unconstrained_mut(
        id integer not null primary key,
        val numeric not null
      );
      insert into public.unconstrained_mut(id, val) values
        (1, 'NaN'::numeric),
        (2, 'Infinity'::numeric),
        (3, '-Infinity'::numeric),
        (4, '1.25'::numeric);
      grant select, insert, update, delete on public.unconstrained_mut to "${roles.producer}"`)
    const mutUpdDef = event('mut.upd', 'sales', {id: 'number', val: 'numeric'})
    const mutDelDef = event('mut.del', 'sales', {id: 'number', val: 'numeric'})
    await ownerApp.apply(onUpdate('unconstrained_mut', mutUpdDef))
    await ownerApp.apply(onDelete('unconstrained_mut', mutDelDef))

    // Guarda INVALID_NUMERIC (22P02) em UPDATE (NEW).
    for (const badNumeric of ['NaN', 'Infinity', '-Infinity']) {
      await producer.query('BEGIN')
      await producer.query('update public.unconstrained_mut set val = $1::numeric where id = 4', [badNumeric])
      await assert.rejects(
        producer.query('COMMIT'),
        err => err?.code === '22P02' && err?.message === 'INVALID_NUMERIC'
      )
      await producer.query('ROLLBACK')
    }
    // Guarda INVALID_NUMERIC (22P02) em DELETE (OLD) com linhas pré-existentes.
    for (const badId of [1, 2, 3]) {
      await producer.query('BEGIN')
      await producer.query('delete from public.unconstrained_mut where id = $1', [badId])
      await assert.rejects(
        producer.query('COMMIT'),
        err => err?.code === '22P02' && err?.message === 'INVALID_NUMERIC'
      )
      await producer.query('ROLLBACK')
    }
    assert.equal((await ownerConn.query('select pos::text as pos from "k2_mut.upd".head')).rows[0].pos, '0')
    assert.equal((await ownerConn.query('select count(*)::text as cnt from "k2_mut.upd".events')).rows[0].cnt, '0')
    assert.equal((await ownerConn.query('select pos::text as pos from "k2_mut.del".head')).rows[0].pos, '0')
    assert.equal((await ownerConn.query('select count(*)::text as cnt from "k2_mut.del".events')).rows[0].cnt, '0')
    assert.equal((await ownerConn.query('select count(*)::text as cnt from public.unconstrained_mut')).rows[0].cnt, '4')
    assert.equal((await ownerConn.query('select val::text as val from public.unconstrained_mut where id = 4')).rows[0].val, '1.25')
    log({invalidNumericRejectedUpdate: 3, invalidNumericRejectedDelete: 3})

    stage = 'evolution'
    // Todas as 6 direções cruzadas entre insert, update e delete devem falhar com BREAKING_CHANGE (K2005).
    const crossDirections = [
      onUpdate('orders', orderCreated),
      onDelete('orders', orderCreated),
      onInsert('orders', orderUpdated),
      onDelete('orders', orderUpdated),
      onInsert('orders', orderDeleted),
      onUpdate('orders', orderDeleted)
    ]
    for (const cross of crossDirections) {
      await assert.rejects(ownerApp.evolve(cross), {code: 'BREAKING_CHANGE'})
    }

    // Evolução aditiva em onUpdate e onDelete.
    await ownerConn.query("alter table public.orders add column currency text not null default 'BRL'")
    await ownerApp.evolve(updateSrcV2)
    await ownerApp.evolve(deleteSrcV2)

    await producer.query(
      'insert into public.orders(id, ext_id, total, paid, secret, currency) values (2, $1, $2, false, $3, $4)',
      ['9007199254740994', '250.00', 'tok-v2', 'USD']
    )
    await producer.query('update public.orders set total = $1, paid = true where id = 2', ['275.50'])
    await producer.query('delete from public.orders where id = 2')

    const updatedV2Seen = []
    assert.equal(await updaterApp.consume(orderUpdatedV2, 'updater', (data, eventId) => {
      assert.equal('secret' in data, false)
      updatedV2Seen.push({eventId, data})
    }), true)
    assert.deepEqual(updatedV2Seen, [
      {eventId: '3', data: {id: 2, ext_id: '9007199254740994', total: '275.50', paid: true, currency: 'USD'}}
    ])

    const deletedV2Seen = []
    assert.equal(await auditorApp.consume(orderDeletedV2, 'auditor', (data, eventId) => {
      assert.equal('secret' in data, false)
      deletedV2Seen.push({eventId, data})
    }), true)
    assert.deepEqual(deletedV2Seen, [
      {eventId: '2', data: {id: 2, ext_id: '9007199254740994', total: '275.50', paid: true, currency: 'USD'}}
    ])
    log({evolvedAdditive: true, crossOperationBlocked: crossDirections.length})

    stage = 'prune_and_reset'
    await producer.query(
      'insert into public.orders(id, ext_id, total, paid, secret, currency) values (3, $1, $2, false, $3, $4)',
      ['9007199254740995', '50.00', 'tok-p1', 'BRL']
    )
    await producer.query('update public.orders set total = $1 where id = 3', ['60.00'])
    await producer.query('update public.orders set total = $1 where id = 3', ['70.00'])

    const safePrune = await ownerApp.prune(updateSrcV2)
    assert.equal(safePrune.floor, '3')
    assert.equal(safePrune.latest, '5')

    const forcedPrune = await ownerApp.prune(updateSrcV2, {force: true, keep: 0})
    assert.equal(forcedPrune.floor, '5')
    await assert.rejects(updaterApp.consume(orderUpdatedV2, 'updater', () => {}), {code: 'RETENTION_GAP', position: '3', floor: '5'})

    const reset = await ownerApp.resetToFloor(updateSrcV2, 'updater')
    assert.deepEqual(reset, {group: 'updater', fromPos: '3', toPos: '5', skipped: '2', reset: true})

    const auditRows = (await ownerConn.query('select grp, from_pos::text as from_pos, to_pos::text as to_pos, skipped::text as skipped from "k2_order.updated".resets')).rows
    assert.deepEqual(auditRows, [{grp: 'updater', from_pos: '3', to_pos: '5', skipped: '2'}])
    log({safePrunedFloor: safePrune.floor, forcedPrunedFloor: forcedPrune.floor, resetSkipped: reset.skipped})

    stage = 'revoke'
    await ownerApp.revoke(deleteSrcV2, 'auditor', roles.auditor)
    await assert.rejects(auditor.query('select * from "k2_order.deleted".events'), {code: '42501'})
    await assert.rejects(auditorApp.status(orderDeletedV2, 'auditor'), {code: 'PERMISSION_DENIED'})
    assert(!fault)
    log({revoked: true})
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
