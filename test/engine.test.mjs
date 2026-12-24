import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { test } from 'node:test'
import { Log } from '../engine.mjs'

function database(t) {
  const dir = mkdtempSync(join(tmpdir(), 'events-test-'))
  t.after(() => rmSync(dir, { recursive: true, force: true, maxRetries: 3 }))
  return join(dir, 'events.sqlite')
}

function withLog(path, run) {
  const log = new Log(path)
  try {
    run(log)
  } finally {
    log.close()
  }
}

test('empty streams never call a handler or move the cursor', () => {
  withLog(':memory:', log => {
    assert.equal(log.consume('orders', 'billing', assert.fail), false)
    assert.deepEqual(log.status('orders', 'billing'), { cursor: 0, pending: 0 })
  })
})

test('one event per call, ordered by publication, isolated by topic and group', () => {
  withLog(':memory:', log => {
    const order = { items: ['café'], paid: false }
    const first = log.append('orders', order)
    order.items.push('tea')
    const unrelated = log.append('returns', { order: first })
    const last = log.append('orders', order)
    assert.ok(Number.isSafeInteger(first) && first < last)
    assert.deepEqual(log.status('orders', 'billing'), { cursor: 0, pending: 2 })
    const seen = []
    const collect = event => seen.push(event)
    assert.equal(log.consume('orders', 'billing', collect), true)
    assert.deepEqual(seen, [{ id: first, topic: 'orders', payload: { items: ['café'], paid: false } }])
    assert.deepEqual(log.status('orders', 'billing'), { cursor: first, pending: 1 })
    assert.equal(log.consume('orders', 'billing', collect), true)
    assert.deepEqual(seen[1], { id: last, topic: 'orders', payload: order })
    assert.equal(log.consume('orders', 'billing', assert.fail), false)
    assert.deepEqual(log.status('orders', 'billing'), { cursor: last, pending: 0 })
    assert.equal(log.consume('returns', 'billing', collect), true)
    assert.equal(seen[2].id, unrelated)
    assert.equal(log.consume('orders', 'shipping', collect), true)
    assert.deepEqual(seen[3], seen[0])
    assert.deepEqual(log.status('orders', 'shipping'), { cursor: first, pending: 1 })
  })
})

test('exceptions and promises leave a failed event at the head of the stream', () => {
  withLog(':memory:', log => {
    const id = log.append('orders', { total: 100 })
    log.append('orders', { total: 200 })
    const failure = new Error('handler failed')
    assert.throws(() => log.consume('orders', 'billing', event => {
      event.payload.total = 0
      throw failure
    }), failure)
    assert.deepEqual(log.status('orders', 'billing'), { cursor: 0, pending: 2 })
    assert.throws(() => log.consume('orders', 'billing', () => Promise.resolve()))
    assert.deepEqual(log.status('orders', 'billing'), { cursor: 0, pending: 2 })
    assert.equal(log.consume('orders', 'billing', event => {
      assert.equal(event.id, id)
      assert.equal(event.payload.total, 100)
    }), true)
    assert.deepEqual(log.status('orders', 'billing'), { cursor: id, pending: 1 })
  })
})

test('invalid names and lossy JSON fail before persisting anything', () => {
  withLog(':memory:', log => {
    for (const name of [null, 123, '', '  ', 'a\0b', '\ud800']) {
      assert.throws(() => log.append(name, {}), TypeError)
      assert.throws(() => log.status('orders', name), TypeError)
      assert.throws(() => log.consume(name, 'billing', assert.fail), TypeError)
    }
    for (const payload of [undefined, { price: NaN }, [Infinity], { id: 1n }, { x: undefined }]) {
      assert.throws(() => log.append('orders', payload), TypeError)
    }
    assert.throws(() => log.consume('orders', 'billing', null), TypeError)
    assert.deepEqual(log.status('orders', 'billing'), { cursor: 0, pending: 0 })
  })
})

test('a handler cannot reenter, append, or close its own transaction', () => {
  withLog(':memory:', log => {
    const id = log.append('orders', {})
    assert.equal(log.consume('orders', 'billing', () => {
      assert.throws(() => log.consume('orders', 'billing', () => {}))
      assert.throws(() => log.append('orders', {}))
      assert.throws(() => log.close())
    }), true)
    assert.deepEqual(log.status('orders', 'billing'), { cursor: id, pending: 0 })
  })
})

test('a second connection sees new records and picks up the committed group cursor', t => {
  const path = database(t)
  withLog(path, producer => withLog(path, consumer => {
    const first = producer.append('orders', { number: 1 })
    producer.append('orders', { number: 2 })
    assert.equal(consumer.consume('orders', 'billing', event => assert.equal(event.id, first)), true)
    assert.deepEqual(producer.status('orders', 'billing'), { cursor: first, pending: 1 })
    assert.equal(producer.consume('orders', 'billing', event => assert.equal(event.payload.number, 2)), true)
    assert.equal(consumer.consume('orders', 'billing', assert.fail), false)
  }))
})

test('abrupt exit inside a handler replays only the uncommitted event on restart', t => {
  const path = database(t)
  let first, second
  withLog(path, log => {
    first = log.append('orders', { number: 1 })
    second = log.append('orders', { number: 2 })
    assert.equal(log.consume('orders', 'billing', () => {}), true)
  })
  // Synchronous output survives process.exit and proves an external effect can happen twice.
  const child = spawnSync(process.execPath, ['--input-type=module', '-e', `
    import { writeSync } from 'node:fs'
    import { Log } from ${JSON.stringify(new URL('../engine.mjs', import.meta.url).href)}
    const log = new Log(process.argv[1])
    log.consume('orders', 'billing', event => {
      writeSync(1, String(event.id))
      process.exit(73)
    })
  `, path], { encoding: 'utf8', timeout: 10000 })
  assert.ifError(child.error)
  assert.equal(child.status, 73, child.stderr)
  assert.equal(child.stdout, String(second))
  withLog(path, log => {
    assert.deepEqual(log.status('orders', 'billing'), { cursor: first, pending: 1 })
    assert.equal(log.consume('orders', 'billing', event => assert.equal(event.id, second)), true)
    assert.equal(log.consume('orders', 'billing', assert.fail), false)
  })
  withLog(path, log => {
    assert.deepEqual(log.status('orders', 'billing'), { cursor: second, pending: 0 })
    assert.equal(log.consume('orders', 'billing', assert.fail), false)
  })
})
