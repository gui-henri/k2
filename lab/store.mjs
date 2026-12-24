import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Log } from '../engine.mjs';

const topic = 'pedido.pago.v1';
const group = 'financeiro';
const remaining = 'seq > COALESCE((SELECT cursor FROM readers WHERE name = ?), 0)';

// Um diretório por cenário. Um produtor e um dispatcher, sem concorrência.
export class Store {
  #db;
  #log;
  #outbox;
  #reader;
  #limit;

  constructor(dir, strategy, limit = 3, reader = group) {
    if (!['direct', 'outbox', 'log', 'journal'].includes(strategy)) throw TypeError('INVALID_STRATEGY');
    if (!Number.isSafeInteger(limit) || limit < 1) throw TypeError('INVALID_LIMIT');
    if (strategy === 'journal') {
      if (typeof reader !== 'string' || !reader.trim() || reader.includes('\0') || !reader.isWellFormed()) {
        throw TypeError('INVALID_GROUP');
      }
      this.#reader = reader;
    } else if (arguments.length > 3) throw TypeError('GROUP_UNSUPPORTED');
    this.#limit = limit;
    this.#outbox = strategy === 'outbox' || strategy === 'journal';
    this.#db = new DatabaseSync(join(dir, strategy + '.sqlite'));
    try {
      this.#db.exec(`
        CREATE TABLE IF NOT EXISTS orders (
          seq INTEGER PRIMARY KEY, id INTEGER NOT NULL UNIQUE, centavos INTEGER NOT NULL
        ) STRICT;
      `);
      if (this.#outbox) this.#db.exec(`
        CREATE TABLE IF NOT EXISTS outbox (
          seq INTEGER PRIMARY KEY, id INTEGER NOT NULL UNIQUE REFERENCES orders(id),
          centavos INTEGER NOT NULL
        ) STRICT;
      `);
      if (this.#reader) this.#db.exec(`
        CREATE TABLE IF NOT EXISTS readers (name TEXT PRIMARY KEY, cursor INTEGER NOT NULL) STRICT;
      `);
      if (strategy === 'log') this.#log = new Log(join(dir, 'events.sqlite'));
    } catch (error) {
      this.#db.close();
      throw error;
    }
  }

  #pending(reader = group) {
    if (this.#reader) return this.#db.prepare('SELECT count(*) AS n FROM outbox WHERE ' + remaining).get(reader).n;
    if (this.#log) return this.#log.status(topic, group).pending;
    if (this.#outbox) return this.#db.prepare('SELECT count(*) AS n FROM outbox').get().n;
    return 0;
  }

  submit(id, hook = () => {}) {
    if (!Number.isSafeInteger(id) || id <= 0 || typeof hook !== 'function') throw TypeError('INVALID_SUBMIT');
    const db = this.#db;
    const centavos = 4200;
    // Journal só limita o atraso de financeiro. Histórico e atraso dos demais grupos podem crescer sem limite.
    if (this.#pending() >= this.#limit) return false;
    // Sem outbox, o INSERT é confirmado antes de o hook poder interromper o processo.
    if (this.#outbox) db.exec('BEGIN IMMEDIATE');
    try {
      db.prepare('INSERT INTO orders(id, centavos) VALUES (?, ?)').run(id, centavos);
      hook('between');
      if (this.#outbox) {
        db.prepare('INSERT INTO outbox(id, centavos) VALUES (?, ?)').run(id, centavos);
        db.exec('COMMIT');
      }
      this.#log?.append(topic, {id, centavos});
    } catch (error) {
      if (db.isTransaction) db.exec('ROLLBACK');
      throw error;
    }
    hook('committed');
    return true;
  }

  peek() {
    if (this.#outbox) {
      const row = this.#reader
        ? this.#db.prepare('SELECT id, centavos FROM outbox WHERE ' + remaining + ' ORDER BY seq LIMIT 1').get(this.#reader)
        : this.#db.prepare('SELECT id, centavos FROM outbox ORDER BY seq LIMIT 1').get();
      return row ? {...row} : null;
    }
    if (!this.#log) return null;
    // A sentinela desfaz a leitura, liberando o escritor antes da chamada HTTP.
    const rollback = Symbol('peek');
    let head = null;
    try {
      this.#log.consume(topic, group, ({payload}) => {
        head = payload;
        throw rollback;
      });
    } catch (error) {
      if (error !== rollback) throw error;
    }
    return head;
  }

  ack(id) {
    if (!Number.isSafeInteger(id) || id <= 0) throw TypeError('INVALID_ID');
    if (this.#reader) {
      const result = this.#db.prepare(`
        INSERT INTO readers(name, cursor)
        SELECT ?, seq FROM outbox WHERE id = ? AND seq = (SELECT min(seq) FROM outbox WHERE ${remaining})
        ON CONFLICT(name) DO UPDATE SET cursor = excluded.cursor
      `).run(this.#reader, id, this.#reader);
      if (!result.changes) throw Error('NOT_HEAD');
      return true;
    }
    if (this.#outbox) {
      const result = this.#db.prepare(`
        DELETE FROM outbox WHERE id = ? AND seq = (SELECT min(seq) FROM outbox)
      `).run(id);
      if (result.changes === 1) return true;
    }
    if (this.#log?.consume(topic, group, ({payload}) => {
      if (payload.id !== id) throw Error('NOT_HEAD');
    })) return true;
    throw Error('NOT_HEAD');
  }

  status() {
    const orders = this.#db.prepare('SELECT id FROM orders ORDER BY seq').all().map(row => row.id);
    return {orders, pending: this.#pending(this.#reader)};
  }

  close() {
    this.#log?.close();
    if (this.#db.isOpen) this.#db.close();
  }
}
