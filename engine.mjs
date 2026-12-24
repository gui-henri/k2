import { DatabaseSync } from 'node:sqlite';
import { isDeepStrictEqual } from 'node:util';

function name(value, field) {
  if (typeof value !== 'string' || !value.trim() || value.includes('\0') || !value.isWellFormed()) {
    throw new TypeError(`${field} deve ser uma string não vazia e válida`);
  }
}

// Log local sem retenção automática. IDs são globais, não contíguos por tópico.
// Mantenha os handlers curtos: durante o consumo todos os escritores aguardam.
export class Log {
  #db;
  #busy = false;

  constructor(path) {
    name(path, 'path');
    const db = new DatabaseSync(path);
    try {
      db.exec(`
        PRAGMA busy_timeout = 5000;
        CREATE TABLE IF NOT EXISTS events (
          id INTEGER PRIMARY KEY,
          topic TEXT NOT NULL,
          payload TEXT NOT NULL
        ) STRICT;
        CREATE INDEX IF NOT EXISTS events_by_topic ON events(topic, id);
        CREATE TABLE IF NOT EXISTS cursors (
          topic TEXT NOT NULL,
          consumer TEXT NOT NULL,
          cursor INTEGER NOT NULL,
          PRIMARY KEY (topic, consumer)
        ) STRICT;
      `);
      this.#db = db;
    } catch (error) {
      db.close();
      throw error;
    }
  }

  append(topic, payload) {
    name(topic, 'topic');
    if (this.#busy) throw new Error('append durante consume');
    const json = JSON.stringify(payload);
    if (json === undefined || !isDeepStrictEqual(payload, JSON.parse(json))) {
      throw new TypeError('payload deve ser representável em JSON sem perdas');
    }
    return this.#db.prepare('INSERT INTO events(topic, payload) VALUES (?, ?)')
      .run(topic, json).lastInsertRowid;
  }

  status(topic, group) {
    name(topic, 'topic');
    name(group, 'group');
    const { cursor, pending } = this.#db.prepare(`
      WITH progress AS (
        SELECT COALESCE((SELECT cursor FROM cursors WHERE topic = ? AND consumer = ?), 0) AS cursor
      )
      SELECT cursor, (SELECT count(*) FROM events WHERE topic = ? AND id > progress.cursor) AS pending
      FROM progress
    `).get(topic, group, topic);
    return { cursor, pending };
  }

  // Entrega pelo menos uma vez se o chamador insistir após falhas. O rollback
  // protege o cursor, mas não desfaz efeitos externos nem cancela uma Promise.
  consume(topic, group, handler) {
    name(topic, 'topic');
    name(group, 'group');
    if (typeof handler !== 'function') throw new TypeError('handler deve ser uma função');
    if (this.#busy) throw new Error('consume aninhado');
    const db = this.#db;
    db.exec('BEGIN IMMEDIATE');
    this.#busy = true;
    try {
      const event = db.prepare(`
        SELECT id, payload FROM events WHERE topic = ?
          AND id > COALESCE((SELECT cursor FROM cursors WHERE topic = ? AND consumer = ?), 0)
        ORDER BY id ASC LIMIT 1
      `).get(topic, topic, group);
      if (event) {
        const result = handler({ id: event.id, topic, payload: JSON.parse(event.payload) });
        if (typeof result?.next === 'function') throw new TypeError('handler retornou um iterador');
        if (typeof result?.then === 'function') {
          Promise.resolve(result).catch(() => {});
          throw new TypeError('handler deve ser síncrono (Promise recebida)');
        }
        db.prepare(`
          INSERT INTO cursors(topic, consumer, cursor) VALUES (?, ?, ?)
          ON CONFLICT(topic, consumer) DO UPDATE SET cursor = excluded.cursor
        `).run(topic, group, event.id);
      }
      db.exec('COMMIT');
      return Boolean(event);
    } catch (error) {
      if (db.isTransaction) db.exec('ROLLBACK');
      throw error;
    } finally {
      this.#busy = false;
    }
  }

  close() {
    if (this.#busy) throw new Error('close durante consume');
    if (this.#db.isOpen) this.#db.close();
  }
}
