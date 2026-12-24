import { DatabaseSync } from 'node:sqlite';
import { isDeepStrictEqual } from 'node:util';

function name(value) {
  if (typeof value !== 'string' || !/^[A-Za-z0-9._-]+$/.test(value)) {
    throw new TypeError('INVALID_NAME');
  }
}

function identifier(key) {
  if (typeof key !== 'string' || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key) ||
      /^(k4_|sqlite_)/i.test(key)) throw new TypeError('INVALID_IDENTIFIER');
  return '"' + key + '"';
}

// Não propagar mensagens do SQLite (inclusive erros de triggers) ao diagnóstico.
function sql(operation) {
  try { return operation(); }
  catch { throw new Error('JOURNAL_SQL_ERROR'); }
}

function open(path,readOnly) {
  if (typeof path !== 'string' || !path.trim() || path.includes('\0') || !path.isWellFormed()) {
    throw new TypeError('INVALID_PATH');
  }
  return sql(() => new DatabaseSync(path,{readOnly}));
}

const metrics = `
  SELECT topic, consumer AS "group", cursor,
    (SELECT count(*) FROM k4_events e WHERE e.topic=r.topic AND e.id>r.cursor) AS pending,
    (SELECT min(id) FROM k4_events e WHERE e.topic=r.topic AND e.id>r.cursor) AS nextId
  FROM readers r`;

// O diagnóstico aceita só as tabelas físicas da SDK, sem views ou colunas geradas.
function verifySchema(db) {
  const tables = db.prepare('PRAGMA main.table_list').all();
  for (const [table,expected] of [
    ['k4_events', [['id','INTEGER',1,0],['topic','TEXT',0,1],['payload','TEXT',0,1]]],
    ['k4_readers', [['topic','TEXT',1,1],['consumer','TEXT',2,1],['cursor','INTEGER',0,1]]]
  ]) {
    const info = tables.find(t=>t.name===table);
    if (info?.type !== 'table' || !info.strict) throw Error('INVALID_SCHEMA');
    const columns = db.prepare('PRAGMA main.table_xinfo('+table+')').all();
    if (columns.some(c=>c.hidden) ||
        !isDeepStrictEqual(columns.map(c=>[c.name,c.type,c.pk,c.notnull]),expected)) {
      throw Error('INVALID_SCHEMA');
    }
  }
}

export function inspect(path) {
  const db = open(path,true);
  try {
    const rows = sql(() => {
      db.exec('PRAGMA trusted_schema=OFF; BEGIN');
      verifySchema(db);
      return db.prepare('WITH readers AS (SELECT topic,consumer,cursor FROM k4_readers) ' + metrics +
        ' ORDER BY topic, consumer').all();
    });
    return rows.map(({topic,group,cursor,pending,nextId}) => {
      name(topic);
      name(group);
      if (!Number.isSafeInteger(cursor) || cursor<0 || !Number.isSafeInteger(pending) || pending<0 ||
          (pending===0 ? nextId!==null : !Number.isSafeInteger(nextId) || nextId<=cursor)) {
        throw Error('INVALID_METRICS');
      }
      return {topic,group,cursor,pending,nextId};
    });
  } finally { db.close(); }
}

function insert(db,table,row) {
  const target = identifier(table);
  if (!row || typeof row !== 'object' || Array.isArray(row)) throw new TypeError('INVALID_ROW');
  const keys = Object.keys(row);
  if (!keys.length || new Set(keys.map(k=>k.toLowerCase())).size !== keys.length) {
    throw new TypeError('INVALID_COLUMNS');
  }
  const fields = keys.map(identifier).join(',');
  const values = keys.map(key => row[key]);
  for (const v of values) {
    if (v !== null && typeof v !== 'string' && typeof v !== 'bigint' && !Number.isFinite(v)) {
      throw new TypeError('INVALID_VALUE');
    }
  }
  const placeholders = keys.map(() => '?').join(',');
  const statement = 'INSERT OR ABORT INTO '+target+' ('+fields+') VALUES ('+placeholders+')';
  const result = sql(() => db.prepare(statement).run(...values));
  if (result.changes !== 1) throw new Error('INSERT_FAILED');
}

function append(db,topic,payload) {
  name(topic);
  let json;
  try {
    json = JSON.stringify(payload);
    if (json === undefined || !isDeepStrictEqual(payload,JSON.parse(json))) throw new Error();
  } catch { throw new TypeError('INVALID_PAYLOAD'); }
  const result = sql(() => db.prepare('INSERT INTO k4_events(topic,payload) VALUES (?,?)').run(topic,json));
  if (result.changes !== 1 || !Number.isSafeInteger(result.lastInsertRowid)) throw new Error('APPEND_FAILED');
  return result.lastInsertRowid;
}

export class Journal {
  #db;
  #busy = false;

  constructor(path) {
    const db = open(path,false);
    try {
      sql(() => db.exec(`
        PRAGMA busy_timeout=5000;
        CREATE TABLE IF NOT EXISTS k4_events (
          id INTEGER PRIMARY KEY, topic TEXT NOT NULL, payload TEXT NOT NULL
        ) STRICT;
        CREATE INDEX IF NOT EXISTS k4_topic ON k4_events(topic,id);
        CREATE TABLE IF NOT EXISTS k4_readers (
          topic TEXT NOT NULL, consumer TEXT NOT NULL, cursor INTEGER NOT NULL,
          PRIMARY KEY(topic,consumer)
        ) STRICT;
      `));
      this.#db = db;
    } catch (error) {
      db.close();
      throw error;
    }
  }

  #idle() {
    if (this.#busy) throw new Error('TRANSACTION_ACTIVE');
  }

  transaction(fn) {
    this.#idle();
    if (typeof fn !== 'function') throw new TypeError('INVALID_CALLBACK');
    const db = this.#db;
    sql(() => db.exec('BEGIN IMMEDIATE'));
    this.#busy = true;
    let active = true;
    let failed = false;
    const run = operation => (...args) => {
      if (!active || failed || !db.isTransaction) throw new Error('INVALID_TRANSACTION');
      // Mesmo que o chamador capture a exceção, não deixe confirmar metade da operação.
      failed = true;
      const value = operation(db,...args);
      failed = false;
      return value;
    };
    try {
      const result = fn(Object.freeze({insert:run(insert),append:run(append)}));
      active = false;
      if (typeof result?.then === 'function') {
        Promise.resolve(result).catch(() => {});
        throw new TypeError('SYNC_REQUIRED');
      }
      if (typeof result?.next === 'function') throw new TypeError('SYNC_REQUIRED');
      if (failed) throw new Error('TRANSACTION_FAILED');
      sql(() => db.exec('COMMIT'));
      return result;
    } catch (error) {
      if (db.isTransaction) sql(() => db.exec('ROLLBACK'));
      throw error;
    } finally {
      active = false;
      this.#busy = false;
    }
  }

  peek(topic,group) {
    this.#idle();
    name(topic);
    name(group);
    const db = this.#db;
    return sql(() => {
      db.prepare('INSERT INTO k4_readers VALUES (?,?,0) ON CONFLICT DO NOTHING').run(topic,group);
      const row = db.prepare(`
        SELECT id,payload FROM k4_events WHERE topic=? AND id>
          (SELECT cursor FROM k4_readers WHERE topic=? AND consumer=?)
        ORDER BY id ASC LIMIT 1
      `).get(topic,topic,group);
      return row ? {id:row.id,payload:JSON.parse(row.payload)} : null;
    });
  }

  ack(topic,group,id) {
    this.#idle();
    name(topic);
    name(group);
    if (!Number.isSafeInteger(id) || id<=0) throw new TypeError('INVALID_ID');
    const result = sql(() => this.#db.prepare(`
      UPDATE k4_readers SET cursor=? WHERE topic=? AND consumer=?
        AND ?=(SELECT min(e.id) FROM k4_events e WHERE e.topic=k4_readers.topic AND e.id>k4_readers.cursor)
    `).run(id,topic,group,id));
    if (result.changes !== 1) throw new Error('NOT_HEAD');
    return true;
  }

  status(topic,group) {
    this.#idle();
    name(topic);
    name(group);
    const {cursor,pending,nextId} = sql(() => this.#db.prepare(`
      WITH readers AS (SELECT ? AS topic, ? AS consumer,
        COALESCE((SELECT cursor FROM k4_readers WHERE topic=? AND consumer=?),0) AS cursor)
      ${metrics}
    `).get(topic,group,topic,group));
    return {cursor,pending,nextId};
  }

  close() {
    this.#idle();
    if (this.#db.isOpen) this.#db.close();
  }
}
