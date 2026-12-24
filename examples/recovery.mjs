import { closeSync, openSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { event, openEvents } from '../sdk.mts';

const group = 'financeiro';
const legacy = event('pedido.pago', 'pagamentos', { pedido: 'string', valorCentavos: 'number' });
const current = event('pedido.pago', 'pagamentos', { pedido: 'string', centavos: 'number' });

// Adapte antes de projetar os campos. A validação estrita rejeita inclusive
// um registro que traga os dois valores, mesmo que eles sejam iguais.
const compatible = {
  ...current,
  check(data) {
    let value;
    if (Object.hasOwn(data, 'valorCentavos')) {
      const { pedido, valorCentavos } = legacy.check(data);
      value = { pedido, centavos: valorCentavos };
    } else {
      value = current.check(data);
    }
    if (!Number.isSafeInteger(value.centavos) || value.centavos < 0) throw Error('INVALID_AMOUNT');
    return value;
  }
};

export async function seed(path) {
  closeSync(openSync(path, 'wx'));
  const db = new DatabaseSync(path);
  let api;
  try {
    db.exec(`
      CREATE TABLE attempts (event_id INTEGER NOT NULL) STRICT;
      CREATE TABLE effects (event_id INTEGER NOT NULL UNIQUE, pedido TEXT NOT NULL, centavos INTEGER NOT NULL) STRICT;
      PRAGMA application_id = 0x4b345243;
    `);
    api = openEvents(path);
    api.transaction(tx => {
      tx.emit(legacy, { pedido: 'p1', valorCentavos: 4200 });
      tx.emit(current, { pedido: 'p2', centavos: 1550 });
    });
  } finally {
    api?.close();
    db.close();
  }
  return reproduce(path);
}

function openFixture(path) {
  const db = new DatabaseSync(path, { readOnly: true });
  try {
    if (db.prepare('PRAGMA application_id').get().application_id !== 0x4b345243) {
      throw Error('INVALID_FIXTURE');
    }
  } finally { db.close(); }
  return openEvents(path);
}

export async function reproduce(path) {
  const api = openFixture(path);
  try {
    try {
      await api.consume(current, group, () => { throw Error('UNEXPECTED_DELIVERY'); }, { attempts: 1 });
    } catch (error) {
      if (!(error instanceof TypeError) ||
          error.message !== 'pedido.pago / pagamentos / centavos / number') throw error;
      const state = api.status(current, group);
      if (state.cursor === 0 && state.pending === 2 && state.nextId === 1) return state;
    }
    throw Error('NOT_REPRODUCED');
  } finally { api.close(); }
}

// O chamador fornece apenas a cópia descartável da base fechada.
export async function recover(path) {
  const api = openFixture(path);
  let db;
  try {
    db = new DatabaseSync(path);
    const attempt = db.prepare('INSERT INTO attempts(event_id) VALUES (?)');
    const effect = db.prepare(`INSERT INTO effects(event_id, pedido, centavos) VALUES (?, ?, ?)
                               ON CONFLICT(event_id) DO NOTHING`);
    const receipt = db.prepare('SELECT pedido, centavos FROM effects WHERE event_id=?');
    function charge({ pedido, centavos }, id) {
      attempt.run(id);
      const { changes } = effect.run(id, pedido, centavos);
      const saved = receipt.get(id);
      if (saved?.pedido !== pedido || saved.centavos !== centavos) throw Error('RECEIPT_MISMATCH');
      if (id === 1 && changes === 1) throw Error('RESPONSE_LOST');
    }
    while (await api.consume(compatible, group, charge, { attempts: 2, delayMs: 0 })) {
      // Uma chamada bem-sucedida confirma um único evento.
    }
    return api.status(current, group);
  } finally {
    db?.close();
    api.close();
  }
}
