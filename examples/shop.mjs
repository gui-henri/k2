import { closeSync, openSync } from 'node:fs';
import { resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { event, openEvents } from '../sdk.mts';

const pago = event('pedido.pago', 'pagamentos', { pedido: 'string', centavos: 'number' });
const grupo = 'financeiro';

function criar(api) {
  const pedido = { pedido: 'p1', centavos: 4200 };
  let eventId;
  api.transaction(tx => {
    tx.insert('orders', pedido);
    eventId = tx.emit(pago, pedido);
  });
  return { code: 'CREATED', eventId };
}

async function consumir(api, db, falhar) {
  let attempts = 0;
  let eventId = null;
  try {
    const entregue = await api.consume(pago, grupo, async (dados, id) => {
      // Uma reentrega só é válida se o recibo anterior corresponder ao pedido.
      db.prepare(`INSERT INTO receipts(event_id, pedido, centavos) VALUES (?, ?, ?)
                  ON CONFLICT(event_id) DO NOTHING`).run(id, dados.pedido, dados.centavos);
      const receipt = db.prepare('SELECT pedido, centavos FROM receipts WHERE event_id=?').get(id);
      if (receipt?.pedido !== dados.pedido || receipt.centavos !== dados.centavos) {
        throw Error('RECEIPT_MISMATCH');
      }
      attempts++;
      eventId = id;
      if (falhar) throw Error('RESPOSTA_PERDIDA');
    }, { attempts: 3, delayMs: 0 });
    return { code: entregue ? 'PROCESSED' : 'EMPTY', attempts, eventId };
  } catch (error) {
    if (!falhar || error.code !== 'HANDLER_FAILED' || attempts !== 3) throw error;
    return { code: 'HANDLER_FAILED', attempts, eventId };
  }
}

export async function runShop(args) {
  const [command, file] = args;
  if (args.length !== 2 || !['create', 'fail', 'resume'].includes(command) ||
      !file.trim() || file === ':memory:') throw Error();
  const path = resolve(file);
  if (command === 'create') {
    closeSync(openSync(path, 'wx'));
  } else {
    // Nunca inicializar tabelas em um banco ausente ou de outra aplicação.
    const check = new DatabaseSync(path, { readOnly: true });
    try {
      if (check.prepare('PRAGMA application_id').get().application_id !== 0x4b345354) throw Error();
    } finally { check.close(); }
  }
  const db = new DatabaseSync(path);
  let api;
  try {
    if (command === 'create') {
      db.exec(`
        CREATE TABLE orders (pedido TEXT PRIMARY KEY, centavos INTEGER NOT NULL) STRICT;
        CREATE TABLE receipts (event_id INTEGER PRIMARY KEY, pedido TEXT NOT NULL, centavos INTEGER NOT NULL) STRICT;
        PRAGMA application_id = 0x4b345354;
      `);
    }
    api = openEvents(path);
    const result = command === 'create' ? criar(api) : await consumir(api, db, command === 'fail');
    const receipts = db.prepare('SELECT count(*) AS n FROM receipts').get().n;
    return { ...result, receipts };
  } finally {
    api?.close();
    db.close();
  }
}

if (import.meta.main) {
  try {
    const result = await runShop(process.argv.slice(2));
    if (result.code === 'HANDLER_FAILED') process.exitCode = 1;
    console.log(JSON.stringify(result));
  } catch {
    process.exitCode = 2;
    console.log(JSON.stringify({ code: 'SHOP_ERROR' }));
  }
}
