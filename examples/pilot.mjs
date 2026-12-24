import { copyFileSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { seed } from './recovery.mjs';

const reader = `import { lstatSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';
import { event, openEvents } from './kit/sdk.mts';

const legacy = event('pedido.pago', 'pagamentos', { pedido: 'string', valorCentavos: 'number' });
const current = event('pedido.pago', 'pagamentos', { pedido: 'string', centavos: 'number' });
const group = 'financeiro';

// Destino local. A primeira resposta se perde depois de gravar o efeito.
function destination(db) {
  const attempt = db.prepare('INSERT INTO attempts(event_id) VALUES (?)');
  const effect = db.prepare('INSERT INTO effects(event_id, pedido, centavos) VALUES (?, ?, ?) ON CONFLICT(event_id) DO NOTHING');
  const receipt = db.prepare('SELECT pedido, centavos FROM effects WHERE event_id=?');
  return function charge({ pedido, centavos }, id) {
    attempt.run(id);
    const { changes } = effect.run(id, pedido, centavos);
    const saved = receipt.get(id);
    if (saved?.pedido !== pedido || saved.centavos !== centavos) throw Error('RECEIPT_MISMATCH');
    if (id === 1 && changes === 1) throw Error('RESPONSE_LOST');
  };
}

async function read(api, charge) {
  while (await api.consume(current, group, charge, { attempts: 2, delayMs: 0 })) {
    // Continue até esvaziar a fila.
  }
}

async function run() {
  const path = fileURLToPath(new URL('./work.sqlite', import.meta.url));
  const info = lstatSync(path);
  if (!info.isFile() || info.nlink !== 1) throw Error('INVALID_COPY');
  const db = new DatabaseSync(path);
  let api;
  try {
    if (db.prepare('PRAGMA application_id').get().application_id !== 0x4b345243) throw Error('INVALID_FIXTURE');
    const charge = destination(db);
    api = openEvents(path);
    await read(api, charge);
  } finally {
    api?.close();
    db.close();
  }
}

try {
  await run();
  console.log(JSON.stringify({ code: 'DONE' }));
} catch (error) {
  const mismatch = error instanceof TypeError && error.message === 'pedido.pago / pagamentos / centavos / number';
  process.exitCode = mismatch ? 1 : 2;
  console.log(JSON.stringify({ code: mismatch ? 'CONTRACT_MISMATCH' : 'READER_ERROR' }));
}
`;

function copyKit(dir) {
  mkdirSync(dir);
  for (const file of ['sdk.mts', 'kit.mts', 'journal.mjs', 'journal.d.mts', 'engine.d.mts']) {
    copyFileSync(new URL('../' + file, import.meta.url), join(dir, file));
  }
}

function prepareContracts(dir) {
  mkdirSync(join(dir, 'scripts'));
  for (const file of ['contracts.mjs', 'scripts/contracts.mjs']) {
    copyFileSync(new URL('../' + file, import.meta.url), join(dir, file));
  }
  const load = file => JSON.parse(readFileSync(new URL('contracts/safe/' + file, import.meta.url), 'utf8'));
  for (const name of ['01', '02', '03']) {
    const path = join(dir, name);
    mkdirSync(path);
    mkdirSync(join(path, 'pagamentos'));
    mkdirSync(join(path, 'operacoes'));
    const producers = load('pagamentos/producers.json');
    let consumers = load('operacoes/consumers.json');
    if (name === '02') consumers = consumers.filter(({ team }) => team !== 'estoque');
    if (name === '03') {
      const v2 = producers.find(p => p.version === 2);
      delete v2.fields.amount;
      delete v2.sample.amount;
    }
    const save = (file, data) => writeFileSync(join(path, file), JSON.stringify(data, null, 2) + '\n', { flag: 'wx' });
    save('inventory.json', load('inventory.json'));
    save('pagamentos/producers.json', producers);
    save('operacoes/consumers.json', consumers);
  }
}

export async function prepare(root) {
  if (readdirSync(root).length) throw Error('NOT_EMPTY');
  for (const name of ['A', 'B', 'C']) mkdirSync(join(root, name));
  mkdirSync(join(root, 'A', 'app'));
  copyKit(join(root, 'A', 'kit'));
  const b = join(root, 'B');
  copyKit(join(b, 'kit'));
  const source = join(b, 'source.sqlite');
  await seed(source);
  copyFileSync(source, join(b, 'work.sqlite'));
  writeFileSync(join(b, 'reader.mjs'), reader, { flag: 'wx' });
  prepareContracts(join(root, 'C'));
}
