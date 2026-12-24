import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';

// Só para bases fechadas, criadas neste processo e sem arquivos auxiliares.
export function digest(path) {
  for (const suffix of ['-journal','-wal','-shm']) assert.ok(!existsSync(path+suffix));
  return createHash('sha256').update(readFileSync(path)).digest('hex');
}

// Verificador independente do handler e do cálculo de status da SDK.
export function verify(path,complete) {
  const db = new DatabaseSync(path,{readOnly:true});
  try {
    db.exec('PRAGMA trusted_schema=OFF; BEGIN');
    assert.equal(db.prepare('PRAGMA application_id').get().application_id,0x4b345243);
    const tables = db.prepare('PRAGMA main.table_list').all();
    for (const name of ['k4_events','k4_readers','attempts','effects']) {
      assert.ok(tables.some(t=>t.name===name && t.type==='table' && t.strict));
    }
    const rows = sql => db.prepare(sql).all().map(row=>({...row}));
    const events = rows('SELECT id,topic,payload FROM k4_events ORDER BY id');
    assert.deepEqual(events.map(e=>[e.id,e.topic,JSON.parse(e.payload)]),[
      [1,'pedido.pago',{pedido:'p1',valorCentavos:4200}],
      [2,'pedido.pago',{pedido:'p2',centavos:1550}]
    ]);
    const cursor = complete ? 2 : 0;
    assert.deepEqual(rows('SELECT * FROM k4_readers'),[{topic:'pedido.pago',consumer:'financeiro',cursor}]);
    const attempts = rows('SELECT event_id FROM attempts ORDER BY rowid').map(r=>r.event_id);
    const receipts = rows('SELECT event_id,pedido,centavos FROM effects ORDER BY rowid');
    assert.deepEqual(attempts,complete ? [1,1,2] : []);
    assert.deepEqual(receipts,complete ? [
      {event_id:1,pedido:'p1',centavos:4200},
      {event_id:2,pedido:'p2',centavos:1550}
    ] : []);
    const pending = events.filter(e=>e.id>cursor);
    return {
      after:{cursor,pending:pending.length,nextId:pending[0]?.id ?? null},
      attempts,effects:receipts.map(r=>r.event_id),
      totalCents:receipts.reduce((sum,r)=>sum+r.centavos,0)
    };
  } finally { db.close(); }
}

