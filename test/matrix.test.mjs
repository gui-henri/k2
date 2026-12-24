import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';

test('matriz HTTP e SQLite separa pedido confirmado, aceite e efeito', () => {
  const result = spawnSync(process.execPath,['scripts/delivery.mjs'],{encoding:'utf8',timeout:25000});
  assert.ifError(result.error);
  assert.equal(result.status,0,result.stderr);
  const {rows} = JSON.parse(result.stdout);
  assert.equal(rows.length,32);
  for (const strategy of ['direct','outbox','log','journal']) {
    const queued = strategy !== 'direct';
    for (const scenario of ['healthy','down','timeout','lost','duplicate','between','committed','backlog']) {
      const r = rows.find(row => row.strategy === strategy && row.scenario === scenario);
      assert.ok(r,scenario);
      const between = scenario==='between';
      const burst = scenario==='backlog';
      const retry = ['lost','duplicate'].includes(scenario);
      const orders = between && ['outbox','journal'].includes(strategy) ? 0 : burst ? (queued?3:5) : 1;
      const missing = between || (!queued && !retry && scenario!=='healthy') ? orders : 0;
      assert.equal(r.orders,orders);
      assert.equal(r.rejected,burst && queued ? 2 : 0);
      assert.equal(r.missing,missing);
      assert.equal(r.accepted,orders-missing);
      assert.equal(r.lostAccepted,0);
      assert.equal(r.duplicateEffects,scenario==='duplicate'?1:0);
      assert.equal(r.effects,orders-missing+r.duplicateEffects);
      assert.equal(r.pendingBefore,queued && !between && scenario!=='healthy' ? orders : 0);
      assert.deepEqual(r.orderIds,Array.from({length:orders},(_,i)=>i+1));
      assert.deepEqual(r.acceptedIds,missing ? [] : r.orderIds);
      assert.deepEqual(r.effectIds,scenario==='duplicate'?[1,1]:r.acceptedIds);
      assert.equal(r.pendingAfter,0);
      assert.equal(r.attempts,(between||scenario==='committed'?0:orders)+r.pendingBefore+(!queued&&retry?1:0));
      assert.ok(r.firstMs>=0);
      if (r.pendingBefore || retry) assert.ok(r.recoveryMs>=0 && r.recoveryMs!==null);
      else assert.equal(r.recoveryMs,null);
    }
  }
});
