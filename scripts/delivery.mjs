import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Store } from '../lab/store.mjs';
import { startWorker } from '../lab/worker.mjs';

const strategies = ['direct','outbox','log','journal'];
const scenarios = ['healthy','down','lost','duplicate','timeout','between','committed','backlog'];
const elapsed = t => Number((performance.now()-t).toFixed(3));

function crashProducer(dir,strategy,phase) {
  const child = spawnSync(process.execPath,['--input-type=module','-e',`
    import { Store } from ${JSON.stringify(new URL('../lab/store.mjs',import.meta.url).href)};
    const [,dir,strategy,phase] = process.argv;
    const store = new Store(dir,strategy);
    store.submit(1, point => { if (point === phase) process.exit(73); });
  `,dir,strategy,phase],{timeout:8000,encoding:'utf8'});
  if (child.error) throw child.error;
  if (child.status !== 73) throw Error('CRASH_NOT_REACHED');
}

async function experiment(strategy,scenario) {
  const dir = mkdtempSync(join(tmpdir(),'delivery-'));
  const queued = strategy !== 'direct';
  const crash = ['between','committed'].includes(scenario);
  const lost = ['lost','duplicate'].includes(scenario);
  const dedupe = scenario !== 'duplicate';
  const fault = lost ? 'lost' : scenario==='backlog' ? 'offline' :
    scenario==='timeout' ? 'timeout' : 'ok';
  let store, worker;
  let rejected = 0;
  const accepted = new Set();
  const attempts = [];
  async function send(event, fault, expected) {
    if (!event) throw Error('MISSING_HEAD');
    const outcome = await worker.send(event,fault);
    attempts.push(outcome);
    if (outcome !== expected) throw Error('UNEXPECTED_OUTCOME');
    if (outcome === 'ok') {
      if (queued) store.ack(event.id);
      else accepted.add(event.id);
    }
  }
  try {
    worker = await startWorker(dir,dedupe);
    if (scenario === 'down') await worker.close();
    if (!crash) store = new Store(dir,strategy);
    const start = performance.now();
    if (crash) {
      crashProducer(dir,strategy,scenario);
      store = new Store(dir,strategy);
      // Exit 73 at "committed" proves the durable write returned before the crash.
      // Using recovered records here would hide loss on restart.
      if (queued && scenario === 'committed') accepted.add(1);
    } else {
      const count = scenario === 'backlog' ? 5 : 1;
      for (let id=1;id<=count;id++) {
        if (!store.submit(id)) { rejected++; continue; }
        if (queued) accepted.add(id);
        await send(queued ? store.peek() : {id,centavos:4200},fault,scenario==='down'?'down':fault);
      }
    }
    const firstMs = elapsed(start);
    const {orders,pending:pendingBefore} = store.status();
    let recoveryMs = null;
    if (scenario !== 'healthy') {
      await worker.close();
      store.close();
      const restart = performance.now();
      store = new Store(dir,strategy);
      worker = await startWorker(dir,dedupe);
      // Only the live caller can retry a direct call with a lost response.
      if (lost && !queued) await send({id:1,centavos:4200},'ok','ok');
      for (let i=0;i<pendingBefore;i++) await send(store.peek(),'ok','ok');
      if (pendingBefore || lost) recoveryMs = elapsed(restart);
    }
    const effects = worker.effects();
    const seen = new Set(effects);
    const missing = ids => [...ids].filter(id=>!seen.has(id)).length;
    const pendingAfter = store.status().pending;
    return {strategy,scenario,orders:orders.length,rejected,accepted:accepted.size,
      orderIds:orders,acceptedIds:[...accepted],effectIds:effects,
      pendingBefore,pendingAfter,attempts:attempts.length,outcomes:attempts,
      effects:effects.length,duplicateEffects:effects.length-seen.size,
      missing:missing(orders),lostAccepted:missing(accepted),firstMs,recoveryMs};
  } finally {
    try { await worker?.close(); } finally {
      store?.close();
      rmSync(dir,{recursive:true,force:true,maxRetries:3});
    }
  }
}

const rows = [];
for (const scenario of scenarios) {
  for (const strategy of strategies) rows.push(await experiment(strategy,scenario));
}
console.log(JSON.stringify({rows}));
if (rows.some(r=>r.lostAccepted || r.pendingAfter)) process.exitCode = 1;
