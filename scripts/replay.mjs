import { readFileSync } from 'node:fs';
import { DatabaseSync } from 'node:sqlite';
import { replay, validate } from '../replay.mjs';

function extract(path, id) {
  if (id !== undefined && (!/^[1-9]\d*$/.test(id) || !Number.isSafeInteger(Number(id)))) throw Error();
  const topic = 'pedido.pago.v1';
  const group = 'financeiro';
  const db = new DatabaseSync(path, {readOnly:true});
  try {
    db.exec('PRAGMA trusted_schema = OFF');
    const row = db.prepare(`
      WITH progress AS (
        SELECT COALESCE((SELECT cursor FROM cursors WHERE topic=? AND consumer=?),0) AS cursor
      )
      SELECT id, cursor, payload FROM events, progress
      WHERE topic=? AND id>cursor ORDER BY id LIMIT 1
    `).get(topic, group, topic);
    if (!row || (id !== undefined && row.id !== Number(id))) throw Error();
    const data = JSON.parse(row.payload);
    if (!data || Object.keys(data).length !== 2 ||
        !Object.hasOwn(data,'pedido') || !Object.hasOwn(data,'centavos')) throw Error();
    return validate({version:1,topic,group,eventId:row.id,cursor:row.cursor,...data});
  } finally { db.close(); }
}

function main(args) {
  const [command,path,id] = args;
  if (command === 'export' && [2,3].includes(args.length)) return extract(path,id);
  if (command === 'demo' && args.length === 1) {
    const fixture = JSON.parse(readFileSync(new URL('../examples/regressions/p1.json',import.meta.url),'utf8'));
    const control = replay(fixture,'control');
    const fixed = replay(fixture,'fixed');
    if (control.effects !== 2 || fixed.effects !== 1) throw Error();
    return {code:'DEMO_OK',control,fixed,next:'node --test test/regressions.test.mjs'};
  }
  if (!['control','fixed'].includes(command) || args.length !== 2) throw Error();
  const input = readFileSync(path === '-' ? 0 : path,'utf8').replace(/^\uFEFF/,'');
  const report = replay(JSON.parse(input),command);
  if (report.code === 'DUPLICATE_EFFECT') process.exitCode = 1;
  return {...report,next:command === 'control' ? 'node scripts/replay.mjs fixed -' : 'node --test test/regressions.test.mjs',
    nextInput:command === 'control' ? 'same_fixture_on_stdin' : 'saved_cases_only'};
}

try {
  console.log(JSON.stringify(main(process.argv.slice(2))));
} catch {
  console.error(JSON.stringify({code:'REPLAY_REJECTED'}));
  process.exitCode = 2;
}
