import { createRequire, stripTypeScriptTypes } from 'node:module';
import { spawnSync } from 'node:child_process';
import { readFileSync, writeFileSync, mkdtempSync, rmSync, cpSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';
import { verifyTeams } from './teams.mjs';
import { checkGo } from './check-go.mjs';

process.chdir(fileURLToPath(new URL('../',import.meta.url)));
const require = createRequire(import.meta.url);
const bundled = join(process.env.LOCALAPPDATA ?? '', 'Programs/Microsoft VS Code/resources/app/extensions/node_modules/typescript');
const ts = require(existsSync('node_modules/typescript') ? 'typescript' : process.env.TYPESCRIPT_PATH || bundled);
const config = ts.getParsedCommandLineOfConfigFile('tsconfig.json',{},{
  ...ts.sys, onUnRecoverableConfigFileDiagnostic(d) { throw Error(String(d.messageText)); }
});
function checkTypes(files) {
  const program = ts.createProgram(files,config.options);
  const diagnostics = [...config.errors,...ts.getPreEmitDiagnostics(program)];
  if (diagnostics.length) throw Error(ts.formatDiagnostics(diagnostics,{
    getCanonicalFileName:s=>s,getCurrentDirectory:process.cwd,getNewLine:()=> '\n'
  }));
}
const temp = mkdtempSync(join(tmpdir(),'contract-types-'));
try {
  cpSync('examples/contracts/safe',temp,{recursive:true,filter:path=>!path.endsWith('generated')});
  const fixture = join(temp,'type-test.mts');
  cpSync('examples/contracts/type-test.mts',fixture);
  const generation = run(['scripts/contracts.mjs','generate',temp]);
  assert.equal(generation.status,0,generation.stdout+generation.stderr);
  cpSync(join(temp,'generated'),join(temp,'other'),{recursive:true});
  checkTypes([...config.fileNames,fixture]);
} finally { rmSync(temp,{recursive:true,force:true,maxRetries:3}); }
await verifyTeams(ts,checkTypes);
console.log('TypeScript', ts.version, 'OK');
for (const file of ['engine.mjs','kit.mts','demo.mjs','impact.mjs','scripts/impact.mjs','replay.mjs','scripts/replay.mjs',
  'contracts.mjs','scripts/contracts.mjs','examples/contracts/safe/pagamentos/publish.mjs',
  'examples/recovery.mjs','scripts/recovery.mjs','scripts/verify-recovery.mjs','scripts/pilot.mjs','examples/pilot.mjs',
  'lab/store.mjs','lab/worker.mjs','scripts/delivery.mjs','journal.mjs','sdk.mts','postgres.mts','pg-migration.mts','examples/pg-demo.mjs','examples/pg-isolation-demo.mjs','examples/pg-evolution-demo.mjs','examples/pg-retention-demo.mjs','examples/pg-reset-demo.mjs','examples/pg-reconnect-demo.mjs','examples/pg-types-demo.mjs','examples/pg-mutations-demo.mjs','examples/orders.mts','examples/orders.mjs','scripts/events.mjs','examples/shop.mjs']) {
  const src = ts.createSourceFile(file,readFileSync(file,'utf8'),ts.ScriptTarget.Latest,true);
  function lint(n) {
    if (file.endsWith('replay.mjs') || file.endsWith('recovery.mjs')) {
      const allowed = file === 'examples/recovery.mjs' ? ['node:fs','node:sqlite','../sdk.mts'] :
        file === 'scripts/verify-recovery.mjs' ? ['node:assert/strict','node:crypto','node:fs','node:sqlite'] :
        file === 'scripts/recovery.mjs' ? ['node:assert/strict','./verify-recovery.mjs','node:fs','node:os','node:path','../examples/recovery.mjs'] :
        file === 'replay.mjs' ? ['node:util','./engine.mjs'] : ['node:fs','node:sqlite','../replay.mjs'];
      if ((ts.isImportDeclaration(n) && !allowed.includes(n.moduleSpecifier.text)) ||
          n.kind === ts.SyntaxKind.ImportKeyword ||
          (ts.isIdentifier(n) && ['fetch','WebSocket','require','getBuiltinModule'].includes(n.text)))
        throw Error(file+' acesso externo proibido');
    }
    if (n.kind === ts.SyntaxKind.AnyKeyword || n.kind === ts.SyntaxKind.DebuggerStatement ||
        (ts.isCallExpression(n) && ['eval','Math.random','Date.now'].includes(n.expression.getText(src))) ||
        (ts.isImportDeclaration(n) && ['node:http','node:https','node:net','node:child_process'].includes(n.moduleSpecifier.text)
         && !(file==='lab/worker.mjs' && n.moduleSpecifier.text==='node:http')
         && !(file==='scripts/delivery.mjs' && n.moduleSpecifier.text==='node:child_process')))
      throw Error(file+' construção proibida: '+n.getText(src));
    ts.forEachChild(n,lint);
  }
  lint(src);
}
console.log('Lint OK');

function run(args,cwd=process.cwd()) {
  const result = spawnSync(process.execPath,args,{cwd,encoding:'utf8',timeout:60000});
  if (result.error) throw result.error;
  return result;
}
const demo = run(['demo.mjs']);
const breaking = run(['scripts/impact.mjs','examples/break.json']);
assert.equal(breaking.status,1);
assert.equal(JSON.parse(breaking.stdout).issues.length,2);
assert.equal(demo.status,0,demo.stderr);
const [fail,retry,done] = demo.stdout.trim().split(/\r?\n/).map(line=>JSON.parse(line));
assert.equal(fail.entrega.pending,1);
assert.equal(fail.estoque.pending,0);
assert.equal(fail.id,retry.retryId);
assert.equal(done.entrega.pending,0);
const args = ['--test','--test-reporter=tap','test/*.test.mjs'];
const baseline = run(args);
console.log(baseline.stdout);
assert.equal(baseline.status,0,baseline.stderr);
checkGo();

for (const [file,from,to,label] of [
  ["pg-migration.mts","update:{event:'update',tgtype:17,record:'NEW'}","update:{event:'update',tgtype:5,record:'NEW'}","usar tgtype=5 em update PG"],
  ["pg-migration.mts","delete:{event:'delete',tgtype:9,record:'OLD'}","delete:{event:'delete',tgtype:17,record:'OLD'}","usar tgtype=17 em delete PG"],
  ["pg-migration.mts","delete:{event:'delete',tgtype:9,record:'OLD'}","delete:{event:'delete',tgtype:9,record:'NEW'}","usar NEW em vez de OLD em delete PG"],
  ["pg-migration.mts","update:{event:'update',tgtype:17,record:'NEW'}","update:{event:'update',tgtype:17,record:'OLD'}","usar OLD em vez de NEW em update PG"],
  ["pg-migration.mts","update:{event:'update',tgtype:17,record:'NEW'}","update:{event:'insert',tgtype:17,record:'NEW'}","trocar evento SQL update para insert PG"],
  ["pg-migration.mts","delete:{event:'delete',tgtype:9,record:'OLD'}","delete:{event:'update',tgtype:9,record:'OLD'}","trocar evento SQL delete para update PG"],
  ["pg-migration.mts","if (${rec}.\"${name}\")::pg_catalog.text in ('NaN','Infinity','-Infinity')","if (NEW.\"${name}\")::pg_catalog.text in ('NaN','Infinity','-Infinity')","usar NEW na guarda numeric de delete PG"],
  ["pg-migration.mts","const opCheck = operation==='insert' ? '' : '\\n     or current_sig->5 is distinct from next_sig->5'","const opCheck = ''","omitir checagem de operação (current_sig->5) em evolution PG"],
  ["pg-migration.mts","if(typeof op!=='string' || !Object.hasOwn(operations,op))throw fail('INVALID_SOURCE')","if(typeof op!=='string')throw fail('INVALID_SOURCE')","ignorar validação de operação em parseOperation PG"],
  ["pg-migration.mts","if(!Object.hasOwn(input,'operation') || !Object.prototype.propertyIsEnumerable.call(input,'operation'))","if(false)","aceitar operation herdada ou não-enumerável em readBaseSource PG"],
  ["pg-migration.mts","return [2,s.topic,s.owner,sorted,s.operation] as const","return [1,s.topic,s.owner,sorted,s.operation] as const","emitir formato 1 para update/delete em publicParts PG"],
  ["postgres.mts","if(('table' in input||'operation' in input)&&!isSource(input))throw fail('INVALID_SOURCE')","if('table' in input&&!isSource(input))throw fail('INVALID_SOURCE')","ignorar operation forjada em snapshot PG"],
  ["postgres.mts","if(!input||typeof input!=='object')throw fail('INVALID_SOURCE')\n  try{\n    if(('table' in input||'operation' in input)&&!isSource(input))throw fail('INVALID_SOURCE')","if(!input||typeof input!=='object')throw fail('INVALID_SOURCE')\n  if(('table' in input||'operation' in input)&&!isSource(input))throw fail('INVALID_SOURCE')\n  try{","mover checagem de table/operation para fora do try/catch em snapshot PG"],
  ["postgres.mts","if(op!=='update'&&op!=='delete')return null","if(typeof op!=='string')return null","aceitar operação inválida no formato 2 em parseSignature PG"],
  ["postgres.mts","(physical&&(parsed.table!==s.table||parsed.operation!==(s as Source).operation))","(physical&&parsed.table!==s.table)","ignorar divergência de operação em confirmSource PG"],
  ["postgres.mts","if(isSource(current)&&isSource(next)&&current.operation!==next.operation){","if(false){","ignorar OPERATION_MISMATCH do produtor em checkEvolution"],
  ["postgres.mts","if(isSource(next)&&sourceOperation&&sourceOperation!==next.operation){","if(false){","ignorar OPERATION_MISMATCH do consumidor em checkEvolution"],
  ["pg-migration.mts","deferrable initially deferred for each row","deferrable initially immediate for each row","adiar trigger de captura PG"],
  ["pg-migration.mts","alter table ${schema}.progress enable row level security;","","desabilitar RLS em progress PG"],
  ["pg-migration.mts","alter table ${schema}.consumers enable row level security;","","desabilitar RLS em consumers PG"],
  ["pg-migration.mts","revoke all on schema ${schema} from public;","","manter privilégios de PUBLIC no schema PG"],
  ["pg-migration.mts","revoke execute on function ${schema}.capture() from public;\n  create constraint trigger","create constraint trigger","manter EXECUTE de capture() para PUBLIC"],
  ["pg-migration.mts","with (security_invoker = false)","with (security_invoker = true)","ativar security_invoker na view contract"],
  ["pg-migration.mts","create function ${schema}.capture() returns trigger\n    language plpgsql security definer set search_path = pg_catalog","create function ${schema}.capture() returns trigger\n    language plpgsql security definer set search_path = pg_catalog, pg_temp","incluir pg_temp no search_path SECURITY DEFINER"],
  ["pg-migration.mts","where r.rolname=role_name and pg_catalog.pg_has_role(current_user,r.oid,'USAGE')","where r.rolname=role_name and pg_catalog.pg_has_role(current_user,r.oid,'MEMBER')","usar MEMBER em vez de USAGE na policy de consumers"],
  ["pg-migration.mts","or '${role}' = current_user then\n    raise exception using errcode='K2004', message='INVALID_ROLE';\n  end if;\n  lock table ${schema}.consumers in share row exclusive mode;\n  delete","then\n    raise exception using errcode='K2004', message='INVALID_ROLE';\n  end if;\n  lock table ${schema}.consumers in share row exclusive mode;\n  delete","permitir auto-revogação do dono do schema PG"],
  ["pg-migration.mts","if not exists(select 1 from ${schema}.consumers where role_name='${role}') then","if true then","revogar schema mesmo com grupo irmão ativo PG"],
  ["pg-migration.mts","reservedRoles.has(role)","false","permitir role reservada em grantConsumer/revokeConsumer"],
  ["pg-migration.mts","lock table ${table} in share mode;","lock table ${table} in access share mode;","relaxar lock da tabela durante evolution PG"],
  ["pg-migration.mts","lock table ${schema}.meta in exclusive mode;","","omitir lock exclusivo em meta durante evolution PG"],
  ["pg-migration.mts","where nxt.pair->>0 = cur.pair->>0 and nxt.pair->>1 = cur.pair->>1","where nxt.pair->>0 = cur.pair->>0","ignorar tipo dos campos em evolution PG"],
  ["pg-migration.mts","raise exception using errcode='K2005', message='BREAKING_CHANGE';","null;","permitir mudança incompatível em evolution PG"],
  ["pg-migration.mts","revoke execute on function ${schema}.capture() from public;\n  update ${schema}.meta set signature = expected;","update ${schema}.meta set signature = expected;","omitir REVOKE EXECUTE de capture() em evolution PG"],
  ["pg-migration.mts","update ${schema}.meta set signature = expected;","","omitir atualização de meta em evolution PG"],
  ["pg-migration.mts","if(!allowedPruneKeys.has(k))throw fail('INVALID_PRUNE')","if(false)throw fail('INVALID_PRUNE')","aceitar chave desconhecida (typo) em pruneEvents"],
  ["pg-migration.mts","if(force && keep===undefined && before===undefined)throw fail('INVALID_PRUNE')","if(false)throw fail('INVALID_PRUNE')","permitir prune forçado sem keep nem before"],
  ["pg-migration.mts","floor bigint not null default 0 check(floor>=0 and floor<=pos)","floor bigint not null default 0 check(floor>=0)","omitir check floor<=pos em head"],
  ["pg-migration.mts","lock table ${schema}.consumers in share mode;","","omitir lock em consumers no prune seguro"],
  ["pg-migration.mts","select coalesce(p.pos, 0::bigint) as eff_pos","select p.pos as eff_pos","ignorar grupo autorizado sem progress no prune seguro"],
  ["pg-migration.mts","if safe_limit is null then\n    return;\n  end if;","","apagar eventos sem nenhum consumidor no prune seguro"],
  ["pg-migration.mts","update ${schema}.head set floor = candidate;","","omitir atualização de head.floor no prune"],
  ["pg-migration.mts","const forceNotify = force ? `\\n  perform pg_catalog.pg_notify('${channel}','');` : ''","const forceNotify = ''","omitir pg_notify no prune forçado"],
  ["pg-migration.mts","raise exception using errcode='42501', message='PERMISSION_DENIED';","raise exception using errcode='K2003', message='SOURCE_CONFLICT';","mascarar não-dono como K2003 em ownerPermissionCheck"],
  ["pg-migration.mts","and c.relname in ('meta','head','events','progress','consumers','resets'))<>6","and c.relname in ('meta','head','events','progress','consumers','resets'))<>5","ignorar tabela resets ausente em sixTablesCheck"],
  ["pg-migration.mts","and a.attnum>0 and not a.attisdropped and a.attnotnull and (","and a.attnum>0 and not a.attisdropped and (","aceitar colunas anuláveis em resetsColumnsCheck"],
  ["pg-migration.mts","to_pos bigint not null check(to_pos>from_pos)","to_pos bigint not null check(to_pos>=from_pos)","permitir salto nulo em resets"],
  ["pg-migration.mts","skipped bigint not null check(skipped=to_pos-from_pos)","skipped bigint not null check(skipped>=0)","omitir check skipped=to_pos-from_pos em resets"],
  ["pg-migration.mts","if not pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended(lock_key, 0)) then","if false then","omitir advisory lock em resetCursorToFloor"],
  ["pg-migration.mts","pg_catalog.hashtextextended(lock_key, 0)","pg_catalog.hashtextextended(lock_key, 1)","desalinhar chave do advisory lock em resetCursorToFloor"],
  ["pg-migration.mts","if not exists(select 1 from ${schema}.consumers where group_name = target_group) then","if false then","aceitar grupo desconhecido (typo) em resetCursorToFloor"],
  ["pg-migration.mts","select floor into strict current_floor from ${schema}.head for share;","select floor into strict current_floor from ${schema}.head;","omitir FOR SHARE em head no resetCursorToFloor"],
  ["pg-migration.mts","if current_pos >= current_floor then","if current_pos > current_floor then","gravar salto falso quando pos===floor em resetCursorToFloor"],
  ["pg-migration.mts","where ${schema}.progress.pos < excluded.pos;","where true;","permitir retrocesso de cursor em resetCursorToFloor"],
  ["pg-migration.mts","if updated_rows <> 1 then\n    raise exception using errcode='K2006', message='GROUP_BUSY';","if false then\n    raise exception using errcode='K2006', message='GROUP_BUSY';","omitir checagem updated_rows em resetCursorToFloor"],
  ["pg-migration.mts","insert into ${schema}.resets(grp, from_pos, to_pos, skipped)\n    values (target_group, current_pos, current_floor, skipped_count);","","omitir registro de auditoria em resets no resetCursorToFloor"],
  ["postgres.mts","if(code==='K2006')throw fail('GROUP_BUSY')","if(false)throw fail('GROUP_BUSY')","ocultar GROUP_BUSY em resetToFloor"],
  ["postgres.mts","if(code==='K2007')throw fail('UNKNOWN_GROUP')","if(false)throw fail('UNKNOWN_GROUP')","ocultar UNKNOWN_GROUP em resetToFloor"],
  ["postgres.mts","if(r?.reset_done!=='true'&&r?.reset_done!=='false')throw fail('RESET_FAILED')","if(false)throw fail('RESET_FAILED')","aceitar reset_done inválido em resetToFloor"],
  ["postgres.mts","reset:r.reset_done==='true'","reset:true","forçar reset:true no retorno idempotente"],
  ["postgres.mts","await query('COMMIT',[],'RESET_UNKNOWN')","await query('COMMIT',[],'RESET_FAILED')","ocultar RESET_UNKNOWN em falha de COMMIT do reset"],
  ["postgres.mts","async function resetToFloor(s:Source,group:string):Promise<ResetResult>{\n    if(!sources.has(s))throw fail('INVALID_SOURCE')\n    groupName(group)","async function resetToFloor(s:Source,group:string):Promise<ResetResult>{\n    groupName(group)","omitir sources.has em resetToFloor"],
  ["postgres.mts","if(!Object.hasOwn(parsed.fields,field)||parsed.fields[field]!==kind)throw fail('CONTRACT_MISMATCH')","if(false)throw fail('CONTRACT_MISMATCH')","aceitar contrato entre equipes divergente"],
  ["postgres.mts","if(BigInt(position)<BigInt(floor))throw fail('RETENTION_GAP',{topic:s.topic,group,position,floor})","if(false)throw fail('RETENTION_GAP',{topic:s.topic,group,position,floor})","ocultar RETENTION_GAP na leitura PG"],
  ["postgres.mts","BigInt(position)<BigInt(floor)","position<floor","comparar position e floor lexicograficamente em vez de BigInt"],
  ["postgres.mts","const events=rows.filter(r=>r.id!==null&&r.id!==undefined)","const events=rows","omitir filtro de linha nula do lateral join em read"],
  ["postgres.mts",") e on true order by e.pos",") e on true","omitir ORDER BY externo em read lateral"],
  ["postgres.mts","await confirmAccess(schema,s.topic,group)\n      const [r]=await query(`/* k2:retention */","const [r]=await query(`/* k2:retention */","ignorar verificação de acesso em retention por grupo"],
  ["postgres.mts","if(!Object.hasOwn(producerFields,key))throw fail('INVALID_PAYLOAD')","if(!Object.hasOwn(producerFields,key))continue","aceitar campo não declarado no contrato do produtor PG"],
  ["pg-migration.mts","bigint:[\"int8\"]","bigint:[\"int4\",\"int8\"]","aceitar int4 como bigint PG"],
  ["pg-migration.mts","numeric:[\"numeric\"]","numeric:[\"float8\",\"numeric\"]","aceitar float8 como numeric PG"],
  ["pg-migration.mts","kind==='bigint'||kind==='numeric'","kind==='numeric'","omitir cast text de bigint em capture PG"],
  ["pg-migration.mts","kind==='bigint'||kind==='numeric'","kind==='bigint'","omitir cast text de numeric em capture PG"],
  ["pg-migration.mts","in ('NaN','Infinity','-Infinity')","in ('NaN')","omitir guarda Infinity/-Infinity em numeric PG"],
  ["pg-migration.mts","in ('NaN','Infinity','-Infinity')","in ('Infinity','-Infinity')","omitir guarda NaN em numeric PG"],
  ["pg-migration.mts","errcode='22P02', message='INVALID_NUMERIC'","errcode='22P02', message='OTHER'","alterar mensagem INVALID_NUMERIC em capture PG"],
  ["pg-migration.mts","create function ${schema}.capture() returns trigger\n    language plpgsql security definer set search_path = pg_catalog as $capture$\n    declare next_pos bigint;\n    begin${numericGuards}\n      update ${schema}.head set pos=pos+1 returning pos into strict next_pos;","create function ${schema}.capture() returns trigger\n    language plpgsql security definer set search_path = pg_catalog as $capture$\n    declare next_pos bigint;\n    begin\n      update ${schema}.head set pos=pos+1 returning pos into strict next_pos;${numericGuards}","mover guarda numeric para depois de head++ em migration PG"],
  ["pg-migration.mts","create or replace function ${schema}.capture() returns trigger\n    language plpgsql security definer set search_path = pg_catalog as $capture$\n    declare next_pos bigint;\n    begin${numericGuards}\n      update ${schema}.head set pos=pos+1 returning pos into strict next_pos;","create or replace function ${schema}.capture() returns trigger\n    language plpgsql security definer set search_path = pg_catalog as $capture$\n    declare next_pos bigint;\n    begin\n      update ${schema}.head set pos=pos+1 returning pos into strict next_pos;${numericGuards}","mover guarda numeric para depois de head++ em evolution PG"],
  ["postgres.mts","if(kind==='number')return typeof value==='number'&&Number.isFinite(value)","if(kind==='number')return typeof value==='number'","aceitar número não finito no payload PG"],
  ["postgres.mts","return n>=MIN_INT8&&n<=MAX_INT8","return true","ignorar overflow int8 em isBigIntValue PG"],
  ["postgres.mts","const MAX_INT8=9223372036854775807n","const MAX_INT8=9223372036854775808n","aceitar 2^63 em isBigIntValue PG"],
  ["postgres.mts","const MIN_INT8=-9223372036854775808n","const MIN_INT8=-9223372036854775809n","aceitar -2^63-1 em isBigIntValue PG"],
  ["postgres.mts","!/^(0|-?[1-9][0-9]*)$/.test(value)","!/^-?[0-9]+$/.test(value)","aceitar -0 ou zero à esquerda em bigint PG"],
  ["postgres.mts","&&!/^-0(\\.0+)?$/.test(value)","","aceitar -0 ou -0.00 em numeric PG"],
  ["postgres.mts","/^-?(0|[1-9][0-9]*)(\\.[0-9]+)?$/.test(value)","/^-?[0-9]+(\\.[0-9]+)?$/.test(value)","aceitar zero à esquerda em numeric PG"],
  ["postgres.mts","if(kind==='bigint')return isBigIntValue(value)","if(kind==='bigint')return typeof value==='string'","ignorar validação bigint em isFieldValue PG"],
  ["postgres.mts","if(kind==='numeric')return isNumericValue(value)","if(kind==='numeric')return typeof value==='string'","ignorar validação numeric em isFieldValue PG"],
  ["postgres.mts","if(typeof kind!=='string'||!fieldKinds.has(kind))return null","if(kind!=='string'&&kind!=='number'&&kind!=='boolean')return null","rejeitar bigint/numeric em parseProducerFields PG"],
  ["postgres.mts","if(fields&&Object.hasOwn(fields,k)&&!isFieldValue(fields[k],v))throw fail(code)","if(false)throw fail(code)","ignorar validação de amostra contra contrato em checkSampleMap PG"],
  ["postgres.mts","!Object.prototype.propertyIsEnumerable.call(rec,key)","false","aceitar propriedade não enumerável em event().check PG"],
  ["postgres.mts","const proto=Object.getPrototypeOf(value)\n  return proto===Object.prototype||proto===null","return true","aceitar protótipo não plano em isPlainObject PG"],
  ["postgres.mts","const value=record[key]\n    if(!isFieldValue(producerFields[key],value))throw fail('INVALID_PAYLOAD')\n    snap[key]=value","if(!isFieldValue(producerFields[key],record[key]))throw fail('INVALID_PAYLOAD')\n    snap[key]=record[key]","permitir TOCTOU de getter em projectPayload PG"],
  ["postgres.mts","!Object.is(expected[field],nextSample[field])","false","ignorar divergência em consumer.expected PG"],
  ["postgres.mts","for(const key of Object.keys(consumer.fields))projected[key]=snap[key]","Object.assign(projected,snap)","vazar campos extras da v2 para consumidor v1 PG"],
  ["postgres.mts","if(!allowedReconnectKeys.has(k))throw fail('INVALID_RECONNECT')","if(false)throw fail('INVALID_RECONNECT')","aceitar chave desconhecida (typo) em parseReconnectOptions"],
  ["postgres.mts","maxDelayMs<initialDelayMs||maxDelayMs>300000","maxDelayMs<0||maxDelayMs>300000","permitir maxDelayMs menor que initialDelayMs"],
  ["postgres.mts","if(proto!==Object.prototype&&proto!==null)throw fail('INVALID_RECONNECT')\n  const obj=raw as Record<string,unknown>\n  for(const k of Object.keys(obj)){\n    if(!allowedReconnectKeys.has(k))throw fail('INVALID_RECONNECT')\n  }\n  const read=(k:string)=>Object.hasOwn(obj,k)?obj[k]:undefined","const obj=raw as Record<string,unknown>\n  for(const k of Object.keys(obj)){\n    if(!allowedReconnectKeys.has(k))throw fail('INVALID_RECONNECT')\n  }\n  const read=(k:string)=>obj[k]","aceitar protótipo customizado e propriedade herdada em parseReconnectOptions"],
  ["postgres.mts","catch{throw fail('INVALID_RECONNECT')}\n  if(typeof connect!=='function')","catch(e){throw e}\n  if(typeof connect!=='function')","vazar erro de getter em parseReconnectOptions"],
  ["postgres.mts","if(onReconnect!==undefined&&typeof onReconnect!=='function')throw fail('INVALID_RECONNECT')","if(false)throw fail('INVALID_RECONNECT')","aceitar onReconnect não-função em parseReconnectOptions"],
  ["postgres.mts","Math.min(maxDelayMs,initialDelayMs*(2**Math.min(attempt-1,30)))","initialDelayMs*(2**Math.min(attempt-1,30))","omitir teto maxDelayMs no backoff exponencial"],
  ["postgres.mts","if(!failed)throw fail('SESSION_LOST')\n        }\n        if(!invalid.has(activeDb)){","throw fail('SESSION_LOST')\n        }\n        if(!invalid.has(activeDb)){","mascarar erro original quando UNLISTEN falha"],
  ["postgres.mts","if(!failed)throw fail('SESSION_LOST')\n          }\n        }\n      }\n    }\n  }","throw fail('SESSION_LOST')\n          }\n        }\n      }\n    }\n  }","mascarar erro original quando UNLOCK falha"],
  ["postgres.mts","if(listening)await query('/* k2:unlisten */ UNLISTEN '+schema)\n        }catch{\n          invalid.add(activeDb)\n          if(!failed)throw fail('SESSION_LOST')\n        }\n        if(!invalid.has(activeDb)){","if(listening)await query('/* k2:unlisten */ UNLISTEN '+schema)\n        }catch{\n          invalid.add(activeDb)\n          if(!failed)throw fail('SESSION_LOST')\n        }\n        if(true){","executar unlock após UNLISTEN falhar com conexão invalidada"],
  ["postgres.mts","await query('/* k2:listen */ LISTEN '+schema)\n        listening=true","// listen skipped","omitir LISTEN ao reconectar"],
  ["postgres.mts","(code==='ACK_UNKNOWN'&&invalid.has(current))","(code==='ACK_UNKNOWN')","retentar ACK_UNKNOWN sem perda de conexão"],
  ["postgres.mts","if(!recoverable)throw err\n          if(signal?.aborted)return","if(signal?.aborted)return\n          if(!recoverable)throw err","engolir erro não recuperável em abort concorrente"],
  ["postgres.mts","await closeClient(current)\n          if(current!==db)clients.delete(current)","if(current!==db)clients.delete(current)","não fechar cliente quebrado antes de reconectar"],
  ["postgres.mts","try{\n              reconnect.onReconnect?.(Object.freeze({\n                topic:s.topic,group,attempt:reconnectAttempt,delayMs:waitMs,reason\n              }))\n            }catch{}","reconnect.onReconnect?.(Object.freeze({\n                topic:s.topic,group,attempt:reconnectAttempt,delayMs:waitMs,reason\n              }))","deixar erro de onReconnect abortar reconexão"],
  ["postgres.mts","const rows=await query(`/* k2:read */","onHealthy?.();const rows=await query(`/* k2:read */","resetar reconnectAttempt antes de k2:read saudável"],
  ["postgres.mts","await sleepAbortable(waitMs,signal)\n            if(signal?.aborted)return","await sleepAbortable(waitMs,signal)","ignorar AbortSignal após backoff"],
  ["postgres.mts","if(isClient(nextDb)&&nextDb!==db&&!clients.has(nextDb))await closeClient(nextDb)","void nextDb","não fechar cliente retornado por connect() após abort"],
  ["postgres.mts","if(!isClient(nextDb))throw fail('INVALID_CLIENT')","if(false)throw fail('INVALID_CLIENT')","aceitar objeto inválido retornado por connect()"],
  ["postgres.mts","if(nextDb===db||clients.has(nextDb))throw fail('CLIENT_BUSY')","if(false)throw fail('CLIENT_BUSY')","permitir reusar cliente ocupado em connect()"],
  ["postgres.mts","if(invalid.has(nextDb))throw fail('INVALID_CLIENT')","if(false)throw fail('INVALID_CLIENT')","aceitar cliente já invalidado em connect()"],
  ["postgres.mts","try{producerFields=await confirmSource(schema,s)}\n              catch(e){check();throw e}","try{producerFields=await confirmSource(schema,s)}\n              catch{throw fail('INVALID_PAYLOAD',{eventId:id})}","mascarar erro de refresh como INVALID_PAYLOAD PG"],
  ["postgres.mts","if(isSource(current)&&isSource(next)&&current.table!==next.table){","if(false){","ignorar troca de tabela física em checkEvolution"],
  ["postgres.mts","if(code==='K2005')throw fail('BREAKING_CHANGE')","if(false)throw fail('BREAKING_CHANGE')","ocultar BREAKING_CHANGE em K2005"],
  ["postgres.mts","if(!Object.hasOwn(nxt.fields,field)){\n      issues.push(Object.freeze({code:'FIELD_REMOVED'","if(false){\n      issues.push(Object.freeze({code:'FIELD_REMOVED'","ignorar remoção de campo em checkEvolution"],
  ["postgres.mts","currentUnits[field]!==nextUnits[field]","false","ignorar troca de unidade em checkEvolution"],
  ["postgres.mts","!Object.is(currentSample[field],nextSample[field])","false","ignorar troca silenciosa de amostra em checkEvolution"],
  ["postgres.mts","if(!Object.hasOwn(cur.fields,field)){\n        issues.push(Object.freeze({code:'DEPLOY_ORDER'","if(false){\n        issues.push(Object.freeze({code:'DEPLOY_ORDER'","omitir alerta DEPLOY_ORDER em checkEvolution"],
  ["postgres.mts","if(rows[0]?.ok!==true)throw fail('PERMISSION_DENIED')","if(false)throw fail('PERMISSION_DENIED')","ignorar verificação de acesso por grupo PG"],
  ["postgres.mts","pg_catalog.pg_has_role(current_user,n.nspowner,'USAGE')","pg_catalog.pg_has_role(current_user,n.nspowner,'MEMBER')","usar MEMBER em vez de USAGE em confirmAccess"],
  ["postgres.mts","if(events.length&&!accessFresh){","if(false){","pular revalidação de acesso após repouso no listen"],
  ["postgres.mts","if(code==='42501')throw fail('PERMISSION_DENIED')","if(false)throw fail('PERMISSION_DENIED')","ocultar PERMISSION_DENIED em erro 42501"],
  ["postgres.mts","select contract from ${schema}.contract","select signature from ${schema}.meta","ler tabela meta privada no consumidor público"],
  ["postgres.mts","if(!live)return position!==before","if(!live)return rows.length>0","falso sucesso no cancelamento"],
  ["postgres.mts","if(last!==position){","if(false){","omitir confirmação no PostgreSQL"],
  ["postgres.mts","await handler({...data},id)","await handler(data,id)","reusar payload alterado na repetição"],
  ["postgres.mts","if(acquired?.ok!==true)","if(false)","ignorar trava do grupo"],
  ['k2-commit.mjs','assert.equal(row.positioned,n)','void row.positioned','ignorar posição fora do lote'],
  ['k2-commit.mjs','await all(pool,insert)','await all(pool,async c=>c.query(\'begin\'))','confirmar antes dos inserts'],
  ['k2-hold.mjs','deferrable initially deferred','deferrable initially immediate','antecipar trigger diferida'],
  ['k2-hold.mjs','assert.equal(head,previous+expected.length)','void head','ignorar divergência do contador'],
  ['k2-cursors.mjs','set pos=updates.newpos','set pos=updates.oldpos','cursor sem avanço'],
  ['k2-cursors.mjs','where pos>(select pos','where id>(select pos','usar id como posição'],
  ['engine.mjs','ORDER BY id ASC','ORDER BY id DESC','inverter ordem'],
  ['engine.mjs','cursor = excluded.cursor','cursor = cursors.cursor','congelar cursor'],
  ['engine.mjs',"typeof result?.then === 'function'",'false','aceitar Promise'],
  ['kit.mts','validate(data, true)','validate(data, false)','permitir campo desconhecido'],
  ['kit.mts','validate(payload, false);','','ignorar contrato na leitura'],
  ['replay.mjs','const destination = fakeDestination(mode);',
    "const destination = {charge(){throw Error('SENTINEL')}};",'destino sentinela'],
  ['replay.mjs',"if (mode === 'fixed' &&","if (false &&",'remover deduplicação'],
  ['scripts/replay.mjs','id !== undefined && row.id !== Number(id)','false','ignorar ID solicitado'],
  ['contracts.mjs','if (producer.sample[field] !== consumer.expected[field])','if (false)','ignorar exemplo'],
  ['contracts.mjs','for (const producer of producers)','for (const producer of producers.slice(-1))','ignorar produtor antigo'],
  ['contracts.mjs','if (!known.has(team))','if (false)','aceitar equipe sem contrato'],
  ['contracts.mjs',"return 'UNIT_MISMATCH';","return 'TYPE_MISMATCH';",'confundir unidade com tipo'],
  ['examples/contracts/safe/pagamentos/publish.mjs','amount:cents,','amount:cents/100,','publicar reais como centavos'],
  ['lab/store.mjs','this.#pending() >= this.#limit','this.#pending() > this.#limit','exceder limite de pendências'],
  ['lab/store.mjs','this.#reader = reader;','this.#reader = group;','compartilhar cursor'],
  ['lab/store.mjs','AND seq = (SELECT min(seq) FROM outbox)','','confirmar fora de ordem'],
  ['lab/store.mjs',"hook('between');","if (this.#outbox) db.exec('COMMIT'); hook('between'); if (this.#outbox) db.exec('BEGIN IMMEDIATE');",'separar commits'],
  ['lab/worker.mjs','Number(dedupe)','0','repetir efeito após perder resposta'],
  ['sdk.mts','{...data} as Payload<E>','{...payload} as Payload<E>','expor campos fora da projeção'],
  ['sdk.mts','if (result instanceof Promise) return result;','','abandonar rejeição assíncrona'],
  ['sdk.mts','{...data} as Payload<E>','data as Payload<E>','reutilizar dados alterados'],
  ['journal.mjs',"db.exec('ROLLBACK')","db.exec('COMMIT')",'confirmar transação abortada'],
  ['journal.mjs','open(path,true)','open(path,false)','criar banco ao diagnosticar'],
  ['examples/shop.mjs','receipt?.pedido !== dados.pedido || receipt.centavos !== dados.centavos','false','aceitar recibo divergente'],
  ['examples/recovery.mjs','centavos: valorCentavos','centavos: valorCentavos / 100','converter centavos legados para reais'],
  ['examples/recovery.mjs','id === 1 && changes === 1','false','omitir a perda de resposta'],
  ['examples/recovery.mjs','legacy.check(data)','legacy.check(data, false)','aceitar duas representações monetárias'],
  ['examples/pilot.mjs',"team !== 'estoque'",'true','esconder lacuna no inventário'],
  ['examples/pilot.mjs','api.consume(current, group','api.consume(legacy, group','entregar leitor que avança no legado'],
  ['scripts/pilot.mjs','assert.equal(actual.original,expected.original);','','ignorar alteração da origem'],
  ['scripts/pilot.mjs','assert.deepEqual(actual.contracts,expected.contracts);','','ignorar alteração nos arquivos de contrato']
]) {
  const dir = mkdtempSync(join(tmpdir(),'mutant-'));
  try {
    for (const entry of ['postgres.mts','pg-migration.mts','k2-commit.mjs','k2-hold.mjs','k2-cursors.mjs','engine.mjs','kit.mts','impact.mjs','examples','test','replay.mjs','scripts','contracts.mjs','lab','journal.mjs','sdk.mts','engine.d.mts','journal.d.mts','docs/cards']) cpSync(entry,join(dir,entry),{recursive:true});
    const path = join(dir,file);
    const source = readFileSync(path,'utf8');
    assert.equal(source.split(from).length,2,'Atualizar mutação: '+label);
    writeFileSync(path,source.replace(from,to));
    // Node 24.7 --check can parse .mts as JS if the first statement is a type.
    const syntaxFile=file.endsWith('.mts')?'check-mutant.mjs':file;
    if (syntaxFile!==file) writeFileSync(join(dir,syntaxFile),stripTypeScriptTypes(readFileSync(path,'utf8')));
    assert.equal(run(['--check',syntaxFile],dir).status,0,'Mutante inválido: '+label);
    const target = file==='postgres.mts' ? 'postgres' : file==='pg-migration.mts' ? 'pg-migration' : file==='k2-commit.mjs' ? 'commit' : file==='k2-hold.mjs' ? 'hold' : file==='k2-cursors.mjs' ? 'cursors' : file.endsWith('/pilot.mjs') ? 'pilot' : file==='examples/recovery.mjs' ? 'recovery' :
      file==='examples/shop.mjs' || (file==='journal.mjs' && from==='open(path,true)') ? 'events' :
      ['sdk.mts','journal.mjs'].includes(file) ? 'sdk' : file.startsWith('lab/') ? 'delivery' :
      file === 'contracts.mjs' ? 'contracts' : file.endsWith('/publish.mjs') ? 'producer' :
      file === 'engine.mjs' ? 'engine' : file === 'kit.mts' ? 'kit' :
      file === 'replay.mjs' ? 'regressions' : 'replay';
    const filter = target==='pilot' ? ['--test-name-pattern='+(
        from.startsWith('team') ? 'piloto prepara' : from.startsWith('api.consume') ? 'piloto verifica' :
        from.includes('original') ? 'piloto rejeita origem' : 'piloto rejeita bytes')] :
      target==='recovery' ? ['--test-name-pattern=preserva centavos|formato ambíguo'] :
      file==='examples/shop.mjs' ? ['--test-name-pattern=recibo divergente'] :
      target==='events' ? ['--test-name-pattern=doctor recusa'] :
      file==='journal.mjs' ? ['--test-name-pattern=confirma negócio'] :
      file === 'lab/store.mjs' ? ['--test-name-pattern=gravações|limita|cursores'] :
      file === 'lab/worker.mjs' ? ['--test-name-pattern=resposta perdida'] : [];
    const mutationsPg = file==='postgres.mts' && /operation' in input|raw\.length!==\(physical\?6:5\)|op!=='update'&&op!=='delete'|parsed\.operation!==\(s as Source\)\.operation|current\.operation!==next\.operation|sourceOperation!==next\.operation/.test(from);
    const typesPg = file==='postgres.mts' && /MIN_INT8|MAX_INT8|isBigIntValue|isNumericValue|isFieldValue|fieldKinds|checkSampleMap|propertyIsEnumerable|Object\.getPrototypeOf\(value\)\n  return proto===Object\.prototype|snap\[key\]=value|expected\[field\],nextSample/.test(from);
    const reconnectPg = file==='postgres.mts' && /allowedReconnectKeys|maxDelayMs<initialDelayMs|proto!==Object\.prototype|catch\{throw fail\('INVALID_RECONNECT'\)\}|onReconnect!==undefined|Math\.min\(maxDelayMs|if\(!failed\)throw fail\('SESSION_LOST'\)|if\(listening\)await query\('\/\* k2:unlisten|k2:listen \*\/ LISTEN|ACK_UNKNOWN'&&invalid|if\(!recoverable\)throw err|await closeClient\(current\)|reconnect\.onReconnect\?\.\(|const rows=await query\(`\/\* k2:read|sleepAbortable\(waitMs|nextDb!==db&&!clients\.has|!isClient\(nextDb\)|nextDb===db\|\|clients\.has|invalid\.has\(nextDb\)/.test(from);
    const resetPg = file==='postgres.mts' && /K2006|K2007|reset_done|RESET_UNKNOWN|previewResetToFloor|resetToFloor/.test(from);
    const retGapPg = file==='postgres.mts' && /RETENTION_GAP|BigInt\(floor\)/.test(from);
    const retPg = file==='postgres.mts' && /r\.id!==null|order by e\.pos|k2:retention/.test(from);
    const isoPg = file==='postgres.mts' && /PERMISSION_DENIED|USAGE|accessFresh|\.contract/.test(from);
    const evoPg = file==='postgres.mts' && /producerFields|isFinite|projected\[key\]|confirmSource|current\.table|K2005|nxt\.fields|currentUnits|currentSample|cur\.fields/.test(from);
    const testFiles = mutationsPg ? ['test/pg-mutations.test.mjs','test/pg-mutations-regressions.test.mjs']
      : typesPg ? ['test/pg-types.test.mjs','test/pg-types-regressions.test.mjs','test/pg-evolution.test.mjs','test/pg-evolution-regressions.test.mjs']
      : reconnectPg ? ['test/pg-reconnect.test.mjs','test/pg-reconnect-regressions.test.mjs']
      : resetPg ? ['test/pg-reset.test.mjs','test/pg-reset-regressions.test.mjs']
      : retGapPg ? ['test/pg-retention-regressions.test.mjs']
      : retPg ? ['test/pg-retention.test.mjs','test/pg-retention-regressions.test.mjs']
      : evoPg ? ['test/pg-evolution.test.mjs','test/pg-evolution-regressions.test.mjs','test/pg-types.test.mjs']
      : isoPg ? ['test/pg-isolation.test.mjs','test/pg-isolation-regressions.test.mjs']
      : file==='postgres.mts' ? ['test/postgres.test.mjs','test/pg-evolution.test.mjs','test/pg-types.test.mjs','test/pg-mutations.test.mjs','test/pg-mutations-regressions.test.mjs']
      : file==='pg-migration.mts' ? ['test/pg-migration.test.mjs','test/pg-isolation.test.mjs','test/pg-isolation-regressions.test.mjs','test/pg-evolution.test.mjs','test/pg-evolution-regressions.test.mjs','test/pg-retention.test.mjs','test/pg-retention-regressions.test.mjs','test/pg-reset.test.mjs','test/pg-reset-regressions.test.mjs','test/pg-types.test.mjs','test/pg-types-regressions.test.mjs','test/pg-mutations.test.mjs','test/pg-mutations-regressions.test.mjs']
      : ['test/'+target+'.test.mjs'];
    const mutant = run([...args.slice(0,-1),...filter,...testFiles],dir);
    const failures = mutant.stdout.split(/^not ok \d+ - /m).slice(1);
    assert.ok(mutant.status===1 && failures.length &&
      failures.every(f => /code: ['"]ERR_ASSERTION['"]/.test(f)) &&
      !/ETIMEDOUT|MODULE_NOT_FOUND|SyntaxError|ENOENT|EACCES|EPERM/.test(mutant.stdout),
      label+' sobreviveu ou falhou por outro motivo\n'+mutant.stdout);
    console.log('Mutação detectada:', label);
  } finally { rmSync(dir,{recursive:true,force:true,maxRetries:3}); }
}
