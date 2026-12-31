export type CaptureOperation = 'insert'|'update'|'delete'
type Source = {
  table:string
  topic:string
  owner:string
  fields:Readonly<Record<string,'number'|'string'|'boolean'|'bigint'|'numeric'>>
  operation?:CaptureOperation
}
const operations = {
  insert:{event:'insert',tgtype:5,record:'NEW'},
  update:{event:'update',tgtype:17,record:'NEW'},
  delete:{event:'delete',tgtype:9,record:'OLD'}
} as const
export type PruneOptions = {
  readonly keep?:number|bigint|string
  readonly before?:number|bigint|string
  readonly force?:boolean
}

const MAX_INT8 = 9223372036854775807n
const identifier = /^[a-z][a-z0-9_]{0,62}$/
const groupPattern = /^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,95}$/
const reservedRoles = new Set(['public','current_user','session_user','current_role','none'])
const types = {
  number:["int2","int4"],
  string:["text","varchar"],
  boolean:["bool"],
  bigint:["int8"],
  numeric:["numeric"]
} as const

function fail(code:string){
  return Object.assign(TypeError(code),{code})
}

function toHex(text:string){
  return Array.from(new TextEncoder().encode(text),b=>b.toString(16).padStart(2,'0')).join('')
}

function checkGroup(group:string){
  if(typeof group!=='string' || !groupPattern.test(group))throw fail('INVALID_GROUP')
}

function checkRole(role:string){
  if(typeof role!=='string' || !identifier.test(role) || reservedRoles.has(role))throw fail('INVALID_ROLE')
}

function parseNonNegInt8(value:unknown):bigint {
  if(typeof value==='number'){
    if(!Number.isSafeInteger(value) || value<0)throw fail('INVALID_PRUNE')
    return BigInt(value)
  }
  if(typeof value==='bigint'){
    if(value<0n || value>MAX_INT8)throw fail('INVALID_PRUNE')
    return value
  }
  if(typeof value==='string'){
    if(!/^(0|[1-9][0-9]*)$/.test(value))throw fail('INVALID_PRUNE')
    const n = BigInt(value)
    if(n>MAX_INT8)throw fail('INVALID_PRUNE')
    return n
  }
  throw fail('INVALID_PRUNE')
}

const allowedPruneKeys = new Set(['force','keep','before'])
function parsePruneOptions(options?:PruneOptions){
  if(options===undefined)return {force:false,keep:undefined as bigint|undefined,before:undefined as bigint|undefined}
  if(!options || typeof options!=='object' || Array.isArray(options))throw fail('INVALID_PRUNE')
  for(const k of Object.keys(options)){
    if(!allowedPruneKeys.has(k))throw fail('INVALID_PRUNE')
  }
  const rawForce = options.force
  const rawKeep = options.keep
  const rawBefore = options.before
  if(rawForce!==undefined && typeof rawForce!=='boolean')throw fail('INVALID_PRUNE')
  const force = rawForce ?? false
  const keep = rawKeep===undefined ? undefined : parseNonNegInt8(rawKeep)
  const before = rawBefore===undefined ? undefined : parseNonNegInt8(rawBefore)
  if(force && keep===undefined && before===undefined)throw fail('INVALID_PRUNE')
  return {force,keep,before}
}

function columns(s:Pick<Source,'fields'>){
  const list = Object.entries(s.fields)
  if(list.length < 1 || list.length > 50 ||
    list.some(([name,kind])=>!identifier.test(name) || typeof kind!=='string' || !Object.hasOwn(types,kind))){
    throw fail('INVALID_SOURCE')
  }
  return list.sort(([a],[b])=>a<b?-1:a>b?1:0)
}

function parseOperation(op:unknown):CaptureOperation {
  if(op===undefined)return 'insert'
  if(typeof op!=='string' || !Object.hasOwn(operations,op))throw fail('INVALID_SOURCE')
  return op as CaptureOperation
}

function readBaseSource(input:Omit<Source,'table'> & {table?:string},withTable:boolean){
  if(!input || typeof input!=='object' || Array.isArray(input))throw fail('INVALID_SOURCE')
  let table:string|undefined,topic:string,owner:string,rawFields:Source['fields'],rawOperation:unknown
  try{
    if(withTable)table=input.table
    topic=input.topic
    owner=input.owner
    rawFields=input.fields
    if('operation' in input){
      if(!Object.hasOwn(input,'operation') || !Object.prototype.propertyIsEnumerable.call(input,'operation')){
        throw fail('INVALID_SOURCE')
      }
      rawOperation=input.operation
    }
  }catch{throw fail('INVALID_SOURCE')}
  if(!rawFields || typeof rawFields!=='object' || Array.isArray(rawFields))throw fail('INVALID_SOURCE')
  let fields:Source['fields']
  try{fields={...rawFields}}catch{throw fail('INVALID_SOURCE')}
  const operation=parseOperation(rawOperation)
  return {table,topic,owner,fields,operation}
}

function publicParts(s:{topic:string,owner:string,fields:Source['fields'],operation:CaptureOperation}){
  if(typeof s.topic!=='string' || s.topic.length>48 || !/^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$/.test(s.topic) ||
    typeof s.owner!=='string' || !s.owner.trim() ||
    !s.fields || typeof s.fields!=='object' || Array.isArray(s.fields)){
    throw fail('INVALID_SOURCE')
  }
  const sorted=columns(s)
  if(s.operation==='insert')return [1,s.topic,s.owner,sorted] as const
  return [2,s.topic,s.owner,sorted,s.operation] as const
}

export function publicSignature(s:Omit<Source,'table'>):string {
  return JSON.stringify(publicParts(readBaseSource(s,false)))
}

function formatSignature(source:{table:string|undefined,topic:string,owner:string,fields:Source['fields'],operation:CaptureOperation}):string {
  if(typeof source.table!=='string' || !identifier.test(source.table))throw fail('INVALID_SOURCE')
  const parts=publicParts(source)
  if(source.operation==='insert'){
    const [format,topic,owner,fields]=parts
    return JSON.stringify([format,source.table,topic,owner,fields])
  }
  const [format,topic,owner,fields,operation]=parts
  return JSON.stringify([format,source.table,topic,owner,fields,operation])
}

export function signature(s:Source):string {
  return formatSignature(readBaseSource(s,true))
}

function snapshotSource(input:Source){
  const raw=readBaseSource(input,true)
  const canonical=formatSignature(raw)
  const source={table:raw.table as string,topic:raw.topic,owner:raw.owner,fields:raw.fields,operation:raw.operation}
  return {
    source,
    operation:source.operation,
    opMeta:operations[source.operation],
    canonical,
    hex:toHex(canonical),
    channel:'k2_'+source.topic,
    schema:'"k2_'+source.topic+'"'
  }
}

function sourceParts(input:Source){
  const snap = snapshotSource(input)
  const rec = snap.opMeta.record
  const table = 'public."'+snap.source.table+'"'
  const fields = columns(snap.source)
  const checks = fields.map(([name,kind])=>{
    const allowed = types[kind].map(t=>"'pg_catalog."+t+"'::regtype").join(',')
    return "(attname='"+name+"' and atttypid in ("+allowed+"))"
  }).join(' or ')
  const projection = fields.map(([name,kind])=>
    kind==='bigint'||kind==='numeric'
      ?"'"+name+"', ("+rec+".\""+name+"\")::pg_catalog.text"
      :"'"+name+"', "+rec+".\""+name+"\""
  ).join(', ')
  const guards = fields.filter(([,kind])=>kind==='numeric').map(([name])=>
    `      if (${rec}."${name}")::pg_catalog.text in ('NaN','Infinity','-Infinity') then\n        raise exception using errcode='22P02', message='INVALID_NUMERIC';\n      end if;`
  )
  const numericGuards = guards.length ? '\n'+guards.join('\n') : ''
  return {...snap,table,fields,checks,projection,numericGuards}
}

function ownerPermissionCheck(channel:string){
  return `if not exists(select from pg_namespace where nspname='${channel}' and pg_get_userbyid(nspowner)=current_user) then
    raise exception using errcode='42501', message='PERMISSION_DENIED';
  end if;`
}

function sixTablesCheck(channel:string){
  return `(select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='${channel}' and c.relkind='r' and c.relowner=n.nspowner
        and c.relname in ('meta','head','events','progress','consumers','resets'))<>6`
}

function resetsColumnsCheck(channel:string){
  return `(select count(*) from pg_attribute a join pg_class c on c.oid=a.attrelid join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='${channel}' and c.relname='resets' and a.attnum>0 and not a.attisdropped and a.attnotnull and (
        (a.attname='grp' and a.atttypid='pg_catalog.text'::regtype) or
        (a.attname='from_pos' and a.atttypid='pg_catalog.int8'::regtype) or
        (a.attname='to_pos' and a.atttypid='pg_catalog.int8'::regtype) or
        (a.attname='skipped' and a.atttypid='pg_catalog.int8'::regtype) or
        (a.attname='reset_at' and a.atttypid='pg_catalog.timestamptz'::regtype) or
        (a.attname='reset_by' and a.atttypid='pg_catalog.name'::regtype)
      ))<>6`
}

// Execute in a dedicated transaction. The owner label is arbitrary text and
// must never participate directly in either SQL or PL/pgSQL quoting.
export function migration(input:Source):string {
  // Snapshot once so the names interpolated below are the names we validated.
  const {opMeta,hex,channel,schema,table,fields,checks,projection,numericGuards} = sourceParts(input)
  return `set local search_path = pg_catalog, pg_temp;
do $install$
declare
  expected text := convert_from(decode('${hex}','hex'),'UTF8');
  target oid := to_regclass('${table}');
begin
  if not exists(select from pg_class where oid=target and relkind='r'
                and relpersistence='p' and not relispartition) then
    raise exception using errcode='K2001', message='INVALID_TABLE';
  end if;
  lock table ${table} in access share mode;
  if (select count(*) from pg_attribute where attrelid=target
      and attnum>0 and not attisdropped and attnotnull and (${checks})) <> ${fields.length} then
    raise exception using errcode='K2002', message='INVALID_COLUMNS';
  end if;

  if exists(select from pg_namespace where nspname='${channel}') then
    ${ownerPermissionCheck(channel)}
    if not exists(
      select from pg_namespace n
        join pg_proc p on p.pronamespace=n.oid
        join pg_trigger t on t.tgfoid=p.oid
      where n.nspname='${channel}' and pg_get_userbyid(n.nspowner)=current_user
        and p.proname='capture' and p.prosecdef and p.proowner=n.nspowner
        and coalesce(p.proconfig,array[]::text[]) @> array['search_path=pg_catalog']
        and t.tgrelid=target and t.tgname='${channel}' and t.tgenabled in ('O','A')
        and t.tgdeferrable and t.tginitdeferred and t.tgtype=${opMeta.tgtype}
    ) or ${sixTablesCheck(channel)}
      or (select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='${channel}' and c.relkind='r' and c.relrowsecurity
        and c.relname in ('progress','consumers'))<>2
      or not exists(select from pg_class c join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='${channel}' and c.relkind='v' and c.relowner=n.nspowner
        and c.relname='contract'
        and coalesce(c.reloptions,array[]::text[]) @> array['security_invoker=false'])
      or not exists(select from pg_attribute a join pg_class c on c.oid=a.attrelid join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='${channel}' and c.relname='head' and a.attname='floor'
        and a.atttypid='pg_catalog.int8'::regtype and a.attnotnull and not a.attisdropped)
      or ${resetsColumnsCheck(channel)} then
      raise exception using errcode='K2003', message='SOURCE_CONFLICT';
    end if;
    if (select signature from ${schema}.meta) is distinct from expected then
      raise exception using errcode='K2003', message='SOURCE_CONFLICT';
    end if;
    return;
  end if;
  if exists(select from pg_trigger where tgrelid=target and tgname='${channel}') then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;

  create schema ${schema};
  revoke all on schema ${schema} from public;
  create table ${schema}.meta(signature text not null);
  create unique index single_meta on ${schema}.meta ((true));
  insert into ${schema}.meta values(expected);
  create view ${schema}.contract with (security_invoker = false) as
    select (signature::jsonb - 1) as contract from ${schema}.meta;
  create table ${schema}.head(pos bigint not null check(pos>=0),floor bigint not null default 0 check(floor>=0 and floor<=pos));
  create unique index single_head on ${schema}.head ((true));
  insert into ${schema}.head(pos,floor) values(0,0);
  create table ${schema}.events(pos bigint primary key check(pos>0),payload jsonb not null);
  create table ${schema}.progress(name text primary key,pos bigint not null default 0 check(pos>=0));
  create table ${schema}.consumers(group_name text not null,role_name name not null,primary key(group_name,role_name));
  create table ${schema}.resets(
    id bigint generated always as identity primary key,
    grp text not null,
    from_pos bigint not null check(from_pos>=0),
    to_pos bigint not null check(to_pos>from_pos),
    skipped bigint not null check(skipped=to_pos-from_pos),
    reset_at timestamp with time zone not null default pg_catalog.now(),
    reset_by name not null default current_user
  );
  create index resets_grp_idx on ${schema}.resets(grp, id);
  revoke all on all tables in schema ${schema} from public;
  alter table ${schema}.consumers enable row level security;
  create policy own_grant on ${schema}.consumers for select
    using (exists(select 1 from pg_catalog.pg_roles r
      where r.rolname=role_name and pg_catalog.pg_has_role(current_user,r.oid,'USAGE')));
  alter table ${schema}.progress enable row level security;
  create policy group_access on ${schema}.progress for all
    using (exists(select 1 from ${schema}.consumers c
      join pg_catalog.pg_roles r on r.rolname=c.role_name
      where c.group_name=name and pg_catalog.pg_has_role(current_user,r.oid,'USAGE')))
    with check (exists(select 1 from ${schema}.consumers c
      join pg_catalog.pg_roles r on r.rolname=c.role_name
      where c.group_name=name and pg_catalog.pg_has_role(current_user,r.oid,'USAGE')));

  -- search_path = pg_catalog keeps functions/operators safe; always schema-qualify tables and non-keyword types.
  create function ${schema}.capture() returns trigger
    language plpgsql security definer set search_path = pg_catalog as $capture$
    declare next_pos bigint;
    begin${numericGuards}
      update ${schema}.head set pos=pos+1 returning pos into strict next_pos;
      insert into ${schema}.events(pos,payload) values(next_pos,pg_catalog.jsonb_build_object(${projection}));
      perform pg_catalog.pg_notify('${channel}','');
      return null;
    end;
    $capture$;
  revoke execute on function ${schema}.capture() from public;
  create constraint trigger ${schema} after ${opMeta.event} on ${table}
    deferrable initially deferred for each row execute function ${schema}.capture();
end;
$install$;`
}

export function grantConsumer(input:Source,group:string,role:string):string {
  const {hex,channel,schema} = snapshotSource(input)
  checkGroup(group)
  checkRole(role)
  const groupHex = toHex(group)
  const roleIdent = '"'+role+'"'
  return `set local search_path = pg_catalog, pg_temp;
do $grant$
declare
  expected text := convert_from(decode('${hex}','hex'),'UTF8');
  target_group text := convert_from(decode('${groupHex}','hex'),'UTF8');
begin
  if not exists(select from pg_namespace where nspname='${channel}') then
    raise exception using errcode='3F000', message='NOT_INSTALLED';
  end if;
  ${ownerPermissionCheck(channel)}
  if ${sixTablesCheck(channel)}
     or not exists(select from pg_class c join pg_namespace n on n.oid=c.relnamespace
       where n.nspname='${channel}' and c.relkind='v' and c.relowner=n.nspowner
         and c.relname='contract')
     or (select signature from ${schema}.meta) is distinct from expected then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;
  if not exists(select from pg_catalog.pg_roles where rolname='${role}')
     or '${role}' = current_user then
    raise exception using errcode='K2004', message='INVALID_ROLE';
  end if;
  lock table ${schema}.consumers in share row exclusive mode;
  grant usage on schema ${schema} to ${roleIdent};
  grant select on ${schema}.contract, ${schema}.head, ${schema}.events, ${schema}.consumers to ${roleIdent};
  grant select, insert, update on ${schema}.progress to ${roleIdent};
  insert into ${schema}.consumers(group_name,role_name) values(target_group,'${role}')
    on conflict (group_name,role_name) do nothing;
end;
$grant$;`
}

export function revokeConsumer(input:Source,group:string,role:string):string {
  const {hex,channel,schema} = snapshotSource(input)
  checkGroup(group)
  checkRole(role)
  const groupHex = toHex(group)
  const roleIdent = '"'+role+'"'
  return `set local search_path = pg_catalog, pg_temp;
do $revoke$
declare
  expected text := convert_from(decode('${hex}','hex'),'UTF8');
  target_group text := convert_from(decode('${groupHex}','hex'),'UTF8');
begin
  if not exists(select from pg_namespace where nspname='${channel}') then
    raise exception using errcode='3F000', message='NOT_INSTALLED';
  end if;
  ${ownerPermissionCheck(channel)}
  if ${sixTablesCheck(channel)}
     or (select signature from ${schema}.meta) is distinct from expected then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;
  if not exists(select from pg_catalog.pg_roles where rolname='${role}')
     or '${role}' = current_user then
    raise exception using errcode='K2004', message='INVALID_ROLE';
  end if;
  lock table ${schema}.consumers in share row exclusive mode;
  delete from ${schema}.consumers where group_name=target_group and role_name='${role}';
  if not exists(select 1 from ${schema}.consumers where role_name='${role}') then
    revoke all on all tables in schema ${schema} from ${roleIdent};
    revoke usage on schema ${schema} from ${roleIdent};
  end if;
end;
$revoke$;`
}

// Execute in a dedicated transaction to evolve an installed topic additively.
export function evolution(input:Source):string {
  const {operation,opMeta,hex,channel,schema,table,fields,checks,projection,numericGuards} = sourceParts(input)
  const opCheck = operation==='insert' ? '' : '\n     or current_sig->5 is distinct from next_sig->5'
  return `set local search_path = pg_catalog, pg_temp;
do $evolve$
declare
  expected text := convert_from(decode('${hex}','hex'),'UTF8');
  next_sig jsonb := expected::jsonb;
  current_sig jsonb;
  target oid := to_regclass('${table}');
begin
  if not exists(select from pg_class where oid=target and relkind='r'
                and relpersistence='p' and not relispartition) then
    raise exception using errcode='K2001', message='INVALID_TABLE';
  end if;
  lock table ${table} in share mode;
  if (select count(*) from pg_attribute where attrelid=target
      and attnum>0 and not attisdropped and attnotnull and (${checks})) <> ${fields.length} then
    raise exception using errcode='K2002', message='INVALID_COLUMNS';
  end if;
  if not exists(select from pg_namespace where nspname='${channel}') then
    raise exception using errcode='3F000', message='NOT_INSTALLED';
  end if;
  ${ownerPermissionCheck(channel)}
  if not exists(
    select from pg_namespace n
      join pg_proc p on p.pronamespace=n.oid
    where n.nspname='${channel}' and pg_get_userbyid(n.nspowner)=current_user
      and p.proname='capture' and p.prosecdef and p.proowner=n.nspowner
      and coalesce(p.proconfig,array[]::text[]) @> array['search_path=pg_catalog']
  ) or ${sixTablesCheck(channel)}
    or (select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='${channel}' and c.relkind='r' and c.relrowsecurity
      and c.relname in ('progress','consumers'))<>2
    or not exists(select from pg_class c join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='${channel}' and c.relkind='v' and c.relowner=n.nspowner
      and c.relname='contract'
      and coalesce(c.reloptions,array[]::text[]) @> array['security_invoker=false'])
    or not exists(select from pg_attribute a join pg_class c on c.oid=a.attrelid join pg_namespace n on n.oid=c.relnamespace
    where n.nspname='${channel}' and c.relname='head' and a.attname='floor'
      and a.atttypid='pg_catalog.int8'::regtype and a.attnotnull and not a.attisdropped) then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;

  lock table ${schema}.meta in exclusive mode;
  select signature::jsonb into strict current_sig from ${schema}.meta;
  if current_sig->0 is distinct from next_sig->0
     or current_sig->1 is distinct from next_sig->1
     or current_sig->2 is distinct from next_sig->2
     or current_sig->3 is distinct from next_sig->3${opCheck}
     or exists(
       select 1 from pg_catalog.jsonb_array_elements(current_sig->4) cur(pair)
       where not exists(
         select 1 from pg_catalog.jsonb_array_elements(next_sig->4) nxt(pair)
         where nxt.pair->>0 = cur.pair->>0 and nxt.pair->>1 = cur.pair->>1
       )
     ) then
    raise exception using errcode='K2005', message='BREAKING_CHANGE';
  end if;
  if not exists(
    select from pg_namespace n
      join pg_proc p on p.pronamespace=n.oid
      join pg_trigger t on t.tgfoid=p.oid
    where n.nspname='${channel}' and p.proname='capture' and p.proowner=n.nspowner
      and t.tgrelid=target and t.tgname='${channel}' and t.tgenabled in ('O','A')
      and t.tgdeferrable and t.tginitdeferred and t.tgtype=${opMeta.tgtype}
  ) then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;
  if current_sig = next_sig then
    return;
  end if;

  -- search_path = pg_catalog keeps functions/operators safe; always schema-qualify tables and non-keyword types.
  create or replace function ${schema}.capture() returns trigger
    language plpgsql security definer set search_path = pg_catalog as $capture$
    declare next_pos bigint;
    begin${numericGuards}
      update ${schema}.head set pos=pos+1 returning pos into strict next_pos;
      insert into ${schema}.events(pos,payload) values(next_pos,pg_catalog.jsonb_build_object(${projection}));
      perform pg_catalog.pg_notify('${channel}','');
      return null;
    end;
    $capture$;
  revoke execute on function ${schema}.capture() from public;
  update ${schema}.meta set signature = expected;
end;
$evolve$;`
}

// Execute in a dedicated transaction to prune historical events safely or forcibly.
export function pruneEvents(input:Source,options?:PruneOptions):string {
  const {hex,channel,schema} = snapshotSource(input)
  const {force,keep,before} = parsePruneOptions(options)
  const safeDecl = force ? '' : '\n  safe_limit bigint;'
  const consumersLock = force ? '' : `\n  lock table ${schema}.consumers in share mode;`
  const keepClause = keep===undefined ? ''
    : `\n  candidate := least(candidate, case when current_pos > ${keep}::bigint then current_pos - ${keep}::bigint else 0::bigint end);`
  const beforeClause = before===undefined ? ''
    : `\n  candidate := least(candidate, ${before}::bigint);`
  const safeBlock = force ? '' : `
  select min(eff_pos) into safe_limit from (
    select pos as eff_pos from ${schema}.progress
    union all
    select coalesce(p.pos, 0::bigint) as eff_pos
    from ${schema}.consumers c
    left join ${schema}.progress p on p.name = c.group_name
  ) active_groups;
  if safe_limit is null then
    return;
  end if;
  candidate := least(candidate, safe_limit);`
  const forceNotify = force ? `\n  perform pg_catalog.pg_notify('${channel}','');` : ''
  return `set local search_path = pg_catalog, pg_temp;
do $prune$
declare
  expected text := convert_from(decode('${hex}','hex'),'UTF8');
  current_pos bigint;
  current_floor bigint;
  candidate bigint;
  deleted_rows bigint;${safeDecl}
begin
  perform pg_catalog.set_config('k2.pruned','0',true);
  if not exists(select from pg_namespace where nspname='${channel}') then
    raise exception using errcode='3F000', message='NOT_INSTALLED';
  end if;
  ${ownerPermissionCheck(channel)}
  if ${sixTablesCheck(channel)}
     or not exists(select from pg_attribute a join pg_class c on c.oid=a.attrelid join pg_namespace n on n.oid=c.relnamespace
       where n.nspname='${channel}' and c.relname='head' and a.attname='floor'
         and a.atttypid='pg_catalog.int8'::regtype and a.attnotnull and not a.attisdropped) then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;
  lock table ${schema}.meta in share mode;
  if (select signature from ${schema}.meta) is distinct from expected then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;${consumersLock}
  select pos, floor into strict current_pos, current_floor from ${schema}.head for update;
  candidate := current_pos;${keepClause}${beforeClause}${safeBlock}
  if candidate <= current_floor then
    return;
  end if;
  delete from ${schema}.events where pos > current_floor and pos <= candidate;
  get diagnostics deleted_rows = row_count;
  update ${schema}.head set floor = candidate;
  perform pg_catalog.set_config('k2.pruned',deleted_rows::text,true);${forceNotify}
end;
$prune$;`
}

// Execute in a dedicated transaction to advance a lagged group's cursor to head.floor with an audit record.
export function resetCursorToFloor(input:Source,group:string):string {
  const {hex,channel,schema,source} = snapshotSource(input)
  checkGroup(group)
  const groupHex = toHex(group)
  const lockKeyHex = toHex(JSON.stringify([source.topic,group]))
  return `set local search_path = pg_catalog, pg_temp;
do $reset$
declare
  expected text := convert_from(decode('${hex}','hex'),'UTF8');
  target_group text := convert_from(decode('${groupHex}','hex'),'UTF8');
  lock_key text := convert_from(decode('${lockKeyHex}','hex'),'UTF8');
  current_floor bigint;
  current_pos bigint;
  skipped_count bigint;
  updated_rows bigint;
begin
  if not exists(select from pg_namespace where nspname='${channel}') then
    raise exception using errcode='3F000', message='NOT_INSTALLED';
  end if;
  ${ownerPermissionCheck(channel)}
  if ${sixTablesCheck(channel)}
     or not exists(select from pg_attribute a join pg_class c on c.oid=a.attrelid join pg_namespace n on n.oid=c.relnamespace
       where n.nspname='${channel}' and c.relname='head' and a.attname='floor'
         and a.atttypid='pg_catalog.int8'::regtype and a.attnotnull and not a.attisdropped)
     or ${resetsColumnsCheck(channel)} then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;
  lock table ${schema}.meta in share mode;
  if (select signature from ${schema}.meta) is distinct from expected then
    raise exception using errcode='K2003', message='SOURCE_CONFLICT';
  end if;
  if not pg_catalog.pg_try_advisory_xact_lock(pg_catalog.hashtextextended(lock_key, 0)) then
    raise exception using errcode='K2006', message='GROUP_BUSY';
  end if;
  select floor into strict current_floor from ${schema}.head for share;
  select pos into current_pos from ${schema}.progress where name = target_group for update;
  if not found then
    if not exists(select 1 from ${schema}.consumers where group_name = target_group) then
      raise exception using errcode='K2007', message='UNKNOWN_GROUP';
    end if;
    current_pos := 0;
  end if;
  if current_pos >= current_floor then
    perform pg_catalog.set_config('k2.reset_from', current_pos::text, true);
    perform pg_catalog.set_config('k2.reset_to', current_pos::text, true);
    perform pg_catalog.set_config('k2.reset_skipped', '0', true);
    perform pg_catalog.set_config('k2.reset_done', 'false', true);
    return;
  end if;
  skipped_count := current_floor - current_pos;
  insert into ${schema}.progress(name, pos) values (target_group, current_floor)
    on conflict (name) do update set pos = excluded.pos where ${schema}.progress.pos < excluded.pos;
  get diagnostics updated_rows = row_count;
  if updated_rows <> 1 then
    raise exception using errcode='K2006', message='GROUP_BUSY';
  end if;
  insert into ${schema}.resets(grp, from_pos, to_pos, skipped)
    values (target_group, current_pos, current_floor, skipped_count);
  perform pg_catalog.set_config('k2.reset_from', current_pos::text, true);
  perform pg_catalog.set_config('k2.reset_to', current_floor::text, true);
  perform pg_catalog.set_config('k2.reset_skipped', skipped_count::text, true);
  perform pg_catalog.set_config('k2.reset_done', 'true', true);
end;
$reset$;`
}
