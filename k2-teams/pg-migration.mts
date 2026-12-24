type Source = {
  table:string
  topic:string
  owner:string
  fields:Readonly<Record<string,'number'|'string'|'boolean'>>
}

const identifier = /^[a-z][a-z0-9_]{0,62}$/
const types = {
  number:["int2","int4"],
  string:["text","varchar"],
  boolean:["bool"]
}

function columns(s:Pick<Source,'fields'>){
  const list = Object.entries(s.fields)
  if(list.length < 1 || list.length > 50 ||
    list.some(([name,kind])=>!identifier.test(name) || typeof kind!=='string' || !Object.hasOwn(types,kind))){
    throw TypeError('INVALID_SOURCE')
  }
  return list.sort(([a],[b])=>a<b?-1:a>b?1:0)
}

function publicParts(s:Omit<Source,'table'>){
  if(typeof s?.topic!=='string' || s.topic.length>48 || !/^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$/.test(s.topic) ||
    typeof s.owner!=='string' || !s.owner.trim() ||
    !s.fields || typeof s.fields!=='object' || Array.isArray(s.fields)){
    throw TypeError('INVALID_SOURCE')
  }
  return [1,s.topic,s.owner,columns(s)] as const
}

export function publicSignature(s:Omit<Source,'table'>):string {
  return JSON.stringify(publicParts(s))
}

export function signature(s:Source):string {
  if(typeof s?.table!=='string' || !identifier.test(s.table))throw TypeError('INVALID_SOURCE')
  const [format,topic,owner,fields]=publicParts(s)
  return JSON.stringify([format,s.table,topic,owner,fields])
}

// Execute in a dedicated transaction. The owner label is arbitrary text and
// must never participate directly in either SQL or PL/pgSQL quoting.
export function migration(input:Source):string {
  // Snapshot once so the names interpolated below are the names we validated.
  const source = {table:input?.table,topic:input?.topic,owner:input?.owner,fields:{...input?.fields}}
  const canonical = signature(source)
  const hex = Array.from(new TextEncoder().encode(canonical),b=>b.toString(16).padStart(2,'0')).join('')
  const channel = 'k2_'+source.topic
  const schema = '"'+channel+'"'
  const table = 'public."'+source.table+'"'
  const fields = columns(source)
  const checks = fields.map(([name,kind])=>{
    const allowed = types[kind].map(t=>"'pg_catalog."+t+"'::regtype").join(',')
    return "(attname='"+name+"' and atttypid in ("+allowed+"))"
  }).join(' or ')
  const projection = fields.map(([name])=>"'"+name+"', NEW.\""+name+"\"").join(', ')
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
    if not exists(
      select from pg_namespace n
        join pg_proc p on p.pronamespace=n.oid
        join pg_trigger t on t.tgfoid=p.oid
      where n.nspname='${channel}' and pg_get_userbyid(n.nspowner)=current_user
        and p.proname='capture' and not p.prosecdef and p.proowner=n.nspowner
        and t.tgrelid=target and t.tgname='${channel}' and t.tgenabled in ('O','A')
        and t.tgdeferrable and t.tginitdeferred and t.tgtype=5
    ) or (select count(*) from pg_class c join pg_namespace n on n.oid=c.relnamespace
      where n.nspname='${channel}' and c.relkind='r' and c.relowner=n.nspowner
        and c.relname in ('meta','head','events','progress'))<>4 then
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
  create table ${schema}.meta(signature text not null);
  create unique index single_meta on ${schema}.meta ((true));
  insert into ${schema}.meta values(expected);
  create table ${schema}.head(pos bigint not null check(pos>=0));
  create unique index single_head on ${schema}.head ((true));
  insert into ${schema}.head values(0);
  create table ${schema}.events(pos bigint primary key check(pos>0),payload jsonb not null);
  create table ${schema}.progress(name text primary key,pos bigint not null default 0 check(pos>=0));

  create function ${schema}.capture() returns trigger
    language plpgsql set search_path=pg_catalog,pg_temp as $capture$
    declare next_pos bigint;
    begin
      update ${schema}.head set pos=pos+1 returning pos into strict next_pos;
      insert into ${schema}.events(pos,payload) values(next_pos,jsonb_build_object(${projection}));
      perform pg_notify('${channel}','');
      return null;
    end;
    $capture$;
  revoke execute on function ${schema}.capture() from public;
  create constraint trigger ${schema} after insert on ${table}
    deferrable initially deferred for each row execute function ${schema}.capture();
end;
$install$;`
}
