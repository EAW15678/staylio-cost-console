-- Test only. No remote database links, source keys or new public endpoints.
insert into cost_workbench.vendor values
 ('zeely','Zeely','Corporate marketing','Creative plan and annual Booster'),
 ('soro','Soro SEO','Corporate marketing','Organic search and content'),
 ('invideo','InVideo.ai','Corporate marketing','Video plan, discounts and extra credits'),
 ('canva','Canva Business','Corporate marketing','Design seats'),
 ('heycatch','HeyCatch','Corporate marketing','Social scheduling');
create table cost_workbench.marketing_rate(
 vendor text references cost_workbench.vendor, reviewed date, valid_until date not null,
 kind text not null, monthly numeric(18,6) check(monthly>=0),note text not null,
 primary key(vendor,reviewed),check(valid_until>=reviewed));
create table cost_workbench.source_chunk(
 digest text check(digest ~ '^[0-9a-f]{64}$'), part int check(part between 0 and 499),
 body text not null, received timestamptz default now(),primary key(digest,part));
create table cost_workbench.feed_log(
 digest text primary key,edition text unique references cost_workbench.economics_releases,
 observed timestamptz not null, loaded timestamptz not null default now());
-- Independent point-in-time inputs stay dated until reconciled separately.
create table cost_workbench.evidence_feed(
 source text check(source in ('cash','campaigns')), observed timestamptz, first_day date not null,
 rows jsonb not null check(jsonb_typeof(rows)='array' and jsonb_array_length(rows)>0),
 primary key(source,observed),check(first_day<=(observed at time zone 'America/New_York')::date));
alter table cost_workbench.marketing_rate enable row level security;
alter table cost_workbench.source_chunk enable row level security;
alter table cost_workbench.feed_log enable row level security;
alter table cost_workbench.evidence_feed enable row level security;
revoke all on cost_workbench.marketing_rate,cost_workbench.source_chunk,cost_workbench.feed_log,cost_workbench.evidence_feed from public,anon,authenticated;

create function cost_workbench.finish_sync(signature text) returns text
language plpgsql set search_path='' as $$
declare raw text; doc jsonb; win jsonb; prior text; rev text; observed_at timestamptz;
 event_day date; k text; a jsonb; m cost_workbench.evidence_feed; c cost_workbench.evidence_feed;
begin
 lock table cost_workbench.economics_releases in share row exclusive mode;
 select edition into rev from cost_workbench.feed_log where digest=signature;
 if found then
  delete from cost_workbench.source_chunk where digest=signature;
  return rev;
 end if;
 select string_agg(body,'' order by part) into raw from cost_workbench.source_chunk where digest=signature;
 if raw is null or encode(sha256(convert_to(raw,'UTF8')),'hex')<>signature then
  raise exception 'Incomplete transfer'; end if;
 doc:=raw::jsonb;
 if (select count(*) from jsonb_object_keys(doc))<>14 or
 raw ~* '(@|://|[0-9a-f]{8}-([0-9a-f]{4}-){3}[0-9a-f]{12})' then raise exception 'Unsafe extract'; end if;
 foreach k in array array['window','check','props','entries','ads','audit','visits','reels','boosts','pmcs','budgets','pub','conversions','sources'] loop
  if jsonb_typeof(doc->k) is distinct from 'array' or jsonb_array_length(doc->k)=0 then
   raise exception 'Missing series %',k; end if;
 end loop;
 win:=doc#>'{window,0}';
 event_day:=(win->>'end')::date;
 observed_at:=(win->>'cutoff')::timestamptz;
 select edition into strict prior from cost_workbench.economics_releases order by published desc limit 1;
 if event_day is distinct from (observed_at at time zone 'America/New_York')::date
 or observed_at is null or observed_at not between now()-interval '2 hours' and now()+interval '5 minutes'
 or observed_at<=coalesce((select max(observed) from cost_workbench.feed_log),'-infinity'::timestamptz)
 or event_day<left(prior,10)::date or jsonb_array_length(doc->'window')<>1
 or coalesce(event_day-(win->>'deliveryEnd')::date,0) not between 1 and 3
 then raise exception 'Stale, future or out-of-order source'; end if;
 if exists (select from jsonb_array_elements(doc->'props') p group by p->>'name' having count(*)<>1 or p->>'name' is null)
 or exists (select from jsonb_array_elements(doc->'check') x group by x->>'name' having count(*)<>1)
 or exists (
  with sums as (select r->>'name' n,sum((r->>'n')::int) as events,sum((r->>'usd')::numeric) usd,
    sum((r->>'usd')::numeric) filter(where r->>'phase'='Launch') as launch,
    sum((r->>'usd')::numeric) filter(where (r->>'day')::date>=date '2026-12-01') as mtd
    from jsonb_array_elements(doc->'entries') r group by 1)
  select from sums s full join jsonb_array_elements(doc->'check') x on x->>'name'=s.n
   full join jsonb_array_elements(doc->'props') p on p->>'name'=s.n
   where p is null or x is null or s.n is null or s.events is distinct from (x->>'events')::int
   or s.usd is distinct from (x->>'usd')::numeric or s.launch is distinct from (x->>'launch')::numeric
   or s.mtd is distinct from (x->>'mtd')::numeric) then raise exception 'Property check failed'; end if;
 if exists (select from jsonb_array_elements(doc->'ads') r
  group by r->>'ad',r->>'platform',r->>'day' having count(*)>1)
 or exists(select from jsonb_array_elements(doc->'audit') r group by r->>'ad' having count(*)>1)
 or exists(select from jsonb_array_elements(doc->'ads') r
   where r->>'currency' is distinct from 'USD' or r->>'usd' is null or
   (r->>'day')::date not between (win->>'deliveryStart')::date and (win->>'deliveryEnd')::date)
 then raise exception 'Duplicate or invalid placement'; end if;
 with sums as (select r->>'name' property,r->>'ad' ad,min((r->>'day')::date) first_day,
  sum((r->>'usd')::numeric) daily from jsonb_array_elements(doc->'ads') r group by 1,2)
 select jsonb_agg(r||jsonb_build_object('daily',s.daily,'difference',s.daily-(r->>'control')::numeric))
 into a from jsonb_array_elements(doc->'audit') r full join sums s
 on s.property=r->>'property' and s.ad='Ad '||(r->>'ad')
 having bool_and(coalesce(r->>'currency'='USD' and r->>'last_day'=win->>'deliveryEnd'
 and (r->>'first_day')::date<=s.first_day and s.daily=(r->>'control')::numeric,false));
 if a is null then raise exception 'Ad series do not tie'; end if;
 foreach k in array array['forms','verified','accounts'] loop
  if (select sum((r->>k)::int) from jsonb_array_elements(doc->'sources') r)
    is distinct from (select sum((r->>k)::int) from jsonb_array_elements(doc->'conversions') r)
  then raise exception 'Attribution mismatch'; end if;
 end loop;
 select * into strict c from cost_workbench.evidence_feed where source='cash' order by observed desc limit 1;
 select * into strict m from cost_workbench.evidence_feed where source='campaigns' order by observed desc limit 1;
 win:=win||jsonb_build_object('start',c.first_day,'cashTime',c.observed,'readTime',m.observed,
  'spendStart',m.first_day,'spendEnd',(m.observed at time zone 'America/New_York')::date,
  'toolsTime',(select max(reviewed) from cost_workbench.marketing_rate));
 doc:=(doc-'window')||jsonb_build_object('info',jsonb_build_array(win),'campaigns',m.rows,'cash',c.rows,'audit',a);
 rev:=event_day::text||'.'||case when left(prior,10)=event_day::text then split_part(prior,'.',2)::int+1 else 1 end;
 insert into cost_workbench.economics_parts values(rev,0,doc);
 insert into cost_workbench.economics_releases(edition,pieces) values(rev,1);
 insert into cost_workbench.feed_log(digest,edition,observed) values(signature,rev,observed_at);
 delete from cost_workbench.source_chunk where digest=signature or received<now()-interval '1 day';
 return rev;
end $$;
revoke all on function cost_workbench.finish_sync(text) from public,anon,authenticated;
create or replace function cost_workbench.economics() returns jsonb
language plpgsql stable security definer set search_path='' as $$
declare chosen cost_workbench.economics_releases; payload jsonb;
begin
 if auth.uid() is null or not exists (
  select from cost_workbench.readers f join public.users u on u.id=f.subject
  where f.subject=auth.uid() and u.user_type='employee' and u.role='admin'
  and u.status='active' and u.disabled_at is null) then
  raise insufficient_privilege using message='Cost Console access required'; end if;
 select * into strict chosen from cost_workbench.economics_releases order by published desc limit 1;
 if (select count(*) from cost_workbench.economics_parts where edition=chosen.edition)<>chosen.pieces
 then raise exception 'Incomplete reporting extract'; end if;
 select jsonb_object_agg(k,items) into payload from
 (select k,jsonb_agg(entry order by p.part,ord) items
 from cost_workbench.economics_parts p cross join lateral jsonb_each(p.content) as x(k,arr)
 cross join lateral jsonb_array_elements(x.arr) with ordinality as i(entry,ord)
 where p.edition=chosen.edition group by k) a;
 return payload || jsonb_build_object('edition',chosen.edition,'loaded',chosen.published,
 'vendors',(select jsonb_agg(v order by v.label) from cost_workbench.vendor v),
 'bills',(select jsonb_agg(b order by b.paid desc) from cost_workbench.bills b),
 'controls',(select jsonb_agg(c order by c.checked_at desc) from cost_workbench.control c),
 'cycles',(select jsonb_agg(c) from cost_workbench.cycles c),
 'audit',coalesce(payload->'audit',(select jsonb_agg(a) from cost_workbench.ad_audit a)),
 'marketing',(select jsonb_agg(t order by label) from (
   select distinct on (r.vendor) r.vendor,v.label,r.kind,
    case when (payload#>>'{info,0,end}')::date<r.valid_until then r.monthly end monthly,
    case when (payload#>>'{info,0,end}')::date>=r.valid_until then 'Renewal needs verification. ' else '' end||r.note note
   from cost_workbench.marketing_rate r join cost_workbench.vendor v on v.code=r.vendor
   order by r.vendor,r.reviewed desc) t));
end $$;
