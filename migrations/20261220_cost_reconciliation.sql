-- Test reconciliation. Keep all customer data and matched vendor records private.
create table cost_workbench.reviewed_usage(
 vendor text references cost_workbench.vendor, meter text, property text,
 attempts int not null check(attempts>0), recorded_units numeric not null,
 corrected_units numeric not null check(corrected_units>=0), recorded_usd numeric not null,
 corrected_usd numeric not null check(corrected_usd>=0),
 primary key(vendor,meter,property));
alter table cost_workbench.reviewed_usage enable row level security;
revoke all on cost_workbench.reviewed_usage from public,anon,authenticated;

create function cost_workbench.settle(doc jsonb) returns jsonb
language plpgsql set search_path='' as $$
declare items jsonb; films jsonb;
begin
 if exists(select from jsonb_array_elements(doc->'entries') r
    where not (r ?& array['classification','unpriced','meter','job']) or r ?| array['sourceUsd','adjustment','sourceUnits'])
 or exists(select from jsonb_array_elements(doc->'reels') r where r ?| array['sourceUsd','adjustment'])
 then raise exception 'Require classified, original cost data'; end if;

 -- A correction has to match the original batch exactly, even after job numbers change.
 if exists(select from cost_workbench.reviewed_usage u
    left join lateral jsonb_array_elements(doc->'entries') r on
      (r->>'vendor',r->>'meter',r->>'name')=(u.vendor,u.meter,u.property)
    where exists(select from jsonb_array_elements(doc->'props') p where p->>'name'=u.property)
    group by u.vendor,u.meter,u.property
    having count(r)<>1 or not bool_and(coalesce((r->>'n')::int=u.attempts and
      (r->>'units')::numeric=u.recorded_units and (r->>'usd')::numeric=u.recorded_usd
      and r->>'classification'='priced',false)))
 then raise exception 'Recheck changed provider batch'; end if;

 select jsonb_agg(case when u.vendor is null then r else
   r||jsonb_build_object('sourceUsd',r->>'usd','sourceUnits',r->>'units',
    'adjustment',u.corrected_usd-u.recorded_usd,'usd',u.corrected_usd::text,
    'units',u.corrected_units::text) end order by pos)
 into items from jsonb_array_elements(doc->'entries') with ordinality x(r,pos)
 left join cost_workbench.reviewed_usage u on
 (r->>'vendor',r->>'meter',r->>'name')=(u.vendor,u.meter,u.property);

 if exists(select from jsonb_array_elements(items) r where r ? 'adjustment' and r->>'job' is not null
   and (select count(*) from jsonb_array_elements(doc->'reels') f
    where (f->>'name',f->>'job')=(r->>'name',r->>'job') and f->>'usd' is not null)<>1)
 then raise exception 'Ambiguous production job'; end if;
 with delta as (select r->>'name' property,r->>'job' job,sum((r->>'adjustment')::numeric) usd
   from jsonb_array_elements(items) r where r ? 'adjustment' and r->>'job' is not null group by 1,2)
 select jsonb_agg(case when d.job is null then f else f||jsonb_build_object(
  'sourceUsd',f->'usd','adjustment',d.usd,'usd',(f->>'usd')::numeric+d.usd) end order by pos)
 into films from jsonb_array_elements(doc->'reels') with ordinality x(f,pos)
 left join delta d on (f->>'name',f->>'job')=(d.property,d.job);
 return doc||jsonb_build_object('entries',items,'reels',films);
end $$;
revoke all on function cost_workbench.settle(jsonb) from public,anon,authenticated;

create or replace function cost_workbench.finish_sync(signature text) returns text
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
 insert into cost_workbench.economics_parts values(rev,0,cost_workbench.settle(doc));
 insert into cost_workbench.economics_releases(edition,pieces) values(rev,1);
 insert into cost_workbench.feed_log(digest,edition,observed) values(signature,rev,observed_at);
 delete from cost_workbench.source_chunk where digest=signature or received<now()-interval '1 day';
 return rev;
end $$;
revoke all on function cost_workbench.finish_sync(text) from public,anon,authenticated;

-- Recovery if the source task is interrupted after the last verified chunk.
create function cost_workbench.publish_ready() returns text
language plpgsql set search_path='' as $$
declare sig text;
begin
 select digest into sig from cost_workbench.source_chunk
 group by digest having min(received)>now()-interval '2 hours'
 and digest=encode(sha256(convert_to(string_agg(body,'' order by part),'UTF8')),'hex')
 order by min(received) desc limit 1;
 if sig is not null then return cost_workbench.finish_sync(sig); end if;
 return null;
end $$;
revoke all on function cost_workbench.publish_ready() from public,anon,authenticated;
