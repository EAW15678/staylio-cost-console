-- Test only. Keep evidence and plan amounts private and independent of cash.
-- A new effective date supersedes the previous version for a vendor / component.
-- A confirmed cancellation uses stop_before. A review date flags stale terms.
create table cost_workbench.operating_term(
 vendor text not null references cost_workbench.vendor(code),
 component text not null check(length(btrim(component))>0),
 category text not null check(category in ('platform','production','marketing','delivery')),
 starts date not null, review_on date not null check(review_on>starts),
 stop_before date check(stop_before>starts),
 amount numeric(18,6) not null check(amount>=0),
 duration integer not null check(duration between 1 and 3660),
 unit text not null check(unit in ('months','days')),
 usable numeric(18,6) not null default 0 check(usable>=0 and usable<=amount),
 evidence text not null check(length(btrim(evidence))>0),
 estimated boolean not null default false,
 primary key(vendor,component,starts),
 check(usable=0 or category='production')
);
alter table cost_workbench.operating_term enable row level security;
revoke all on cost_workbench.operating_term from public,anon,authenticated;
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
 'terms',coalesce((select jsonb_agg(t order by category,vendor,component,starts) from cost_workbench.operating_term t),'[]'::jsonb),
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
