-- Private, immutable sets of sanitized reporting data. Activate only after
-- checking row counts and source totals. No cross-environment connection.
create table cost_workbench.economics_parts (
 edition text not null, part int not null check(part>=0), content jsonb not null,
 primary key(edition,part), check(jsonb_typeof(content)='object'));
create table cost_workbench.economics_releases (
 edition text primary key, pieces int not null check(pieces>0), published timestamptz default now() not null);
alter table cost_workbench.economics_parts enable row level security;
alter table cost_workbench.economics_releases enable row level security;
revoke all on cost_workbench.economics_parts,cost_workbench.economics_releases from public,anon,authenticated;
create function cost_workbench.economics() returns jsonb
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
 'audit',(select jsonb_agg(a) from cost_workbench.ad_audit a));
end $$;
create function public.cost_console_test_economics() returns jsonb
language sql stable security invoker set search_path='' as $$
 select cost_workbench.economics()
$$;
revoke all on function cost_workbench.economics(), public.cost_console_test_economics() from public,anon,authenticated;
grant execute on function cost_workbench.economics(), public.cost_console_test_economics() to authenticated;
