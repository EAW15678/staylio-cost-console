-- Small closed-window historical comparisons are separate from live Test events.
create table cost_workbench.publication_check(
 property text,first_day date,cutoff timestamptz,runs integer not null,creatives integer not null,
 placements integer not null,video numeric(18,9),copy numeric(18,9),unpriced integer not null,
 primary key(property,first_day,cutoff));
alter table cost_workbench.publication_check enable row level security;
revoke all on cost_workbench.publication_check from public,anon,authenticated;

create function cost_workbench.publication_report(first_day date,last_day date)
 returns jsonb stable security definer language plpgsql set search_path='' as $$
declare result jsonb;
begin
 -- Always enforce the existing active employee and reader checks first.
 result=cost_workbench.report(first_day,last_day);
 return result||jsonb_build_object('historicalPosts',(select jsonb_agg(p order by p.property)
 from cost_workbench.publication_check p where p.first_day>=publication_report.first_day
 and (p.cutoff at time zone 'America/New_York')::date<=publication_report.last_day));
end $$;
revoke all on function cost_workbench.publication_report(date,date) from public,anon,authenticated;
grant execute on function cost_workbench.publication_report(date,date) to authenticated;
create or replace function public.cost_console_test_report(first_day date,last_day date) returns jsonb
 language sql stable security invoker set search_path='' as $$
 select cost_workbench.publication_report(first_day,last_day)
$$;
