-- Test only. No source events are modified, even on provider replays.
create view cost_workbench.request_log as
with attempts as (
 select c.*,case when discriminator ~ '^http1:[0-9a-f]{64}:[0-9]{3}:[1-9][0-9]*:'
 then split_part(discriminator,':',2) end provider_key,
 case when discriminator ~ '^http1:([0-9a-f]{64}|-):[0-9]{3}:[1-9][0-9]*:' then split_part(discriminator,':',3)::int end http_status,
 case when discriminator ~ '^http1:([0-9a-f]{64}|-):[0-9]{3}:[1-9][0-9]*:' then split_part(discriminator,':',4)::int end attempt
 from public.cost_events c)
 select a.*,row_number() over(partition by vendor,coalesce(provider_key,'event-'||id)
 order by (total_cost is null),created_at,id) ordinal from attempts a;
create table cost_workbench.cycles(
 vendor text references cost_workbench.vendor,account text,ref text,start_day date not null,end_day date not null,
 net numeric(18,6) not null,direct numeric(18,6) not null,shared numeric(18,6) not null,unused numeric(18,6) not null,
 basis text not null check(length(btrim(basis))>0),checked_at timestamptz not null default now(),
 primary key(vendor,account,ref,start_day),check(end_day>=start_day));
alter table cost_workbench.cycles enable row level security;
revoke all on cost_workbench.cycles,cost_workbench.request_log from public,anon,authenticated;
-- Only normalized complete USD documents may be added by the billing writer.
create function cost_workbench.import_batch(documents jsonb) returns integer
language plpgsql security definer set search_path='' as $$
declare item jsonb; added integer=0;
begin
 if jsonb_typeof(documents) is distinct from 'array' or jsonb_array_length(documents)=0 then
 raise exception 'Expected a nonempty statement batch'; end if;
 for item in select value from jsonb_array_elements(documents) loop
 if exists(select from unnest(array['account','ref','vendor','paid','evidence']) k where coalesce(btrim(item->>k),'')='')
 or jsonb_typeof(item->'lines') is distinct from 'array'
 or coalesce(item->>'cents','') !~ '^-?[0-9]+$'
 or coalesce(item->>'revision','') !~ '^[1-9][0-9]*$' then raise exception 'Incomplete document'; end if;
 if cost_workbench.import_statement(item) then added=added+1; end if;
 end loop;
 return added;
end $$;
revoke all on function cost_workbench.import_batch(jsonb) from public,anon,authenticated;
create role cost_console_test_importer nologin noinherit;
grant usage on schema cost_workbench to cost_console_test_importer;
grant execute on function cost_workbench.import_batch(jsonb) to cost_console_test_importer;
create or replace view cost_workbench.events as
with rows as (
 select c.id,c.created_at,(c.created_at at time zone 'America/New_York')::date as day,
 case when c.property_id is not null and r.property_id is not null and c.property_id<>r.property_id
 then null else coalesce(c.property_id,r.property_id) end property_id, c.run_id,t.root,t.began,t.launch,t.recovered,
 c.workflow_name as workflow,c.service,c.unit_name,c.units::numeric units,c.total_cost::numeric amount,
 case lower(c.vendor) when 'late' then 'zernio' when 'zernio_social_media' then 'zernio'
 when 'fal.ai' then 'fal' when 'claude' then 'anthropic' when 'r2' then 'cloudflare_r2'
 when 'runwayml' then 'runway' when 'eleven_labs' then 'elevenlabs' else lower(c.vendor) end vendor,
 c.generation_reason like '%correction%' or c.service like '%employee_repair%' or c.service like '%retry%' as rework
 from cost_workbench.request_log c left join public.runs r on r.run_id=c.run_id
 left join cost_workbench.run_tree t on t.run_id=r.run_id where c.ordinal=1)
select e.*,case
 when workflow in ('staff_support','launch_notification','notify','customer_support','owner_reply') then 'Platform'
 when property_id is null then 'Unassigned'
 when workflow='social_photo' then 'Photos & carousels'
 when workflow='social_publication_copy' then 'Post copy'
 when workflow='social_video' then 'Reels'
 when workflow='social_publishing' or vendor='zernio' then 'Publishing'
 when workflow like 'social_%' then 'Experiments'
 when launch and recovered then 'Launch recovery'
 when launch then 'Initial build'
 when workflow in ('landing_page_version','publish_page','photo_correction','hero_narration_edit','hero_repair_narration',
 'hero_single_clip','enhance','observe','generate_motion','assemble','narrate','narrate_guest_cards','score_music',
 'write_copy','direct','conceive','acquire_listing','build_guide','ingest_intake') then 'Standalone & edits'
 else 'Review' end as bucket
from rows e;
create or replace function cost_workbench.report(first_day date,last_day date) returns jsonb
 language plpgsql stable security definer set search_path='' set statement_timeout='12s' as $$
declare out_doc jsonb;
begin
 if auth.uid() is null or not exists (
 select from cost_workbench.readers f join public.users u on u.id=f.subject
 where f.subject=auth.uid() and u.user_type='employee' and u.role='admin'
 and u.status='active' and u.disabled_at is null) then
 raise insufficient_privilege using message='Cost Console access required'; end if;
 if first_day is null or last_day is null or last_day<first_day or last_day-first_day>730 then
 raise invalid_parameter_value using message='Choose up to 731 days'; end if;
 with e as materialized (select * from cost_workbench.events where day between first_day and last_day),
 costs as (select e.property_id,coalesce(assignment.account_id,p.account_id) account_id,
 case when assignment.account_id is null then 'Current ownership' else 'Historical assignment' end attribution,
 e.bucket,e.workflow,e.vendor,e.service,e.unit_name,e.rework, e.day,
 sum(e.amount) filter(where e.created_at < fb.day) before_build,
 count(*) events,count(*) filter(where amount is null) unpriced,count(*) filter(where amount=0) zeroes,
 sum(e.units) units,sum(e.amount) amount
 from e left join (select property_id,min(started_at) as day
 from public.runs where workflow='onboard' and run_purpose='build' group by property_id) fb using(property_id)
 left join public.properties p on e.property_id=p.id
 left join lateral (select account_id from public.billing_slot_assignments a
 where a.property_id=e.property_id and a.started_at<=e.created_at and (a.ended_at is null or a.ended_at>e.created_at)
 order by a.started_at desc limit 1) assignment on true group by 1,2,3,4,5,6,7,8,9,10),
 props as (select p.id, p.name, p.account_id,p.status,p.go_live_at,p.archived_at is not null archived,
 (select min(r.started_at) from public.runs r where r.property_id=p.id and r.run_purpose='build' and r.workflow='onboard') first_build,
 (select count(*) from public.property_social_accounts s where s.property_id=p.id and s.active) channels,
 (select jsonb_build_object('start',b.period_start,'end',b.period_end) from public.billing_property_slots s
 join public.billing_enrollments b on b.id=s.enrollment_id where s.property_id=p.id and s.retired_transfer_id is null
 order by b.period_start desc nulls last limit 1) cycle from public.properties p),
 builds as (select t.property_id,t.root,t.began,t.initial_status,
 sum(c.amount) filter(where not t.recovered) first_pass,sum(c.amount) filter(where t.recovered) recovery,
 sum(c.amount) amount,count(c.id) filter(where c.amount is null) unpriced,count(distinct t.run_id) steps,
 count(distinct t.run_id) filter(where r.status='running') running
 from cost_workbench.run_tree t join public.runs r on r.run_id=t.run_id
 left join cost_workbench.events c on c.run_id=t.run_id and c.property_id=t.property_id
 and c.bucket in ('Initial build','Launch recovery')
 where t.launch and (t.began at time zone 'America/New_York')::date between first_day and last_day group by 1,2,3,4),
 posts as (select * from cost_workbench.placements where (published_at at time zone 'America/New_York')::date between first_day and last_day),
 matched as (select distinct a.property_id,a.run_id from posts s join cost_workbench.assets a
 on s.creative=a.creative and s.property_id=a.property_id and s.version=a.version where a.run_id is not null),
 production as (select m.property_id,m.run_id,sum(c.amount) filter(where c.bucket in ('Reels','Photos & carousels')) amount,
 sum(c.amount) filter(where c.bucket='Post copy') as copy,count(c.id) filter(where c.amount is null) unpriced
 from matched m left join cost_workbench.events c on c.run_id=m.run_id and c.property_id=m.property_id
 group by 1,2),
 outputs as (select a.property_id,a.run_id,a.creative,a.version,a.kind,a.status,a.finished,a.method,a.created_at,
 count(distinct s.post) placements, count(distinct s.post) filter(where s.receipt) receipts,
 string_agg(distinct s.platform,', ') platforms from cost_workbench.assets a
 left join posts s on s.property_id=a.property_id and s.creative=a.creative and a.version=s.version
 where (a.created_at at time zone 'America/New_York')::date between first_day and last_day or s.post is not null
 group by 1,2,3,4,5,6,7,8,9),
 ads as (select property_id,day,platform,currency,sum(amount) amount,count(*) as entries,
 max(observed_at) as observed_at from cost_workbench.media where day between first_day and last_day group by 1,2,3,4),
 operations as (
 select 'Resend · onboarding' as service,count(*) filter(where provider_id is not null) as accepted,sum(attempts) attempts from public.onboarding_mail where (due_at at time zone 'America/New_York')::date between first_day and last_day
 union all select 'Resend · customer success',count(provider_id),sum(attempts) from public.success_mail where (created_at at time zone 'America/New_York')::date between first_day and last_day
 union all select 'Resend · owner questions',count(provider_id),sum(attempts) from public.owner_mail where (due_at at time zone 'America/New_York')::date between first_day and last_day
 union all select 'Resend · launch',count(provider_id),sum(attempts) from public.onboarding_launch_mail where (first_attempt_at at time zone 'America/New_York')::date between first_day and last_day
 union all select 'Resend · support',count(provider_id),sum(delivery_attempts) from public.support_requests where (created_at at time zone 'America/New_York')::date between first_day and last_day
 union all select 'Stripe · processed events',count(processed_at),sum(attempts) from public.billing_events where (created_at at time zone 'America/New_York')::date between first_day and last_day)
 select jsonb_build_object('asOf',now(),'start',first_day,'end',last_day,
 'properties',(select jsonb_agg(props order by name) from props),
 'accounts',(select jsonb_agg(jsonb_build_object('id',a.id,'name',a.name)) from public.accounts a
 where a.id in (select account_id from props union select account_id from costs)),
 'costs',(select jsonb_agg(costs order by day desc) from costs),
 'builds',(select jsonb_agg(builds order by began desc) from builds),
 'outputs',(select jsonb_agg(outputs order by created_at desc) from outputs),
 'publishedRuns',(select jsonb_agg(production) from production),
 'unlinkedPosts',(select count(*) from posts s where not exists (select from outputs o where o.creative=s.creative and o.property_id=s.property_id and o.version=s.version and o.run_id is not null)),
 'rateChecks',(select jsonb_agg(z) from (
 select v.vendor,v.unit_name,v.unit_cost,v.effective_from,v.effective_to,sum(e.units) as units,
 sum(e.amount) as recorded,sum(e.units*v.unit_cost) as expected,
 count(*) filter(where e.amount is null) as unknown,
 count(*) filter(where abs(e.amount-e.units*v.unit_cost)>0.00001) as different
 from e join public.vendor_rates v on v.vendor=e.vendor and
 (v.unit_name=e.unit_name or (v.unit_name='credit' and e.unit_name='credits'))
 and e.created_at>=v.effective_from and (v.effective_to is null or e.created_at<v.effective_to)
 group by 1,2,3,4,5) z),
 'requests',(select jsonb_agg(q) from (
 select vendor,http_status,attempt,count(*) as receipts,count(*) filter(where ordinal>1) as replays,
 count(*) filter(where total_cost is null and ordinal=1) as unpriced
 from cost_workbench.request_log where http_status is not null and (created_at at time zone 'America/New_York')::date between first_day and last_day group by 1,2,3) q),
 'adChecks',(select jsonb_agg(q) from (
 select t.property_id,t.ad_account_id is not null as account_linked,t.currency,t.starts_on,t.ends_on,
 t.observed_at,t.control,d.daily,d.days,d.newest
 from (select h.property_id,k.ad_account_id,h.native_id,h.currency,h.starts_on,h.ends_on,h.observed_at,
 (h.metrics->>'spend')::numeric as control from public.property_reporting_history h join public.property_reporting_targets k
 on k.property_id=h.property_id and k.source_id=h.source_id and k.native_id=h.native_id and k.kind=h.kind
 where h.kind='paid' and h.series in ('total','period') and h.platform='all'
 and h.starts_on>=first_day and h.ends_on<=last_day) t
 left join lateral (select sum(m.amount) daily,count(distinct m.day) days,max(m.observed_at) newest
 from cost_workbench.media m where m.property_id=t.property_id and m.native_id=t.native_id and m.currency=t.currency
 and m.ad_account_id=t.ad_account_id and m.day between t.starts_on and t.ends_on) d on true) q),
 'cycles',(select jsonb_agg(z) from (select c.*,b.amount payment,b.paid,
 c.net-c.direct-c.shared-c.unused as residual
 from cost_workbench.cycles c left join cost_workbench.bills b on b.vendor=c.vendor and b.ref=c.ref and b.account=c.account
 where c.start_day<=last_day and c.end_day>=first_day) z),
 'serviceDays',(select jsonb_agg(s) from (select property_id,account_id,
 count(distinct day) as days from public.billing_slot_assignments a
 cross join lateral generate_series(greatest((a.started_at at time zone 'America/New_York')::date,first_day)::timestamp,
 least(((a.ended_at - interval '1 microsecond') at time zone 'America/New_York')::date,last_day,
 (now() at time zone 'America/New_York')::date)::timestamp,'1 day') day
 where a.property_id is not null group by 1,2) s),
 'ads',(select jsonb_agg(ads order by day) from ads),
 'operations',(select jsonb_agg(operations) from operations),
 'vendors',(select jsonb_agg(v order by v.label) from cost_workbench.vendor v),
 'bills',(select jsonb_agg(to_jsonb(b)||jsonb_build_object('checked',s.recorded_at) order by b.paid desc) from cost_workbench.bills b join cost_workbench.statement s using(vendor,account,ref,revision) where b.paid between first_day and last_day),
 'controls',(select jsonb_agg(c) from cost_workbench.control c where c.end_day>=first_day and c.start_day<=last_day),
 'audit',(select jsonb_agg(a) from cost_workbench.ad_audit a where a.last_day>=report.first_day and a.first_day<=report.last_day)
 ) into out_doc;
 return out_doc;
end $$;
