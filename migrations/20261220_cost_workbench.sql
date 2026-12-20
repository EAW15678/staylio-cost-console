-- Isolated Test report. Only curated aggregates leave the private schema.
create schema if not exists cost_workbench;
revoke all on schema cost_workbench from public,anon,authenticated;
create table cost_workbench.readers(subject uuid primary key references auth.users(id));
create table cost_workbench.vendor(
 code text primary key,label text not null, bucket text not null, basis text not null);
insert into cost_workbench.vendor values
('fal','fal · Kling & MiniMax','Production','Clip seconds and corrections'),
('anthropic','Anthropic API','Mixed','Tokens and cache, split by workflow'),
('openai','OpenAI API','Mixed','Tokens, reviews and photo sets'),
('claid','Claid','Production','Image credits'),
('bria','BRIA','Production','Image corrections'),
('elevenlabs','ElevenLabs','Production','Voice, music, effects and credits'),
('creatomate','Creatomate','Production','Rendering credits and plan capacity'),
('apify','Apify','Production','Listing runs and plan capacity'),
('firecrawl','Firecrawl','Production','Scrape credits and plan capacity'),
('google_places','Maps and Places','Mixed','Lookup SKU, build vs guest traffic'),
('runway','Runway','Review','Check active subscription against legacy use'),
('zernio','Zernio / Late','Delivery','Billable connected-account units net of credits'),
('meta','Meta Ads','Media','Daily property placements and company campaigns'),
('google_ads','Google Ads','Acquisition','Customer acquisition unless campaign mapped'),
('cloudflare_r2','Cloudflare R2','Mixed','Object operations and storage'),
('cloudflare','Cloudflare Workers / Pro','Platform','Plan and Worker usage'),
('media_cdn','Media delivery','Included','Verify against hosting plan'),
('internal','Internal checks','Included','No separate charge recorded'),
('supabase_storage','Supabase storage','Mixed','Included storage and overages'),
('supabase','Supabase','Platform','Plan, project compute, credits and add-ons'),
('railway','Railway','Platform','Resources, included credits, service and tier'),
('vercel','Vercel','Platform','Seats, Pro and overages'),
('upstash','Upstash / Redis','Review','Confirm active workloads and tier'),
('stripe','Stripe','Payments','Balance transaction fee, currency and refunds'),
('resend','Resend','Platform','Plan, delivered messages and overages'),
('google_analytics','GA4','Platform','Traffic and reporting'),
('bigquery','BigQuery','Platform','Storage and queries'),
('godaddy','GoDaddy','Platform','Domain renewals'),
('github','GitHub','Platform','Seats, storage and actions'),
('microsoft','Microsoft 365','Platform','Seats and workspace'),
('claude_team','Claude Team','Platform','Seats and adjustments'),
('ayrshare','AYRshare','Review','Legacy'),
('dataforseo','DataForSEO','Review','Legacy'),('segment','Segment','Review','Legacy'),
('google_vision','Google Vision','Review','Legacy'),('modal','Modal','Review','Legacy'),
('yelp','Yelp','Review','Legacy'),('tiktok','TikTok','Review','Confirm account use'),
('guesty','Guesty','Review','Confirm PMS contract'),('hostaway','Hostaway','Review','Confirm PMS contract'),
('ownerrez','OwnerRez','Review','Confirm PMS contract');

create table cost_workbench.statement(
 vendor text references cost_workbench.vendor, ref text, paid date not null,
 account text not null, currency text not null check(currency ~ '^[A-Z]{3}$'),
 amount numeric(18,6) not null, evidence text not null, revision integer not null check(revision>0),
 lines jsonb not null check(jsonb_typeof(lines)='array'), recorded_at timestamptz default now(),
 primary key(vendor,account,ref,revision));
-- Import whole documents, in minor units, after matching the line sum. A new
-- revision supersedes an old document, without deleting the original.
create function cost_workbench.import_statement(doc jsonb) returns boolean
language plpgsql set search_path='' as $$
declare old cost_workbench.statement; inserted integer;
begin
 if coalesce(doc->>'currency','') <> 'USD' or jsonb_array_length(doc->'lines')=0 or
   exists(select from jsonb_array_elements(doc->'lines') l where
    coalesce(l->>'cents','') !~ '^-?[0-9]+$' or coalesce(l->>'class','') not in
    ('platform','production_plan','prepaid','property_ad','acquisition','payment_fee','delivery','credit','tax','unassigned')
    or nullif(l->>'product','') is null)
   or (select sum((l->>'cents')::bigint) from jsonb_array_elements(doc->'lines') l)
      is distinct from (doc->>'cents')::bigint then
    raise exception 'Invalid USD statement or line total'; end if;
 insert into cost_workbench.statement(vendor,ref,paid,account,currency,amount,evidence,revision,lines)
 values (doc->>'vendor',doc->>'ref',(doc->>'paid')::date,doc->>'account','USD',
 (doc->>'cents')::bigint/100.0,doc->>'evidence',(doc->>'revision')::integer,doc->'lines')
 on conflict do nothing;
 get diagnostics inserted=row_count;
 if inserted=0 then
   select * into strict old from cost_workbench.statement where vendor=doc->>'vendor'
   and account=doc->>'account' and ref=doc->>'ref' and revision=(doc->>'revision')::int;
   if old.lines<>doc->'lines' or old.amount<>(doc->>'cents')::bigint/100.0 or
      old.paid<>(doc->>'paid')::date or old.evidence<>doc->>'evidence' then
    raise exception 'Different statement with same revision'; end if;
 end if;
 return inserted=1;
end $$;
create view cost_workbench.bills as
select distinct on(vendor,account,ref) vendor,account,ref,revision,paid,currency,amount,evidence,lines
from cost_workbench.statement order by vendor,account,ref,revision desc;
create table cost_workbench.control(
 vendor text references cost_workbench.vendor, source_key text, start_day date, end_day date,
 scope text not null, basis text not null, usd numeric(20,8), checked_at timestamptz default now(),
 primary key(vendor,source_key),check(end_day>=start_day));
-- Replays are kept out of live Test costs, with anonymized ad numbers.
create table cost_workbench.ad_check(
 property text, ad integer, placement text, series text check(series in ('daily','total')),
 first_day date, last_day date, usd numeric(20,8) not null,
 primary key(property,ad,placement,series,first_day,last_day));
create view cost_workbench.ad_audit as
with lines as (
 select property,ad,first_day,last_day,usd from cost_workbench.ad_check where series='total')
select l.property,l.ad,l.first_day,l.last_day,l.usd as control,sum(d.usd) as daily,
 round(sum(d.usd)-l.usd,2) as difference
 from lines l left join cost_workbench.ad_check d on d.series='daily' and d.property=l.property
 and d.ad=l.ad and d.first_day between l.first_day and l.last_day and d.first_day=d.last_day
 group by 1,2,3,4,5;
create view cost_workbench.media as
with matched as (
 select h.property_id,h.starts_on as day,h.platform,h.currency,t.ad_account_id,h.native_id,
 h.observed_at,(h.metrics->>'spend')::numeric as amount,
 row_number() over(partition by t.ad_account_id,h.native_id,h.starts_on,h.platform,h.currency
 order by h.observed_at desc,h.source_id) as seq
 from public.property_reporting_history h join public.property_reporting_targets t
 on t.property_id=h.property_id and t.kind=h.kind and t.source_id=h.source_id and t.native_id=h.native_id
 where h.kind='paid' and h.series='daily' and h.starts_on=h.ends_on and h.platform<>'all')
 select * from matched where seq=1;
create view cost_workbench.run_tree as
with recursive lineage as (
 select r.run_id,r.property_id,r.run_id root,r.started_at began,
 r.workflow='onboard' and r.run_purpose='build' as launch,r.status initial_status,
 r.run_purpose='recovery' as recovered,0 depth
 from public.runs r where parent_run_id is null
 union all
 select r.run_id,r.property_id,t.root,t.began,t.launch,t.initial_status,
 t.recovered or r.run_purpose='recovery',t.depth+1
 from lineage t join public.runs r on r.parent_run_id=t.run_id and r.property_id=t.property_id where depth<64
) select * from lineage;
create view cost_workbench.events as
with rows as (
 select c.id,c.created_at,(c.created_at at time zone 'America/New_York')::date as day,
 case when c.property_id is not null and r.property_id is not null and c.property_id<>r.property_id
 then null else coalesce(c.property_id,r.property_id) end property_id, c.run_id,t.root,t.began,t.launch,t.recovered,
 c.workflow_name as workflow,c.service,c.unit_name,c.units::numeric units,c.total_cost::numeric amount,
 case lower(c.vendor) when 'late' then 'zernio' when 'zernio_social_media' then 'zernio'
 when 'fal.ai' then 'fal' when 'claude' then 'anthropic' when 'r2' then 'cloudflare_r2'
 when 'runwayml' then 'runway' when 'eleven_labs' then 'elevenlabs' else lower(c.vendor) end vendor,
 c.generation_reason like '%correction%' or c.service like '%employee_repair%' or c.service like '%retry%' as rework
 from public.cost_events c left join public.runs r on r.run_id=c.run_id
 left join cost_workbench.run_tree t on t.run_id=r.run_id)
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
-- A publication is a placement. Shared originating costs are counted once.
create view cost_workbench.assets as
select property_id,run_id,video_id creative,version,'Reel' kind,status,created_at,finished_asset_id is not null finished,
 coalesce(plan#>>'{campaign,method}','unspecified') method from public.social_video_videos
union all
select o.property_id,link.run_id,o.id,o.version,'Photo series',o.state,o.created_at,
 coalesce(jsonb_array_length(case when jsonb_typeof(o.media)='array' then o.media end),0)>0,o.kind
 from public.social_photo_originals o left join lateral (
 select distinct (j->>'cost_run_id')::uuid run_id from jsonb_array_elements(
 case when jsonb_typeof(o.receipts)='array' then o.receipts else '[]' end) j
 where j->>'cost_run_id' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$') link on true;
create view cost_workbench.placements as
select s.property_id,s.id post,s.published_at, s.platform,s.content_type,
 coalesce(s.source_video_id,s.source_photo_original_id) creative,
 coalesce(s.source_video_version,s.source_photo_version) version,
 s.zernio_post_id is not null as receipt
 from public.social_posts_legacy s where s.status='published' and s.published_at is not null;
-- A financial reader is explicitly assigned. A customer login, Test actor
-- and unassigned admin are all denied. No service credential in the client.
create function cost_workbench.report(first_day date,last_day date) returns jsonb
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
 count(*) events,count(*) filter(where amount is null) unpriced,count(*) filter(where amount=0) zeroes,
 sum(e.units) units,sum(e.amount) amount
 from e left join public.properties p on e.property_id=p.id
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
 'ads',(select jsonb_agg(ads order by day) from ads),
 'operations',(select jsonb_agg(operations) from operations),
 'vendors',(select jsonb_agg(v order by v.label) from cost_workbench.vendor v),
 'bills',(select jsonb_agg(b order by b.paid desc) from cost_workbench.bills b where b.paid between first_day and last_day),
 'controls',(select jsonb_agg(c) from cost_workbench.control c where c.end_day>=first_day and c.start_day<=last_day),
 'audit',(select jsonb_agg(a) from cost_workbench.ad_audit a where a.last_day>=report.first_day and a.first_day<=report.last_day)
 ) into out_doc;
 return out_doc;
end $$;
create function public.cost_console_test_report(first_day date,last_day date) returns jsonb
 language sql stable security invoker set search_path='' as $$
 select cost_workbench.report(first_day,last_day)
$$;
revoke all on all tables in schema cost_workbench from public,anon,authenticated;
revoke all on all functions in schema cost_workbench from public,anon,authenticated;
revoke all on function public.cost_console_test_report(date,date) from public,anon;
grant usage on schema cost_workbench to authenticated;
grant execute on function cost_workbench.report(date,date) to authenticated;
grant execute on function public.cost_console_test_report(date,date) to authenticated;
alter table cost_workbench.readers enable row level security;
alter table cost_workbench.statement enable row level security;
alter table cost_workbench.control enable row level security;
alter table cost_workbench.ad_check enable row level security;
alter table cost_workbench.vendor enable row level security;
