-- Read only. Return a single consistent snapshot, with no source IDs or contact details.
begin read only;
set local statement_timeout='12s';
with portfolio as (select p.id,p.name,p.account_id,a.account_type,p.go_live_at live,p.status,p.created_at,
(select min(r.started_at) from public.runs r where r.property_id=p.id and r.workflow='onboard' and r.run_purpose='build' and (r.started_at at time zone 'America/New_York')::date=(p.go_live_at at time zone 'America/New_York')::date) began
from public.properties p join public.accounts a on a.id=p.account_id where a.record_scope='customer' and p.go_live_at is not null and p.archived_at is null and p.go_live_at<now()),
limits as (select (now() at time zone 'America/New_York')::date as today,
(select max(ends_on) from public.property_reporting_history
 where kind='paid' and series='total' and platform='all'
 and ends_on<(now() at time zone 'America/New_York')::date) as last_day),
paid as (
 select p.name,h.starts_on,h.ends_on,h.platform,h.currency,h.metrics,h.series,
 'Campaign '||dense_rank()over(order by t.campaign_id) campaign,
 'Ad '||dense_rank()over(order by t.native_id) ad
 from public.property_reporting_history h join public.property_reporting_targets t
 on t.property_id=h.property_id and t.kind=h.kind and t.source_id=h.source_id and t.native_id=h.native_id
 join portfolio p on p.id=t.property_id
 where h.kind='paid' and ((h.series='daily' and h.platform<>'all' and h.starts_on=h.ends_on and h.ends_on<=(select last_day from limits))
 or (h.series='total' and h.platform='all' and h.ends_on=(select last_day from limits)))
),
src_props as (
select name,account_type as kind, 'Portfolio '||dense_rank()over(order by account_id) as portfolio,status,(began at time zone 'America/New_York')::date as began,(live at time zone 'America/New_York')::date as live, (select count(*) from public.billing_slot_assignments b where b.property_id=p.id and b.account_id<>p.account_id) transfers from portfolio p order by name
),
cc as materialized (
 select c.* from public.cost_events c join portfolio p on p.id=c.property_id where c.created_at<now()
), corroborated as (select c.run_id,c.property_id from cc c join public.run_steps s on c.run_id=s.run_id and s.step_name='observe' and s.status='complete'
 where c.vendor='anthropic' and c.service='claude_vision_curation' and c.generation_reason in ('two_pass_pass1','two_pass_pass2')
 group by c.run_id,c.property_id
 having count(distinct s.step_id)=1 and min((s.metadata->>'assets_submitted')::int)=min((s.metadata->>'observations_written')::int)
 and min((s.metadata->>'unaccounted_canonical')::int)=0 and min((s.metadata->>'dropped_written')::int)=0
 and min((s.metadata->>'assets_submitted')::int)=count(*) filter(where c.generation_reason='two_pass_pass1' and c.unit_name='tokens' and c.total_cost is not null)
 and round(sum(c.total_cost::numeric) filter(where c.unit_name='tokens'),4)=min((s.metadata->>'estimated_cost_usd')::numeric)
), attempted_resizes as (
 select id,run_id,created_at,row_number() over (partition by run_id order by created_at,id) seq
 from cc where vendor='claid' and service='social_stage_6_crop_upscale' and total_cost is null
), rejection_log as (
 select run_id,created_at,row_number() over (partition by run_id order by created_at) seq
 from public.social_video_history where event='social_first_try' and payload->>'what'='first_try_fail'
 and payload#>>'{why,http_status}'='429' and payload#>>'{why,reason}' like '%api.claid.ai/v1/image/edit%'
 and run_id in (select run_id from attempted_resizes)
), rejected_resizes as (
 select t.id from attempted_resizes t join rejection_log l using(run_id,seq)
 where l.created_at between t.created_at and t.created_at+interval '1 second'
), labeled as (
 select c.*,
 case when c.total_cost is not null then 'priced'
 when c.vendor='anthropic' and c.service='claude_vision_curation' and c.generation_reason in ('two_pass_pass1','two_pass_pass2') and c.unit_name='requests' and c.discriminator~'^[a-f0-9-]{36}$' and exists(select from corroborated b where b.property_id=c.property_id and b.run_id=c.run_id) then 'request_marker'
 when c.vendor='cloudflare' and c.service='delivery_verify' and c.generation_reason='page_delivery_verify' then 'platform_probe'
 when c.vendor='resend' and c.generation_reason='halt_alert' and (select count(*) from public.hitl_queue_items h where h.property_id=c.property_id and h.created_at between c.created_at-interval '2 seconds' and c.created_at and h.payload->>'alert_sent'='true' and nullif(h.payload->>'alert_message_id','unknown') is not null)=1 then 'platform_alert'
 when c.vendor='cloudflare_r2' and c.generation_reason='r2_get_object_failed' then 'failed_read'
 when c.vendor='claid' and c.service='social_stage_6_crop_upscale' and c.generation_reason='social_stage_6_crop_upscale' and c.unit_name='credits'
 and exists(select from rejected_resizes r where r.id=c.id) then 'failed_upscale'
 when c.vendor='fal' and exists(select from public.social_video_history h where h.run_id=c.run_id and h.event='camera_rejection' and h.payload->>'request_id'=split_part(c.generation_reason,'request_id=',2) and h.payload->>'what'='vendor_rejected_camera' and h.payload->>'http_status'='422') then 'rejected_clip'
 when c.vendor='supabase_storage' and c.service='owner_photo_download' and c.generation_reason='owner_upload' and c.unit_name='photos' then 'platform_storage'
 else 'unresolved' end as classification from cc c
),
jobs as (select distinct v.run_id, dense_rank() over(order by v.run_id) job
 from public.social_video_videos v join portfolio p on p.id=v.property_id where v.created_at<now()),
src_entries as (
with e as (select p.name, (c.created_at at time zone 'America/New_York')::date as day,case when c.created_at<p.began then 'Prior' when c.created_at<=p.live then 'Launch' else 'Service' end phase,c.vendor,c.workflow_name w,case when c.workflow_name='social_video' then
case when c.service like '%employee_repair%' then 'Repair' when c.vendor='fal' then 'Motion' when c.vendor in ('anthropic','openai') then 'Direction & review' when c.vendor='creatomate' then 'Render' when c.vendor='elevenlabs' then 'Audio' else 'Other' end
else c.service end part, c.total_cost::numeric usd,c.unit_name as unit,c.units::numeric units, c.classification,
case when c.total_cost is not null and c.vendor='claid' and c.service like '%crop_upscale'
 then to_char(c.created_at at time zone 'UTC','YYYY-MM-DD HH24:MI')
 when c.total_cost is not null and c.vendor='fal' and c.service='minimax/h3-max/camera-controls' and c.unit_name='seconds'
 then to_char(c.created_at at time zone 'UTC','YYYY-MM-DD') end meter,
case when c.vendor='claid' and c.service like '%crop_upscale' then j.job end job,
coalesce(c.generation_reason ~* '(correction|revision|repair|retry|rework)' or c.service ~* '(correction|revision|repair|retry|rework)' or r.run_purpose='recovery',false) repair
from labeled c join portfolio p on p.id=c.property_id left join jobs j on j.run_id=c.run_id left join public.runs r on r.run_id=c.run_id where c.created_at<now())
select name,day,phase,w,vendor,part,unit,repair,classification,meter,job,count(*) n,
count(*)filter(where usd is null) unpriced,count(*)filter(where classification='unresolved') gaps,sum(usd)::text usd,sum(units)::text units from e group by 1,2,3,4,5,6,7,8,9,10,11 order by 2,1
),
src_ads as (
select name,starts_on as day,platform,currency,campaign,ad,(metrics->>'spend')::numeric usd,
(metrics->>'impressions')::int impressions,(metrics->>'link_clicks')::int clicks,
(metrics->>'landing_page_views')::int views from paid where series='daily' order by 2,1,3,6
),
src_reels as (
with s as (select s.property_id,s.source_video_id,s.source_video_version,min(s.published_at) pub,count(distinct s.id) posts from public.social_posts_legacy s where s.status='published' and s.published_at<now() and s.source_video_id is not null group by 1,2,3), costs as (select c.run_id,c.property_id,sum(c.total_cost::numeric)filter(where c.workflow_name='social_video') usd,count(*)filter(where c.classification='unresolved') gaps from labeled c join portfolio p on p.id=c.property_id where c.created_at<now() and c.workflow_name='social_video' group by 1,2)
select p.name,dense_rank() over(order by v.run_id) as job,dense_rank() over(order by v.video_id) as creative,v.version,v.spec_version as spec,v.status,v.finished_asset_id is not null as finished,(v.created_at at time zone 'America/New_York')::date as day,(s.pub at time zone 'America/New_York')::date as published,s.posts,c.usd,c.gaps from public.social_video_videos v join portfolio p on p.id=v.property_id left join s on s.property_id=p.id and s.source_video_id=v.video_id and s.source_video_version=v.version left join costs c on c.property_id=p.id and c.run_id=v.run_id where v.created_at<now() order by day desc
),
src_check as (
select p.name,count(*) events,sum(c.total_cost::numeric)::text usd,sum(c.total_cost::numeric) filter(where c.created_at between p.began and p.live)::text launch, sum(c.total_cost::numeric) filter(where c.created_at>='2026-12-01 05:00Z'::timestamptz)::text mtd from portfolio p join public.cost_events c on c.property_id=p.id where c.created_at<now() group by 1
),
src_visits as (
select p.name,(s.first_seen_at at time zone 'America/New_York')::date as day,count(*) visits,count(*)filter(where exists(select from public.cta_clicks c where c.visitor_session_id=s.id and c.property_id=p.id and c.redirected and c.cta_type in ('check_availability','book_now') and c.clicked_at>=s.first_seen_at and c.clicked_at<(select ((last_day+1)::timestamp at time zone 'America/New_York') from limits))) intents from portfolio p join public.visitor_sessions s on p.id=s.property_id join public.property_paid_campaign_setup a on a.property_id=p.id and s.utm_campaign='property-'||p.id||'-m'||a.phase where s.utm_medium='paid_social' and s.utm_source in ('fb','ig','facebook','instagram') and exists (select from jsonb_array_elements(a.originals) v where v->>'video_id'=s.utm_content) and s.first_seen_at>='2026-12-10 05:00Z' and s.first_seen_at<(select ((last_day+1)::timestamp at time zone 'America/New_York') from limits) group by 1,2
),
src_conversions as (
select (s.created_at at time zone 'America/New_York')::date as day, count(*) forms, count(authenticated_at) verified,count(completed_at) completed,count(distinct s.account_id) accounts from public.signup_attempts s where s.created_at>='2026-12-01 05:00Z'::timestamptz and s.created_at<now() group by 1
),
src_pub as (
select p.name,(s.published_at at time zone 'America/New_York')::date as day,s.platform,s.content_type as kind,count(*) n,count(s.zernio_post_id) receipts from portfolio p join public.social_posts_legacy s on s.property_id=p.id where s.status='published' and s.published_at<now() group by 1,2,3,4
),
src_pmcs as (
select 'PMC '||row_number()over(order by a.id) as label,count(p.id) properties, count(p.id)filter(where p.go_live_at is not null) launched from public.accounts a left join public.properties p on p.account_id=a.id and p.archived_at is null where a.account_type='pmc' and a.record_scope='customer' and a.archived_at is null group by a.id
),
src_budgets as (
select p.name,c.phase,c.budget_usd as budget,(c.starts_at at time zone 'America/New_York')::date as start,(c.ends_at at time zone 'America/New_York')::date as stop from portfolio p join public.property_paid_campaign_setup c on c.property_id=p.id order by 1,2
),
src_sources as (
select case when coalesce(s.acquisition#>>'{first,gclid}','')<>'' or ((s.acquisition#>>'{first,utm_source}') in ('google','googleads') and s.acquisition#>>'{first,utm_medium}' in ('paid','paid_search','ppc','cpc')) then 'Google Ads' when (s.acquisition#>>'{first,utm_source}') in ('fb','ig','an','facebook','instagram','meta') and s.acquisition#>>'{first,utm_medium}' in ('paid','paid_social','cpc') then 'Meta' else 'Other or unknown' end network, count(*) forms,count(s.authenticated_at) verified,count(distinct s.account_id) accounts from public.signup_attempts s where s.created_at>='2026-12-01 05:00Z'::timestamptz and s.created_at<now() group by 1
),
src_boosts as (
with  vids as (select p.name,p.id, v.video_id,v.version,dense_rank() over(order by v.run_id) as job,dense_rank() over(order by v.video_id) as creative from public.social_video_videos v join portfolio p on p.id=v.property_id where v.created_at<now())
select v.name,v.job,v.creative,k.phase from vids v join public.property_paid_campaign_setup k on k.property_id=v.id cross join lateral jsonb_array_elements(k.originals) a where a->>'video_id'=v.video_id::text and (a->>'version')::int=v.version order by 1,2
),
src_audit as (
select name as property,split_part(ad,' ',2)::int ad,starts_on first_day,ends_on last_day,currency,
(metrics->>'spend')::numeric as control from paid where series='total'
),
src_window as (
select now() cutoff,today as "end",last_day as "deliveryEnd", (select min(starts_on) from paid where series='daily') as "deliveryStart" from limits
),
extract as (select jsonb_build_object(
 'props',(select jsonb_agg(x order by x::text) from src_props x),
 'entries',(select jsonb_agg(x order by x::text) from src_entries x),
 'ads',(select jsonb_agg(x order by x::text) from src_ads x),
 'reels',(select jsonb_agg(x order by x::text) from src_reels x),
 'check',(select jsonb_agg(x order by x::text) from src_check x),
 'visits',(select jsonb_agg(x order by x::text) from src_visits x),
 'conversions',(select jsonb_agg(x order by x::text) from src_conversions x),
 'pub',(select jsonb_agg(x order by x::text) from src_pub x),
 'pmcs',(select jsonb_agg(x order by x::text) from src_pmcs x),
 'budgets',(select jsonb_agg(x order by x::text) from src_budgets x),
 'sources',(select jsonb_agg(x order by x::text) from src_sources x),
 'boosts',(select jsonb_agg(x order by x::text) from src_boosts x),
 'audit',(select jsonb_agg(x order by x::text) from src_audit x),
 'window',(select jsonb_agg(x order by x::text) from src_window x))::text as body)
select body, encode(sha256(convert_to(body,'UTF8')),'hex') as digest from extract;
rollback;
