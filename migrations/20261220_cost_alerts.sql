-- Private Test operator task. Only known property work joins the employee
-- queue. Corporate receipts and historical checks have no customer owner.
create function cost_workbench.check_alerts() returns integer
language plpgsql security invoker set search_path='' as $$
declare
  cutoff date=(now() at time zone 'America/New_York')::date;
  employee uuid;
  added integer=0;
begin
 if not pg_try_advisory_xact_lock(20261220,4701) then return 0; end if;
 select f.subject into employee from cost_workbench.readers f join public.users u on u.id=f.subject
 where u.user_type='employee' and u.role='admin' and u.status='active' and u.disabled_at is null
 order by f.subject limit 1;
 if employee is null then return 0; end if;
 with recent as materialized (
  select * from cost_workbench.events where day between cutoff-29 and cutoff
  and created_at<now()-interval '1 hour'
 ), checks(property_id,code,label) as (
  select property_id,'unpriced','Review unpriced activity' from recent where amount is null
  union select r.property_id,'unmapped','Review new providers or workflows' from recent r
  left join cost_workbench.vendor v on r.vendor=v.code where v.code is null or r.bucket='Review'
  union select r.property_id,'rates','Check effective rates' from recent r join public.vendor_rates v
  on r.vendor=v.vendor and (v.unit_name=r.unit_name or v.unit_name='credit' and r.unit_name='credits')
  and r.created_at>=v.effective_from and (v.effective_to is null or r.created_at<v.effective_to)
  where abs(r.amount-r.units*v.unit_cost)>0.00001
  union select t.property_id,'stale','Refresh ad reporting' from public.property_reporting_targets t
  where t.kind='paid' and t.starts_at<now()-interval '2 days' and (t.ends_at is null or t.ends_at>now()-interval '2 days')
  and not exists(select from cost_workbench.media m where m.property_id=t.property_id
  and m.ad_account_id=t.ad_account_id and m.native_id=t.native_id and m.observed_at>now()-interval '2 days')
  union select h.property_id,'ads','Compare daily placements and ad totals' from public.property_reporting_history h
  join public.property_reporting_targets t on h.property_id=t.property_id and h.kind=t.kind
  and h.native_id=t.native_id and h.source_id=t.source_id
  where h.kind='paid' and h.platform='all' and h.series in ('total','period') and h.ends_on between cutoff-29 and cutoff-1
  and round((h.metrics->>'spend')::numeric,2) is distinct from
  (select round(sum(m.amount),2) from cost_workbench.media m where m.day between h.starts_on and h.ends_on
   and m.ad_account_id=t.ad_account_id and m.native_id=h.native_id and m.property_id=h.property_id and m.currency=h.currency)
 )
 insert into public.hitl_queue_items(account_id,property_id,queue_type,priority,status,created_by_type,assigned_to_user_id,
 reason_code,title,description,payload)
 select p.account_id,p.id,'customer_health','p3','open','system',employee,'cost_console_test_'||c.code,
 'Cost Console · '||c.label,
 'Test only. The financial reader can review the last 30 days in Vendor reconciliation at https://cost-console-test-test.up.railway.app/',
 jsonb_build_object('source','cost_console_test','checked_at',now())
 from checks c join public.properties p on p.id=c.property_id join public.accounts a on a.id=p.account_id
 where a.record_scope='customer' and p.archived_at is null and a.archived_at is null
 and not exists(select from public.hitl_queue_items q where q.reason_code='cost_console_test_'||c.code
 and q.property_id=p.id and (q.status in ('open','in_progress') or q.updated_at>now()-interval '7 days'));
 get diagnostics added=row_count;
 return added;
end $$;
revoke all on function cost_workbench.check_alerts() from public,anon,authenticated;
