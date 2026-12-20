-- No payment details or customer identifiers leave the importer. The complete
-- balance transaction extract is grouped into one version per fee type and day.
create function cost_workbench.import_fees(items jsonb) returns integer
language plpgsql security definer set search_path='' as $$
declare item jsonb; total integer=0; changed integer; paid date;
begin
 if jsonb_typeof(items) is distinct from 'array' then raise exception 'Expected array'; end if;
 for item in select value from jsonb_array_elements(items) loop
 if coalesce(item->>'class','') not in ('Processing','Billing','Radar','Other')
 or coalesce(item->>'currency','')<>'USD' or coalesce(item->>'cents','') !~ '^-?[0-9]+$'
 or coalesce(item->>'day','') !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'
 or coalesce(item->>'account','') !~ '^[a-f0-9]{16}$'
 then raise exception 'Invalid fee'; end if;
 paid=(item->>'day')::date;
 insert into cost_workbench.control as c(vendor,source_key,start_day,end_day,scope,basis,usd)
 values ('stripe',concat('balance-',item->>'account','-',paid,'-',item->>'class'),paid,paid,
 'Balance transactions · '||(item->>'class'),'Daily fee total in ET, net of fee reversals', (item->>'cents')::bigint/100.0)
 on conflict(vendor,source_key) do update set usd=excluded.usd,checked_at=now()
 where c.usd is distinct from excluded.usd;
 get diagnostics changed=row_count;
 total=total+changed;
 end loop;
 return total;
end $$;
revoke all on function cost_workbench.import_fees(jsonb) from public,anon,authenticated;
grant execute on function cost_workbench.import_fees(jsonb) to cost_console_test_importer;
