-- Run with a Test migration role. Leaves no fixture records.
begin;
do $$
declare
 doc jsonb='[{"vendor":"vercel","ref":"rollback-fixture-cc","paid":"2026-01-01","account":"rollback-only","evidence":"test fixture","cents":1200,"currency":"USD","revision":1,"lines":[{"class":"platform","product":"Plan","cents":1500},{"class":"credit","product":"Credit","cents":-300}]}]';
 changed jsonb;
begin
 if cost_workbench.import_batch(doc)<>1 then raise exception 'Initial insert'; end if;
 if cost_workbench.import_batch(doc)<>0 then raise exception 'Replay failed'; end if;
 begin
 perform cost_workbench.import_batch(jsonb_set(doc,'{0,cents}','999'));
 raise exception 'Accepted imbalance';
 exception when raise_exception then if sqlerrm<>'Invalid USD statement or line total' then raise; end if; end;
 begin
 perform cost_workbench.import_batch(jsonb_set(doc,'{0,currency}','"EUR"'));
 raise exception 'Accepted foreign currency';
 exception when raise_exception then if sqlerrm<>'Invalid USD statement or line total' then raise; end if; end;
 changed=jsonb_set(jsonb_set(doc,'{0,cents}','1100'),'{0,lines,1,cents}','-400');
 begin
 perform cost_workbench.import_batch(changed);
 raise exception 'Accepted conflicting same revision';
 exception when raise_exception then if sqlerrm<>'Different statement with same revision' then raise; end if; end;
 perform cost_workbench.import_batch(jsonb_set(changed,'{0,revision}','2'));
 if (select sum(amount) from cost_workbench.bills where ref='rollback-fixture-cc') is distinct from 11 then raise exception 'Revision did not supersede'; end if;
 if has_table_privilege('cost_console_test_importer','cost_workbench.statement','select')
 or has_table_privilege('authenticated','cost_workbench.statement','select')
 or has_function_privilege('authenticated','cost_workbench.import_batch(jsonb)','execute')
 or has_function_privilege('anon','public.cost_console_test_report(date,date)','execute')
 or not has_function_privilege('cost_console_test_importer','cost_workbench.import_batch(jsonb)','execute')
 then raise exception 'Invalid grants'; end if;
end $$;
select 'passed' as invoice_controls;
rollback;

begin;
insert into public.cost_events(id,vendor,service,units,unit_name,total_cost,discriminator)
select -720500-i,'anthropic','rollback_test',1,'tokens',0.25,'http1:'||repeat('b',64)||':200:1:'||gen_random_uuid()::text
from generate_series(1,2) i;
do $$
begin
 if (select count(*) from cost_workbench.request_log where service='rollback_test')<>2
 or (select sum(amount) from cost_workbench.events where service='rollback_test') is distinct from 0.25
 then raise exception 'Provider replay incorrectly billed'; end if;
end $$;
rollback;
