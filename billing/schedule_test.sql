-- Enable only on the isolated Test project. No outbound calls or customer contacts.
create extension if not exists pg_cron;
select cron.schedule('cost-console-test-daily','15 13 * * *','select cost_workbench.check_alerts()');
