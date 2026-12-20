# Test Cost Console

The web service is built from the test_console directory. The only public database entry point is the reporting RPC. An existing active Test employee admin also needs a row in the private reader table. The web service uses the Test public key only. The dashboard clears its in-memory login after 30 minutes or sign-out.

Apply the workbench migration before the controls migration. The importer role cannot log in. A database operator can grant membership to a dedicated Test billing login with no other rights. Keep the verified Test DSN and trusted root certificate outside the repository. Never put source documents, keys or exports in this public repository.

Use Python 3.11 and psycopg 3. Feed a normalized UTF-8 JSON array from a secure location. The default run checks the batch in a rollback transaction. Use --apply to commit the verified batch. Run verify.sql as the Test migration operator for the independent rollback suite.

    python billing/import_statements.py < "$PRIVATE_DOCUMENTS"
    python billing/import_statements.py --apply < "$PRIVATE_DOCUMENTS"

An illustrative record follows.

    [{"vendor":"vercel","account":"example","ref":"example-01","revision":1,"paid":"2026-01-01","currency":"USD","cents":1200,"evidence":"Example only","lines":[{"class":"platform","product":"Plan","cents":1500},{"class":"credit","product":"Credit","cents":-300}]}]

Choose the stable vendor account and document number. Do not import both a receipt and the invoice for one payment. Replaying a revision is harmless. Corrections must increase the revision. The latest revision wins. Check the source currency, settlement date, adjustments, taxes, service dates and line totals before import. The allowed classes are in import_statement. Record open balances, estimates and provider usage separately in the private control table. Only add a cycle after evidence identifies its service period. Document any residual and retain prior evidence. Never add payments to usage. Authorized operators can run the same import_batch function through the Test SQL connection.

The report uses Eastern time for ledger events and provider dates for ad history. It groups retries separately when a request identifier exists and preserves unidentified rows. Period activity, originating content costs and payment dates describe separate cohorts. Missing data stays unknown. Treat current ownership fallback and any service-day illustration as provisional. Validate vendor accounts and rates and resolve visible exceptions before a separate release. The Test source and schema are not a Production rollout script.

For Stripe use --stripe with STRIPE_ACCOUNT and a complete, deduplicated balance_transactions export for the account and reporting days. Merge pages before import. Only an account digest, fee type, date, currency and cents reach Test. Read fees from transaction fee fields and standalone fee movements. Never add a dashboard fee estimate to the same record. Repeat the entire affected day for corrections. Investigate omitted categories and full reversals manually.

After the controls migration, apply the processor migration followed by the operator grant. The Test project database administrator can assume the importer role for the duration of an import. The web service and authenticated accounts have no import permission.

The Test alerts migration adds the private check_alerts function. schedule_test.sql enables daily checks at 13:15 UTC in Test. Only property-linked exceptions create employee work items. Company-only gaps remain visible to financial readers in the console. Disable the Test schedule with cron.unschedule('cost-console-test-daily') before retiring this integration.
