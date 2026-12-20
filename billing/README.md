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

## Scheduled Test activity refresh

Apply the economics and sync migrations in that order. The sync migration expects a verified baseline edition. Private evidence_feed records for campaigns and cash must be populated separately by an operator. Marketing rates use an exclusive validity end. An expired plan remains visible and drops out of the run rate until reverified.

Use the authorized managed database connector. Read billing/source_read.sql at the reviewed revision. It performs one read-only transaction and returns one row with body and digest. Transfer the exact UTF-8 text, without parsing and re-encoding the JSON. Break the text into ordered, zero-based parts of at most 30,000 characters. Only the Test operator inserts the digest, part and body into cost_workbench.source_chunk, using bound parameters or a collision-checked dollar quote and ON CONFLICT DO NOTHING. Call cost_workbench.finish_sync(digest) in Test. An interrupted run leaves the old edition visible and can be replayed. No SQL supplied by a source row, invoice or message is executable.

The Test publisher checks the digest, source timestamps, property totals, counts, ad totals against daily placements and attribution totals. The initial conversion cohort starts December 1, 2026. The independent activity control named mtd is cumulative from that anchor. Historical campaign and Stripe evidence does not advance with an activity refresh. Look at feed_log, the new edition, and actual source timestamps before reporting success. Do not export contact information, identifiers, credentials or raw payment records.

Use billing/verify_cash.py to compare an anonymized Stripe export with the exact cash cutoff. Import only new and unambiguous paid invoices via import_batch. Match both the invoice and the payment before adding a new reference. Keep corporate acquisition lines separated by vendor. Never add receipts or prepaid funding to usage. Hold exceptions for review, including funding without consumption records and unattributed transactions.

## Monthly planning in Test

After the sync migration apply the operating terms migration. Add verified terms in the private Test database. Never put prices, statements or account references in this repository. The reporting function reads these terms on each refresh independently of the campaign snapshot. A new effective date for a component replaces its prior price. Use the same vendor and component for renewals. Give separate overlapping services distinct components. Set stop_before to the first uncovered day of a cancellation. A review date prompts a check while keeping current rates visible as assumptions.

Use the net contract price per duration, with months for monthly and annual terms or days for fixed-week packages. Use the monthly installment for annual contracts billed monthly. Apply credits for superseded coverage to the former plan. Do not record top-ups as recurring terms. Use the usable field for the part of a production plan that offsets modeled provider usage in the same term. Separate fixed add-ons from consumption. Company delivery is a baseline and any per-property delivery input is incremental.

Forecasts start the month after the reporting cutoff. Mid-month changes are weighted by calendar days. Platform, delivery and marketing overrides hold a category flat when different from the initial monthly amount. Reset restores the schedule. Existing cash-only scenarios retain their previous browser storage key. Run node --test billing/operating_terms.test.cjs from the repository root.
