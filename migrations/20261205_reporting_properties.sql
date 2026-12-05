BEGIN;

-- Expose reporting eligibility without granting access to additional source columns.
CREATE OR REPLACE VIEW cost_console.reporting_properties
WITH (security_barrier = true) AS
SELECT p.id, p.name, p.account_id,
       CASE WHEN p.archived_at IS NULL
                 AND p.status IN ('pending', 'draft', 'onboarding', 'active')
                 AND a.archived_at IS NULL
                 AND a.status IN ('trial', 'active')
                 AND (p.status = 'active'
                      OR a.created_at >= TIMESTAMPTZ '2026-12-03 00:00:00 America/New_York'
                      OR p.slug IN ('vista-azule', 'the-brant-cottage', 'quintessential-hideaway', 'stargazers-estate'))
            THEN 'active' ELSE 'inactive' END AS reporting_status
FROM public.properties p
JOIN public.accounts a ON a.id = p.account_id
WHERE a.record_scope = 'customer'
  AND p.slug IS DISTINCT FROM 'f07-upload-check-b5371692';

REVOKE ALL ON cost_console.reporting_properties FROM PUBLIC, anon, authenticated;
GRANT SELECT ON cost_console.reporting_properties TO cost_console_reader;

COMMIT;
