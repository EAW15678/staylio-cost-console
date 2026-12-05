"""SELECT-only PostgreSQL fixtures for validating the production query builders.

No CREATE/INSERT or persistent fixture data: wrap a generated SELECT with
fixture_query() and execute it using an authorized read-only database connection.
"""
from pathlib import Path

import reporting

FIXTURES = """
fixture_accounts AS (
 SELECT ('00000000-0000-0000-0000-' || lpad(id::text,12,'0'))::uuid AS id, name, 'customer' AS record_scope, 'active' AS status,
        NULL::timestamptz AS archived_at, created_at::timestamptz AS created_at
 FROM (VALUES (1,'Owner A','2026-10-01'),(2,'Owner B','2026-10-01'),
              (3,'Zero owner','2026-12-04'),(4,'Inactive owner','2026-10-01')) x(id,name,created_at)
), fixture_properties AS (
 SELECT ('10000000-0000-0000-0000-' || lpad(id::text,12,'0'))::uuid AS id, name,
        ('00000000-0000-0000-0000-' || lpad(account::text,12,'0'))::uuid AS account_id,
        slug, status, NULL::timestamptz AS archived_at
 FROM (VALUES (1,'Paid house',1,'vista-azule','onboarding'),(2,'Other house',2,'other-house','active'),
              (3,'Zero house',1,'zero-house','active'),(4,'Zero account house',3,'new-house','onboarding'),
              (5,'Paused house',4,'paused-house','paused')) x(id,name,account,slug,status)
), fixture_runs AS (
 SELECT ('20000000-0000-0000-0000-' || lpad(id::text,12,'0'))::uuid AS run_id,
        ('10000000-0000-0000-0000-' || lpad(property::text,12,'0'))::uuid AS property_id,
        'onboard'::text AS workflow, purpose AS run_purpose, status,
        CASE WHEN parent IS NOT NULL THEN ('20000000-0000-0000-0000-' || lpad(parent::text,12,'0'))::uuid END AS parent_run_id,
        '2026-10-13T00:00:00Z'::timestamptz AS started_at, '2026-10-13T01:00:00Z'::timestamptz AS completed_at
 FROM (VALUES (1,1,'build','complete',NULL::int),(2,1,'build','complete',NULL),
              (3,2,'build','complete',NULL),(4,1,'skill_standalone','complete',1),
              (5,1,'recovery','complete',1),(6,2,'skill_standalone','complete',NULL),
              (7,5,'build','complete',NULL)) x(id,property,purpose,status,parent)
), fixture_cost_events AS (
 SELECT id, CASE WHEN property IS NOT NULL THEN ('10000000-0000-0000-0000-' || lpad(property::text,12,'0'))::uuid END AS property_id,
        CASE WHEN run IS NOT NULL THEN ('20000000-0000-0000-0000-' || lpad(run::text,12,'0'))::uuid END AS run_id,
        vendor, service, units, unit_name, total_cost, workflow_name, generation_reason,
        '2026-10-13T00:30:00Z'::timestamptz AS created_at
 FROM (VALUES
 (1,1,1,'elevenlabs','music_guest_bed',60::real,'seconds',1::numeric,'narrate_guest_cards','guest_card_music_silent'),
 (2,1,1,'elevenlabs','tts_guest',200,'characters',2,'narrate_guest_cards','guest_card_narration'),
 (3,1,4,'fal','camera',5,'seconds',8,'generate_motion','camera_clip'),
 (4,1,5,'anthropic','copy',100,'tokens',100,'write_copy','landing_page_copy'),
 (5,1,2,'elevenlabs','tts',300,'characters',3,'narrate','narration_tts'),
 (6,2,6,'anthropic','legacy',1,'calls',7,'unmapped_workflow','other'),
 (7,NULL,NULL,'other','unassigned',1,'calls',2,NULL,NULL),
 (8,5,7,'other','inactive',1,'calls',99,NULL,NULL)
 ) x(id,property,run,vendor,service,units,unit_name,total_cost,workflow_name,generation_reason)
), fixture_vendor_aliases AS (SELECT 'unused'::text AS alias, 'unused'::text AS canonical_vendor_id WHERE FALSE),
fixture_vendors AS (SELECT id AS vendor_id, id AS vendor_name, 'vendor'::text AS category FROM (VALUES ('elevenlabs'),('fal'),('anthropic'),('other')) x(id))
"""


def fixture_query(query):
    eligibility = Path('migrations/20261205_reporting_properties.sql').read_text().split('AS\n', 1)[1].split(';', 1)[0]
    query = query.replace('cost_console.reporting_properties', 'fixture_reporting_properties')
    for relation in ('accounts', 'properties', 'runs', 'cost_events'):
        query = query.replace('public.' + relation, 'fixture_' + relation)
        eligibility = eligibility.replace('public.' + relation, 'fixture_' + relation)
    for relation in ('vendor_aliases', 'vendors'):
        query = query.replace('cost_console.' + relation, 'fixture_' + relation)
    assert '%s' not in query
    return f'WITH {FIXTURES}, fixture_reporting_properties AS ({eligibility}), result AS ({query}) SELECT * FROM result'


def queries():
    return {
        'accounts': fixture_query(reporting.account_costs_query('all', scope='active')[0]),
        'properties': fixture_query(reporting.property_costs_query('all', scope='active')[0]),
        'all_properties': fixture_query(reporting.property_costs_query('all')[0]),
        'inactive_properties': fixture_query(reporting.property_costs_query('all', scope='inactive')[0]),
        'active_ledger': fixture_query(f"SELECT vendor_id, SUM(cost_usd) AS total FROM {reporting.reporting_ledger('active')} l GROUP BY vendor_id"),
        'inactive_ledger': fixture_query(f"SELECT vendor_id, SUM(cost_usd) AS total FROM {reporting.reporting_ledger('inactive')} l GROUP BY vendor_id"),
        'builds': fixture_query(reporting.ReportingRepository._BUILDS_SQL.format(
            where='TRUE', prop='', ledger=reporting.reporting_ledger('active'), inventory=reporting.reporting_inventory('active')).replace('LIMIT %s', 'LIMIT NULL')),
        'components': fixture_query(reporting.BUILD_COMPONENTS_SQL.format(
            where='TRUE', scope='', ledger=reporting.reporting_ledger('active', components=True), inventory=reporting.reporting_inventory('active'))),
        'typical': fixture_query(reporting.TYPICAL_COMPONENTS_SQL.format(where='TRUE', ledger=reporting.reporting_ledger('active', components=True), inventory=reporting.reporting_inventory('active'))),
    }


def validate(name, rows):
    """Expected figures derive from fixture charges, independently of query SQL."""
    if name == 'accounts':
        by_name = {r['account_name']: r for r in rows}
        assert len(rows) == 3
        assert float(by_name['Owner A']['total_cost']) == 114
        assert int(by_name['Owner A']['property_count']) == 2
        assert int(by_name['Owner A']['build_count']) == 2
        assert float(by_name['Owner B']['total_cost']) == 7
        assert float(by_name['Zero owner']['total_cost']) == 0
        assert sum(float(r['total_cost']) for r in rows) == 121
    elif name == 'properties':
        assert len(rows) == 4
        assert sum(float(r['total_cost']) for r in rows) == 121
        assert sum(int(r['build_count']) for r in rows) == 3
        assert sum(int(r['event_count']) for r in rows) == 6
        assert sum(float(c['cost_usd']) for r in rows for c in r['components']) == 121
        labels = {c['component'] for r in rows for c in r['components']}
        assert 'unmapped_workflow' in labels and '(No workflow recorded)' not in labels
    elif name == 'all_properties':
        assert len(rows) == 5
        assert sum(float(r['total_cost']) for r in rows) == 220
        assert {r['property_name'] for r in rows if r['reporting_status'] == 'inactive'} == {'Paused house'}
    elif name == 'inactive_properties':
        assert len(rows) == 1
        assert rows[0]['property_name'] == 'Paused house'
        assert rows[0]['reporting_status'] == 'inactive'
        assert float(rows[0]['total_cost']) == 99
    elif name == 'active_ledger':
        assert sum(float(r['total']) for r in rows) == 123
        assert [(r['vendor_id'], float(r['total'])) for r in rows if r['vendor_id'] == 'Misc Spend'] == [('Misc Spend', 2)]
    elif name == 'inactive_ledger':
        assert [(r['vendor_id'], float(r['total'])) for r in rows] == [('other', 99)]
    elif name == 'builds':
        by_id = {r['run_id'][-1]: r for r in rows}
        assert len(rows) == 3
        assert [float(by_id[k]['total_cost']) for k in ('1','2','3')] == [11,3,0]
        el = next(v for v in by_id['1']['vendors'] if v['vendor_id'] == 'elevenlabs')
        assert el['units'] is None and el['unit_name'] is None
        el = by_id['2']['vendors'][0]
        assert el['units'] == 300 and el['unit_name'] == 'characters'
    elif name == 'components':
        assert sum(float(r['cost_usd']) for r in rows) == 14
        assert {r['component'] for r in rows} == {'Film','Guest-card music','Guest-card voiceover','Voiceover (film)'}
    elif name == 'typical':
        by_name = {r['component']: r for r in rows}
        for r in rows:
            assert int(r['build_count']) == 3
            assert float(r['median_cost']) == 0
        assert abs(float(by_name['Film']['average_cost']) - 8/3) < 1e-10
        assert abs(float(by_name['Guest-card music']['average_cost']) - 1/3) < 1e-10
