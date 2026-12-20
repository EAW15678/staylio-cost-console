"""Load private normalized invoices from stdin into the Test database only."""
import argparse
import json
import os
import sys
from datetime import date


def validate(items):
    if not isinstance(items, list) or not items:
        raise ValueError('Expected a nonempty array')
    fields = set('vendor account ref revision paid evidence currency cents lines'.split())
    for doc in items:
        if set(doc) != fields or doc['currency'] != 'USD':
            raise ValueError('Invalid statement fields or currency')
        for key in ('vendor','account','ref','paid','evidence'):
            if not isinstance(doc[key], str) or not doc[key].strip():
                raise ValueError('Missing ' + key)
        date.fromisoformat(doc['paid'])
        if type(doc['revision']) is not int or doc['revision'] < 1:
            raise ValueError('Invalid revision')
        if type(doc['cents']) is not int or not isinstance(doc['lines'], list) or not doc['lines']:
            raise ValueError('Expected cents and nonempty lines')
        for line in doc['lines']:
            if set(line) != {'class','product','cents'} or type(line['cents']) is not int:
                raise ValueError('Invalid line')
            if not isinstance(line['product'],str) or not line['product'].strip():
                raise ValueError('Missing product')
        if sum(line['cents'] for line in doc['lines']) != doc['cents']:
            raise ValueError('Unbalanced lines')
    return items


def main():
    import psycopg
    from psycopg.types.json import Jsonb
    from psycopg.conninfo import conninfo_to_dict
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply',action='store_true')
    parser.add_argument('--stripe', action='store_true')
    args = parser.parse_args()
    if args.stripe:
        from stripe_fees import normalize
        docs = normalize(json.load(sys.stdin), os.environ['STRIPE_ACCOUNT'])
        query = 'select cost_workbench.import_fees(%s)'
    else:
        docs = validate(json.load(sys.stdin))
        query = 'select cost_workbench.import_batch(%s)'
    dsn = conninfo_to_dict(os.environ['COST_TEST_DSN'])
    if dsn.get('host') != 'db.tdquwfrvjzzzhusyatmq.supabase.co' or set(dsn)-{
            'host','user','password','dbname','sslrootcert','port','sslmode'}:
        raise SystemExit('Direct Test DSN required')
    dsn.update(sslmode='verify-full',connect_timeout=10)
    with psycopg.connect(**dsn) as db:
        db.execute('set local role cost_console_test_importer')
        n = db.execute(query,(Jsonb(docs),)).fetchone()[0]
        if not args.apply:
            db.rollback()
    print('Committed' if args.apply else 'Rolled back', n, 'new versions from', len(docs), 'documents')


if __name__ == '__main__':
    main()
