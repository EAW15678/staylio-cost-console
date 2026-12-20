"""Filter a complete Stripe balance transaction JSON export into daily controls."""
from datetime import datetime, timezone
from hashlib import sha256
from zoneinfo import ZoneInfo


def normalize(data, account):
    if not account.startswith('acct_') or data.get('has_more') is not False:
        raise ValueError('Full account extract required')
    account_key = sha256(account.encode()).hexdigest()[:16]
    totals, seen = {}, set()
    for row in data['data']:
        if row['id'] in seen or row['currency'] != 'usd' or row['amount']-row['fee'] != row['net']:
            raise ValueError('Duplicate, unsupported currency or inconsistent transaction')
        seen.add(row['id'])
        day = datetime.fromtimestamp(row['created'], timezone.utc).astimezone(ZoneInfo('America/New_York')).date().isoformat()
        if row['fee']:
            k = (day, 'Processing' if row['type'] in ('payment','charge','refund','payment_refund') else 'Other')
            totals[k] = totals.get(k,0) + row['fee']
        if row['type'] in ('stripe_fee','stripe_fx_fee','tax_fee'):
            kind = next((k for k in ('Radar','Billing') if (row.get('description') or '').startswith(k)), 'Other')
            k = day, kind
            totals[k] = totals.get(k,0) - row['amount']
    return [dict(day=day, account=account_key, currency='USD', cents=cents, **{'class':kind})
            for (day,kind),cents in sorted(totals.items())]
