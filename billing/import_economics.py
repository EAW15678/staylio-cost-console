"""Validate and publish a sanitized economics extract from stdin to Test.

Use --check for offline validation. With COST_TEST_DSN set to the direct Test
postgres connection, default execution runs the import and rolls it back.
Only --apply commits. Edition names use YYYY-MM-DD.N and are immutable.
Billing tables are independent. Never include raw source IDs or credentials.
"""
import argparse
import json
import os
import re
import sys
from collections import defaultdict
from datetime import date
from decimal import Decimal, InvalidOperation

HOST = "db.tdquwfrvjzzzhusyatmq.supabase.co"
# Only these arrays belong to the extract. The report joins billing evidence
# directly from private Test tables, irrespective of fields in an input export.
FIELDS = {
    "info": "start end cutoff readTime spendStart spendEnd deliveryStart deliveryEnd",
    "props": "name kind portfolio status began live transfers",
    "check": "name events usd launch mtd",
    "entries": "name day phase w vendor part unit repair n gaps usd units",
    "ads": "name day platform currency campaign ad usd impressions clicks views",
    "budgets": "name phase budget start stop",
    "campaigns": "network label usd",
    "cash": "name day amount fee trial type",
    "reels": "name day job creative version spec status finished published posts usd gaps",
    "boosts": "name job creative phase",
    "pub": "name day platform kind n receipts",
    "visits": "name day visits intents",
    "conversions": "day forms verified completed accounts",
    "sources": "network forms verified accounts",
    "pmcs": "label launched properties",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def amount(value):
    result = Decimal(str(value))
    require(result.is_finite(), "Non-finite amount")
    return result


def validate(data):
    require(re.fullmatch(r"\d{4}-\d{2}-\d{2}\.[1-9]\d*", data["edition"]), "Invalid edition")
    require(len(data["info"]) == 1, "Expected one reporting window")
    meta = data["info"][0]
    start, end, first, last, mtd, through = (
        date.fromisoformat(meta[k]) for k in
        ("start", "end", "deliveryStart", "deliveryEnd", "spendStart", "spendEnd"))
    require(start <= mtd <= through <= end and start <= first <= last <= end, "Inconsistent dates")
    require(data["edition"].split(".")[0] == meta["end"], "Edition date mismatch")
    names = {row["name"] for row in data["props"]}
    require(names and len(names) == len(data["props"]) and None not in names,
            "Missing or ambiguous property")
    for key, columns in FIELDS.items():
        required = set(columns.split())
        allowed = required | ({"cashTime", "toolsTime"} if key == "info" else set()) | ({"name", "clicks", "impressions"} if key == "campaigns" else set())
        if key in ("entries", "reels"):
            allowed |= {"sourceUsd", "adjustment"}
        if key == "entries":
            allowed |= {"classification", "unpriced", "job", "meter", "sourceUnits"}
        require(isinstance(data[key], list) and data[key], "Missing series " + key)
        for row in data[key]:
            require(required <= row.keys() <= allowed, "Unexpected fields in " + key)
            if "sourceUsd" in row or "adjustment" in row:
                require({"sourceUsd", "adjustment"} <= row.keys() and
                        amount(row["sourceUsd"]) + amount(row["adjustment"]) == amount(row["usd"]),
                        "Reviewed amount mismatch")
            for value in row.values():
                require(type(value) in (str, int, float, bool, type(None)), "Unexpected nested data")
                if isinstance(value, str):
                    require(len(value) <= 250 and "@" not in value and "://" not in value
                            and not re.search(r"[a-fA-F0-9]{8}-(?:[a-fA-F0-9]{4}-){3}[a-fA-F0-9]{12}", value),
                            "Remove identifiers, URLs and contact details")
            if "name" in row:
                require(row["name"] in names or (key in ("cash", "campaigns") and row["name"] is None),
                        "Unknown property")
            if "day" in row:
                require(start <= date.fromisoformat(row["day"]) <= end, "Day outside extract")
            for field in ("usd", "fee", "amount", "budget"):
                if field in row and row[field] is not None:
                    amount(row[field])
    require(len(data["check"]) == len(names) and {r["name"] for r in data["check"]} == names,
            "Missing source totals")
    for control in data["check"]:
        rows = [r for r in data["entries"] if r["name"] == control["name"]]
        require(sum(r["n"] for r in rows) == control["events"], "Event count mismatch")
        for key, subset in (("usd", rows), ("launch", [r for r in rows if r["phase"] == "Launch"]),
                            ("mtd", [r for r in rows if ("2026-12-01" if "cashTime" in meta else meta["spendStart"]) <= r["day"] <= meta["end"]])):
            values = [amount(r.get("sourceUsd", r["usd"])) for r in subset if r["usd"] is not None]
            expected = None if control[key] is None else amount(control[key])
            require((sum(values) if values else None) == expected, "Source total mismatch " + key)
    for key, fields in (("ads", "name campaign ad day platform"), ("reels", "name creative version"),
                        ("boosts", "name creative phase"), ("budgets", "name phase"),
                        ("campaigns", "name network label"), ("visits", "name day")):
        require(len({tuple(r.get(k) for k in fields.split()) for r in data[key]}) == len(data[key]),
                "Duplicate records in " + key)
    require(all(r["currency"] == "USD" and first <= date.fromisoformat(r["day"]) <= last
                and r["usd"] is not None for r in data["ads"]), "Invalid ad reporting window or currency")
    for field in ("forms", "verified", "accounts"):
        require(sum(x[field] for x in data["sources"]) == sum(x[field] for x in data["conversions"]),
                "Acquisition totals disagree")
    return {k: data[k] for k in FIELDS}


def publish(db, edition, payload):
    require(db.execute("select current_user,current_database()").fetchone() == ("postgres", "postgres"),
            "Test operator required")
    db.execute("lock table cost_workbench.economics_releases in share row exclusive mode")
    old = db.execute("select pieces from cost_workbench.economics_releases where edition=%s",
                     (edition,)).fetchone()
    if old:
        parts = db.execute("select content from cost_workbench.economics_parts where edition=%s order by part",
                           (edition,)).fetchall()
        existing = defaultdict(list)
        for part, in parts:
            for key, rows in part.items():
                existing[key].extend(rows)
        require(old[0] == len(parts) and existing == payload, "Conflicting edition. Use a new revision")
        return "Identical edition already present"
    latest = db.execute("select edition from cost_workbench.economics_releases order by published desc limit 1").fetchone()
    if latest:
        require((edition[:10], int(edition[11:])) > (latest[0][:10], int(latest[0][11:])),
                "Refusing to replace newer reporting data")
    first = payload["info"][0]
    controls = db.execute(
        "select property,ad,control from cost_workbench.ad_audit where first_day=%s and last_day=%s",
        (first["deliveryStart"], first["deliveryEnd"])).fetchall()
    observed = defaultdict(Decimal)
    for row in payload["ads"]:
        observed[row["name"], row["ad"]] += amount(row["usd"])
    require(controls and observed == {(p, f"Ad {ad}"): value for p, ad, value in controls},
            "Daily placements must match an independent Test ad control for every ad")
    db.execute("insert into cost_workbench.economics_parts(edition,part,content) values (%s,0,%s::jsonb)",
               (edition, json.dumps(payload, allow_nan=False)))
    db.execute("insert into cost_workbench.economics_releases(edition,pieces) values (%s,1)", (edition,))
    return "Prepared new edition"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    flags = parser.add_mutually_exclusive_group()
    flags.add_argument("--check", action="store_true", help="validate offline only")
    flags.add_argument("--apply", action="store_true", help="commit the verified transaction")
    args = parser.parse_args()
    data = json.load(sys.stdin)
    payload = validate(data)
    print("Validated", data["edition"], len(payload["props"]), "properties,",
          sum(x["n"] for x in payload["entries"]), "events,", len(payload["ads"]), "placements")
    if args.check:
        return
    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    dsn = conninfo_to_dict(os.environ["COST_TEST_DSN"])
    require(dsn.get("host") == HOST and dsn.get("user") == "postgres"
            and dsn.get("dbname", "postgres") == "postgres" and dsn.get("port", "5432") == "5432"
            and set(dsn) <= {"host", "user", "password", "dbname", "sslrootcert", "port", "sslmode"}
            and not any(os.getenv(k) for k in ("PGHOSTADDR", "PGSERVICE", "PGOPTIONS")),
            "Use the direct Test postgres DSN only")
    dsn.update(dbname="postgres", port=5432, sslmode="verify-full", connect_timeout=10)
    with psycopg.connect(**dsn) as db:
        db.execute("set local lock_timeout='5s'")
        status = publish(db, data["edition"], payload)
        if not args.apply:
            db.rollback()
    print(status, "·", "committed" if args.apply else "rolled back")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, KeyError, TypeError, InvalidOperation, AttributeError):
        sys.exit("Invalid extract, conflicting edition or invalid Test configuration. No release published.")
