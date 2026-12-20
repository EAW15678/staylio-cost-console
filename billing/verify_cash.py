"""Offline Stripe balance and cash reconciliation. No writes or network access.

Usage: python billing/verify_cash.py --dashboard /private/economics.json < /private/stripe.json

Input is a JSON object containing balance_transactions, charges, invoices,
invoice_payments, refunds and subscriptions. Each is a complete Stripe list
with data and has_more=false. Merge paginated responses first. Keep Stripe's
integer USD cents and Unix timestamps. Replace identifiers consistently with
opaque aliases, omit contact/payment details, and supply test_charge_ids as an
explicit array of aliases for known production test charges (possibly empty).
Optional property_by_charge maps aliases to the dashboard property label.
Never infer a test or customer assignment from the amount. No raw identifiers
or property names appear in the output.

Intended for matched, simple, paid subscription invoices. Unsupported credits,
taxes, partial payments, disputes and links spanning the export window require
review rather than a guessed assignment. The dashboard cutoff is exclusive.
"""
import argparse
from collections import Counter
from datetime import date, datetime, time, timezone
from decimal import Decimal, InvalidOperation
import json
import sys
from zoneinfo import ZoneInfo

ET = ZoneInfo("America/New_York")


def check(ok, why):
    if not ok:
        raise ValueError(why)


def cents(value):
    check(type(value) is int, "Expected integer cents")
    return value


def dollars(value):
    n = Decimal(str(value)) * 100
    check(n.is_finite() and n == n.to_integral_value(), "Invalid dashboard money")
    return int(n)


def reconcile(export, dashboard):
    window, = dashboard["info"]
    start = datetime.combine(date.fromisoformat(window["start"]), time.min, ET)
    end = datetime.fromisoformat(window.get("cashTime", window["cutoff"]).replace("Z", "+00:00"))
    check(end.tzinfo and start < end, "Window must include an explicit timezone")

    def index(key):
        block = export[key]
        check(block["has_more"] is False and isinstance(block["data"], list),
              "Incomplete Stripe list")
        result = {}
        for row in block["data"]:
            alias = row["id"]
            check(isinstance(alias, str) and alias and alias not in result, "Duplicate or missing record")
            check(row["currency"] == "usd" and row.get("livemode", True) is True,
                  "Unexpected currency or sandbox data")
            result[alias] = row
        return result

    tx = index("balance_transactions")
    charges = index("charges")
    invoices = index("invoices")
    payments = index("invoice_payments")
    refunds = index("refunds")
    subscriptions = index("subscriptions")
    tests = export["test_charge_ids"]
    check(isinstance(tests, list) and len(set(tests)) == len(tests) and set(tests) <= charges.keys(),
          "Check explicit test charge annotations")
    mapping = export.get("property_by_charge")
    if mapping is not None:
        check(isinstance(mapping, dict) and mapping.keys() <= charges.keys(), "Unknown property mapping")

    invoice_for_intent = {}
    paid_invoices = set()
    for row in payments.values():
        if row["status"] != "paid":
            continue
        inv = invoices[row["invoice"]]
        intent = row["payment"]["payment_intent"]
        check(intent and intent not in invoice_for_intent and inv["id"] not in paid_invoices,
              "Unmatched or split invoice payments")
        check(inv["status"] == "paid" and cents(inv["amount_paid"]) == cents(row["amount_paid"]),
              "Invoice payment differs")
        sub_id = (inv.get("parent") or {}).get("subscription_details", {}).get("subscription") or inv.get("subscription")
        check(subscriptions[sub_id]["customer"] == inv["customer"], "Subscription customer differs")
        paid_invoices.add(inv["id"])
        invoice_for_intent[intent] = inv
    check(paid_invoices == {k for k, v in invoices.items() if v["status"] == "paid"},
          "Missing paid invoice links")

    customer_net = Counter()
    active_accounts = set()
    for row in subscriptions.values():
        if row["status"] == "active":
            active_accounts.add(row["customer"])
    amounts = Counter()
    refunded = Counter()
    linked = {}
    for key, row in charges.items():
        if row["status"] != "succeeded":
            check(row["status"] == "failed" and not row.get("balance_transaction"),
                  "Unsettled charges need review")
            continue
        inv = invoice_for_intent.pop(row["payment_intent"])
        subtotal = cents(inv["subtotal"])
        discount = sum(cents(line["amount"]) for line in inv["total_discount_amounts"])
        amount = cents(row["amount"])
        check(inv["customer"] == row["customer"] and subtotal - discount == cents(inv["total"])
              == inv["amount_paid"] == amount > 0, "Review gross, tax, credits or discount")
        item = tx[row["balance_transaction"]]
        check(item["source"] == key and item["amount"] == amount
              and item["type"] in ("payment", "charge"), "Payment balance mismatch")
        linked[item["id"]] = key
        cat = "test" if key in tests else "customer"
        amounts[cat + "_list"] += subtotal
        amounts[cat + "_discount"] += discount
        amounts[cat + "_gross"] += amount
        if key not in tests:
            customer_net[row["customer"]] += amount
    check(not invoice_for_intent, "Unmatched invoice payment")
    for key, row in refunds.items():
        if row["status"] != "succeeded":
            check(row["status"] in ("failed", "canceled") and not row.get("balance_transaction"),
                  "Refund needs review")
            continue
        charge = row["charge"]
        check(charges[charge]["status"] == "succeeded", "Refund without a successful charge")
        item = tx[row["balance_transaction"]]
        amount = cents(row["amount"])
        check(item["source"] == key and item["amount"] == -amount < 0
              and item["type"] in ("refund", "payment_refund"), "Refund balance mismatch")
        linked[item["id"]] = charge
        refunded[charge] += amount
        amounts[("test" if charge in tests else "customer") + "_refund"] += amount
        if charge not in tests:
            customer_net[charges[charge]["customer"]] -= amount
    for key, row in charges.items():
        check(refunded[key] == cents(row["amount_refunded"]) <= row["amount"],
              "Refund totals differ from charges")

    cash_rows = Counter()
    for key, item in tx.items():
        stamp = datetime.fromtimestamp(cents(item["created"]), timezone.utc)
        check(start <= stamp < end, "Balance extract exceeds dashboard window")
        day = stamp.astimezone(ET).date().isoformat()
        kind = item["type"]
        gross, fee = cents(item["amount"]), cents(item["fee"])
        check(gross - fee == cents(item["net"]), "Balance net mismatch")
        if key in linked:
            amounts["processing"] += fee
            amounts[("test" if linked[key] in tests else "customer") + "_processing"] += fee
        elif kind == "stripe_fee":
            desc = item.get("description") or ""
            label = next((k for k in ("Radar", "Billing") if desc.startswith(k)), "other")
            fee, gross = fee - gross, 0
            amounts[label.lower()] += fee
        elif kind in ("topup", "payout") and fee == 0:
            continue
        else:
            raise ValueError("Unmatched balance movement or additional fee")
        prop = mapping.get(linked.get(key)) if mapping is not None else None
        cash_rows[day, kind, gross, fee, linked.get(key) in tests, prop] += 1
        amounts["fees"] += fee
        amounts["net_after_fees"] += gross - fee

    reported = Counter((r["day"], r["type"], dollars(r["amount"]), dollars(r["fee"]),
                        r["trial"], r["name"] if mapping is not None else None)
                       for r in dashboard["cash"])
    check(reported == cash_rows, "Dashboard cash, fees, test labels or property assignments differ")
    return {"transactions": len(tx), "cash_rows": cash_rows.total(),
            "paid_invoices": len(paid_invoices), "customer_accounts_paid": len(customer_net),
            "accounts_with_positive_net_receipts": sum(v > 0 for v in customer_net.values()),
            "active_accounts_with_positive_net_receipts": sum(
                v > 0 and customer in active_accounts for customer, v in customer_net.items()),
            "customer_net_cents": sum(customer_net.values()),
            "property_mapping_checked": mapping is not None, "usd_cents": dict(amounts)}


if __name__ == "__main__":
    args = argparse.ArgumentParser(description=__doc__)
    args.add_argument("--dashboard", required=True)
    opts = args.parse_args()
    try:
        with open(opts.dashboard, encoding="utf-8") as source:
            data = json.load(source, parse_float=Decimal)
        print(json.dumps(reconcile(json.load(sys.stdin), data), sort_keys=True))
    except (OSError, ValueError, TypeError, KeyError, AttributeError, InvalidOperation, OverflowError):
        sys.exit("Cash verification failed. Check coverage, links and amounts before using this edition.")
