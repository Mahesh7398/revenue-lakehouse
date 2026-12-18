"""Shared source contract and reference implementation for tiny fixtures."""
from datetime import date
from collections import defaultdict

REGIONS = ("APAC", "EMEA", "NA")
PRODUCTS = ("Analytics", "CRM", "Support")
FIELDS = ("event_id", "order_id", "version", "op", "order_date",
          "customer_id", "region", "product", "amount_cents")

def valid(e):
    try:
        return (all(isinstance(e[k], str) and e[k].strip() for k in
                    ("event_id", "order_id", "customer_id"))
                and type(e["version"]) is int and e["version"] >= 1
                and e["op"] in ("UPSERT", "DELETE")
                and date.fromisoformat(e["order_date"]).isoformat() == e["order_date"]
                and e["region"] in REGIONS and e["product"] in PRODUCTS
                and type(e["amount_cents"]) is int and 0 <= e["amount_cents"] <= 10**10)
    except (KeyError, TypeError, ValueError):
        return False

def reference(events):
    """Reference oracle, not distributed execution."""
    latest = {}
    rejected = 0
    for e in events:
        if not valid(e):
            rejected += 1
            continue
        key = e["order_id"]
        rank = (e["version"], e["event_id"], e["order_date"], e["customer_id"],
                e["region"], e["product"], e["amount_cents"], e["op"])
        if key not in latest or rank > latest[key][0]:
            latest[key] = (rank, e)
    live = [e for _, e in latest.values() if e["op"] != "DELETE"]
    gold = defaultdict(lambda: [0, 0])
    for e in live:
        row = gold[e["order_date"][:7], e["region"], e["product"]]
        row[0] += e["amount_cents"]
        row[1] += 1
    return live, dict(gold), rejected
