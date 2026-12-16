"""Compare a laptop report with curated.promo_report (promo_live.csv, read by Spark). Standard library only. Exit 1 if any value differs."""

import csv, sys
from decimal import Decimal as D

a = {r["promo_code"]: r for r in csv.DictReader(open(sys.argv[1]))}
b = {r["promo_code"]: r for r in csv.DictReader(open(sys.argv[2]))}
cols = [c for c in next(iter(b.values())) if c != "promo_code"]
bad = [
    (p, c, b[p][c], a.get(p, {}).get(c))
    for p in b
    for c in cols
    if p not in a or D(a[p][c]) != D(b[p][c])
]
print(
    f"promotions {len(a)} / {len(b)}; columns {len(cols)}; values compared {len(b) * len(cols):,}; different {len(bad)} {bad[:3]}"
)
print(
    "totals:",
    {
        c: str(sum(D(a[p][c]) for p in a))
        for c in (
            "views_all",
            "cart_adds_all",
            "purchases_all",
            "orders",
            "revenue_ghs_provisional",
            "revenue_ghs_provisional_ex_bulk",
        )
    },
)
sys.exit(bool(bad or set(a) != set(b)))
