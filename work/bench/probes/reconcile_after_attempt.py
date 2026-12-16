"""Where every source row went: Stage, Rows, Delta, Reason, from the live tables by left anti join. Fails if a row is missing without a reason.

spark-submit /home/jovyan/work/jobs/reconcile.py          writes work/out/reconciliation.csv
"""

import csv

from pyspark.sql import functions as F

import common as C
from ledger import job

KEY, SRC = ["order_id", "line_no"], ["src_file", "src_row"]
STAGE = {
    "superseded_export": "deduped",
    "duplicate_event_id": "deduped",
    "outside_window": "in-window",
    "duplicate_correction_key": "deduped",
    "no_matching_order_line": "valid",
}
TEXT = {
    "superseded_export": "Nov 2025 re-exported on 2026-01-05; later export kept",
    "duplicate_event_id": "resend file 2026-02-16; first copy kept",
    "outside_window": "event time outside 2024-10-01 to 2026-09-30",
    "duplicate_correction_key": "exact repeated rows",
    "no_matching_order_line": "no matching order line",
}
ORDER = [
    "superseded_export",
    "outside_window",
    "duplicate_event_id",
    "duplicate_correction_key",
    "no_matching_order_line",
]


def trace(label, raw, curated, quarantine, key, note, rows, bad):
    """raw ANTI quarantine (by file and row) must be exactly the curated rows, both ways."""
    # Only the join keys and the reason go into the anti joins, so no payload column is shuffled or spilled.
    raw, curated, quarantine = (
        raw.select(*dict.fromkeys(key + SRC)),
        curated.select(*key),
        quarantine.select(*SRC, "reason"),
    )
    n = raw.count()
    rows.append((f"{label}: raw", n, "", note))
    kept = raw.join(F.broadcast(quarantine.select(*SRC)), SRC, "left_anti")
    gone = {r[0]: r[1] for r in quarantine.groupBy("reason").count().collect()}
    for reason in sorted(gone, key=lambda r: ORDER.index(r) if r in ORDER else 99):
        n -= gone[reason]
        rows.append(
            (
                f"{label}: {STAGE.get(reason, 'after ' + reason)}",
                n,
                -gone[reason],
                TEXT.get(reason, reason),
            )
        )
    checks = {
        "kept ANTI curated": kept.select(*key)
        .join(curated.select(*key), key, "left_anti")
        .count(),
        "curated ANTI kept": curated.select(*key)
        .join(kept.select(*key), key, "left_anti")
        .count(),
        "rows kept minus rows curated": kept.count() - curated.count(),
        "stages minus rows curated": n - curated.count(),
    }
    print(
        f"   {label}: " + "; ".join(f"{k} = {v}" for k, v in checks.items()), flush=True
    )
    bad += [f"{label}: {k} = {v}" for k, v in checks.items() if v]
    return n


def main():
    with job("reconcile", "") as run:
        t = lambda n: run.spark.table(C.table(n))
        rows, bad = [], []
        files = t("raw.orders").select("src_file").distinct().count()
        trace(
            "orders",
            t("raw.orders"),
            t("curated.order_lines"),
            t("quarantine.orders"),
            KEY + ["src_file"],
            f"{files} export files",
            rows,
            bad,
        )
        trace(
            "corrections",
            t("raw.corrections"),
            t("curated.corrections_applied"),
            t("quarantine.corrections"),
            KEY,
            "parsed rows",
            rows,
            bad,
        )
        total = 0
        for layout in ("old", "new"):
            only = F.col("layout") == layout
            total += trace(
                f"clickstream {layout}",
                t("raw.events").where(only),
                t("curated.events").where(only),
                t("quarantine.events").where(only),
                ["event_id"],
                "source files",
                rows,
                bad,
            )
        rows.append(("clickstream: curated total", total, "", "old plus new"))
        run.rows_in, run.rows_out = (
            t("raw.orders").count()
            + t("raw.corrections").count()
            + t("raw.events").count(),
            len(rows),
        )
        with open(
            f"{C.OUT}/reconciliation{'_' + C.PREFIX.strip('_') if C.PREFIX else ''}.csv",
            "w",
            newline="",
        ) as f:
            csv.writer(f).writerows([("Stage", "Rows", "Delta", "Reason")] + rows)
        for r in rows:
            print(
                "   " + " | ".join(f"{v:,}" if isinstance(v, int) else v for v in r),
                flush=True,
            )
        if bad:
            raise AssertionError("rows missing without a reason: " + "; ".join(bad))
        print(
            "   every source row is in curated or in quarantine with a reason",
            flush=True,
        )


if __name__ == "__main__":
    main()
