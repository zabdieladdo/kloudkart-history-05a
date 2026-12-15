"""Schema contracts. Drift fails the run; a drifting source file is listed in quarantine.source_files first.

  check_files  compares Parquet footers with the source contract BEFORE Spark reads anything
  check_frame  compares a DataFrame with the target table contract before a write (no silent casts)
  check_tables compares live Iceberg tables with the contract:
               spark-submit /home/jovyan/work/jobs/schema_contract.py
"""
import os
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

import common as C


class SchemaDrift(Exception):
    pass


def _arrow_name(t):
    if pa.types.is_timestamp(t):
        return "timestamp" if t.tz else "timestamp_ntz"
    if pa.types.is_decimal(t):
        return f"decimal({t.precision},{t.scale})"
    return {"int32": "int", "int64": "bigint", "string": "string", "large_string": "string", "double": "double", "date32[day]": "date"}.get(str(t), str(t))


def file_problem(path, contract):
    want = dict(C.SOURCE[contract])
    got = {f.name: _arrow_name(f.type) for f in pq.read_schema(path)}
    bits = [f"missing {c}" for c in want if c not in got] + [f"unexpected {c}" for c in got if c not in want]
    bits += [f"{c}: expected {want[c]}, found {got[c]}" for c in want if c in got and got[c] != want[c]]
    return "; ".join(bits)


def check_files(spark, files, contract, run_id):
    """`files` = list of paths. Returns the number checked or raises SchemaDrift after recording the bad files."""
    with ThreadPoolExecutor(8) as ex:
        bad = [(f, p) for f, p in zip(files, ex.map(lambda f: file_problem(f, contract), files)) if p]
    if bad:
        C.ensure_table(spark, "quarantine.source_files")
        rows = [(os.path.relpath(f, C.DATA), contract, p, "schema_drift", run_id) for f, p in bad]
        (spark.createDataFrame(rows, "src_file string, contract string, detail string, reason string, run_id string")
         .withColumn("quarantined_at", F.current_timestamp()).writeTo(C.table("quarantine.source_files")).append())
        raise SchemaDrift(f"{len(bad)} file(s) break contract {contract}; first: {rows[0][0]}: {bad[0][1]}")
    return len(files)


def check_frame(df, name):
    want = [(n, t) for n, t, _ in C.TABLES[name][0]]
    got = dict(df.dtypes)
    bad = [f"missing {n}" for n, _ in want if n not in got] + [f"unexpected {n}" for n in got if n not in dict(want)]
    bad += [f"{n}: contract {t}, frame {got[n]}" for n, t in want if n in got and got[n] != t]
    if bad:
        raise SchemaDrift(f"{name}: " + "; ".join(bad))
    return df.select(*[n for n, _ in want])


def check_tables(spark):
    ok = True
    for name, (cols, _, _) in C.TABLES.items():
        if not spark.catalog.tableExists(C.table(name)):
            print(f"   {name}: not created yet")
            continue
        live = [(f.name, f.dataType.simpleString(), f.nullable) for f in spark.table(C.table(name)).schema.fields]
        same = live == cols
        ok &= same
        print(f"   {name}: {'PASS' if same else 'FAIL ' + str(sorted(set(live) ^ set(cols)))}")
    return ok


if __name__ == "__main__":
    s = C.get_spark("schema_contract")
    good = check_tables(s)
    s.stop()
    raise SystemExit(0 if good else 1)
