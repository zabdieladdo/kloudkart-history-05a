"""Land products (Parquet) and the two CSV inputs. A CSV line that does not fit its schema goes to quarantine.reference_lines."""

from pyspark.sql import functions as F

import common as C
from ledger import job
from schema_contract import check_files

PATHS = {
    "products": "reference/products.parquet",
    "promotions": "reference/promotions.csv",
    "corrections": "corrections/finance_corrections.csv",
}


def read_csv(spark, key):
    """(good rows, bad lines). Cached first: Spark refuses to query only the bad-line column of an uncached CSV."""
    df = (
        spark.read.option("header", True)
        .option("enforceSchema", False)
        .option("multiLine", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_bad")
        .schema(C.ddl(C.SOURCE[key]) + ", _bad string")
        .csv(f"{C.DATA}/{PATHS[key]}")
        .withColumn("src_file", F.lit(PATHS[key]))
        .withColumn("src_row", F.monotonically_increasing_id())
    ).cache()
    return df.where("_bad IS NULL").drop("_bad"), df.where("_bad IS NOT NULL").select(
        "src_file", F.col("_bad").alias("raw_line")
    )


def main():
    with job("ingest_reference") as run:
        spark, rid = run.spark, F.lit(run.run_id)
        check_files(spark, [f"{C.DATA}/{PATHS['products']}"], "products", run.run_id)
        products = spark.read.schema(C.ddl(C.SOURCE["products"])).parquet(
            f"{C.DATA}/{PATHS['products']}"
        )
        promos, bad_p = read_csv(spark, "promotions")
        corr, bad_c = read_csv(spark, "corrections")
        run.rows_in = (
            products.count()
            + promos.count()
            + corr.count()
            + bad_p.count()
            + bad_c.count()
        )
        run.wrote(
            "raw.products",
            C.write(
                spark, products.withColumn("run_id", rid), "raw.products", run.run_id
            ),
        )
        run.wrote(
            "raw.promotions",
            C.write(
                spark,
                promos.drop("src_file", "src_row").withColumn("run_id", rid),
                "raw.promotions",
                run.run_id,
            ),
        )
        run.wrote(
            "raw.corrections",
            C.write(
                spark, corr.withColumn("run_id", rid), "raw.corrections", run.run_id
            ),
        )
        bad = (
            bad_p.unionByName(bad_c)
            .withColumn("reason", F.lit("unparseable_line"))
            .withColumn("run_id", rid)
            .withColumn("quarantined_at", F.current_timestamp())
        )
        run.wrote(
            "quarantine.reference_lines",
            C.write(spark, bad, "quarantine.reference_lines", run.run_id),
            "quarantine",
        )
        # Curated reference: promotion times are UTC (D-08).
        ntz = lambda c: f"to_timestamp_ntz({c}, 'yyyy-MM-dd HH:mm')"
        cur = promos.select(
            "promo_code",
            "promo_name",
            "category",
            "hero_product_id",
            "discount_pct",
            C.utc(ntz("starts_at_local")).alias("starts_at"),
            C.utc(ntz("ends_at_local")).alias("ends_at"),
        )
        run.wrote(
            "curated.promotions",
            C.write(spark, cur, "curated.promotions", run.run_id),
            "copy",
        )
        run.wrote(
            "curated.products",
            C.write(spark, products, "curated.products", run.run_id),
            "copy",
        )
        if run.rows_in != run.rows_out + run.rows_quarantined:
            raise AssertionError("reference rows lost between file and table")
    return run


if __name__ == "__main__":
    main()
