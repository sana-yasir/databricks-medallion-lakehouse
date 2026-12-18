"""Bronze -> Silver -> Gold for the orders dataset.

Run as a Databricks job with --catalog and --landing-path, or locally
against a Delta-enabled Spark session if you want to poke at it.

    python pipeline.py --catalog dev --landing-path /Volumes/dev/raw/orders
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from contract import load_contract  # noqa: E402
from transforms import daily_revenue, to_silver  # noqa: E402

CONTRACT_PATH = Path(__file__).parent.parent / "contracts" / "orders.json"


def merge_into(spark, df, table: str, keys: list[str]) -> None:
    """MERGE rather than overwrite, so a rerun of yesterday's file is a no-op.

    The `_ingested_at` guard matters more than it looks: without it, a late
    backfill of an old file quietly replaces newer rows with stale ones.
    """
    if not spark.catalog.tableExists(table):
        df.write.format("delta").saveAsTable(table)
        return

    df.createOrReplaceTempView("incoming")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(
        f"""
        MERGE INTO {table} AS t
        USING incoming AS s
        ON {on}
        WHEN MATCHED AND s._ingested_at > t._ingested_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def run(spark, catalog: str, landing_path: str) -> dict[str, int]:
    from pyspark.sql import functions as F

    contract = load_contract(CONTRACT_PATH)

    # Bronze: Auto Loader in a real workspace, a plain read here so the
    # sample data works anywhere. Either way nothing is cast or cleaned yet.
    raw = (
        spark.read.json(landing_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_contract_version", F.lit(contract.version))
    )

    missing = contract.missing_columns(raw.columns)
    if missing:
        # This one does fail the run. A promised column disappearing isn't
        # dirty data, it's a broken contract, and someone should know now.
        raise ValueError(f"{contract.dataset} v{contract.version}: missing columns {missing}")
    if unknown := contract.unknown_columns([c for c in raw.columns if not c.startswith("_")]):
        print(f"note: columns not in the contract yet: {unknown}")

    raw.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
        f"{catalog}.bronze.orders"
    )

    silver, quarantined = to_silver(raw, contract)
    quarantined.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
        f"{catalog}.bronze.orders_quarantine"
    )
    merge_into(spark, silver, f"{catalog}.silver.orders", list(contract.primary_key))

    # Gold rebuilds from Silver rather than from this batch. Aggregates that
    # only know about the latest file are how you get a day that looks fine
    # until a correction arrives.
    gold = daily_revenue(spark.table(f"{catalog}.silver.orders"))
    gold.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.gold.daily_revenue")

    return {
        "bronze_rows": raw.count(),
        "quarantined_rows": quarantined.count(),
        "silver_rows": spark.table(f"{catalog}.silver.orders").count(),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="dev")
    parser.add_argument("--landing-path", required=True)
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    print(run(spark, args.catalog, args.landing_path))


if __name__ == "__main__":
    main()
