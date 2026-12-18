"""Silver and Gold transformations.

Everything here takes a DataFrame and returns one, so I can test the logic
against a handful of rows instead of running a job to find out I got a
window function wrong.
"""

from __future__ import annotations

from contract import Contract


def _f():
    from pyspark.sql import functions as F

    return F


def split_valid_and_quarantined(df, contract: Contract):
    """Tag each row with the reasons it failed, then split on that.

    Bad rows go to a quarantine table with the reason attached rather than
    being dropped or failing the whole batch. Dropping loses the evidence;
    failing the batch means one bad record from one source holds up every
    dashboard downstream.
    """
    F = _f()
    reasons = []

    for name, spec in contract.columns.items():
        col = F.col(name)
        if not spec.get("nullable", True):
            reasons.append(F.when(col.isNull() | (col.cast("string") == ""), F.lit(f"{name} is null")))
        if spec.get("allowed"):
            reasons.append(
                F.when(col.isNotNull() & ~col.isin(spec["allowed"]), F.lit(f"{name} has an unexpected value"))
            )
        if "min" in spec:
            reasons.append(F.when(col < spec["min"], F.lit(f"{name} below minimum {spec['min']}")))

    for rule in contract.rules:
        # Rules are written as the condition that should hold, so a violation
        # is where it doesn't. expr() keeps the rule readable in the contract.
        reasons.append(F.when(~F.expr(rule["sql"]), F.lit(rule["name"])))

    tagged = df.withColumn("_violations", F.concat_ws("; ", *reasons))
    valid = tagged.filter(F.col("_violations") == "").drop("_violations")
    quarantined = tagged.filter(F.col("_violations") != "")
    return valid, quarantined


def deduplicate(df, keys: list[str], order_by: str = "_ingested_at"):
    """Keep the most recently ingested version of each key.

    Source systems resend files more often than anyone admits. Bronze keeps
    every copy because it's the record of what arrived; Silver is where we
    decide which copy counts.
    """
    F = _f()
    from pyspark.sql import Window

    window = Window.partitionBy(*keys).orderBy(F.col(order_by).desc(), F.col("_source_file").desc())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def to_silver(df, contract: Contract):
    F = _f()
    typed = (
        df.withColumn("order_ts", F.to_timestamp("order_ts"))
        .withColumn("gross_amount", F.col("gross_amount").cast("decimal(12,2)"))
        .withColumn("discount_amount", F.coalesce(F.col("discount_amount").cast("decimal(12,2)"), F.lit(0)))
        .withColumn("status", F.lower(F.trim("status")))
        .withColumn("currency", F.upper(F.trim("currency")))
        .withColumn("channel", F.lower(F.trim("channel")))
    )
    valid, quarantined = split_valid_and_quarantined(typed, contract)
    silver = deduplicate(valid, list(contract.primary_key)).withColumn(
        "net_amount", F.col("gross_amount") - F.col("discount_amount")
    )
    return silver, quarantined


def daily_revenue(silver):
    """Gold: one row per day, currency, and channel.

    Cancelled and refunded orders stay in Silver — finance asks about them
    eventually — but they don't belong in a revenue table. I keep the
    currencies separate too. Converting here would bake in an exchange rate
    nobody can audit later.
    """
    F = _f()
    return (
        silver.filter(~F.col("status").isin("cancelled", "refunded"))
        .withColumn("order_date", F.to_date("order_ts"))
        .groupBy("order_date", "currency", "channel")
        .agg(
            F.count("*").alias("orders"),
            F.countDistinct("customer_id").alias("customers"),
            F.sum("gross_amount").alias("gross_amount"),
            F.sum("discount_amount").alias("discount_amount"),
            F.sum("net_amount").alias("net_amount"),
            F.max("_ingested_at").alias("data_as_of"),
        )
    )
