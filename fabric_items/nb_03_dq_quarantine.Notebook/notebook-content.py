# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "56fcf0bb-6c12-454e-8f84-ae352a17ed51",
# META       "default_lakehouse_name": "lh_uk_housing",
# META       "default_lakehouse_workspace_id": "c52cac0c-6a45-4d23-b6d5-38a002f3785a",
# META       "known_lakehouses": [
# META         {
# META           "id": "56fcf0bb-6c12-454e-8f84-ae352a17ed51"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

CRITICAL_FAIL_THRESHOLD = 0.05

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F

RUN_ID = str(uuid.uuid4())
RUN_TS = datetime.now(timezone.utc)


def run_dq_pipeline(
    source_table: str,
    verified_table: str,
    quarantine_table: str,
    critical_rules: list,
    warn_rules: list,
    run_id: str,
    run_ts: datetime,
):
    df_src = spark.table(source_table)
    orig_cols = df_src.columns

    crit_expr = F.concat_ws(
        ",", *[F.when(cond, F.lit(name)) for name, cond in critical_rules]
    )
    warn_expr = F.concat_ws(
        ",", *[F.when(cond, F.lit(name)) for name, cond in warn_rules]
    )

    df_scored = (
        df_src
        .withColumn("_failed_rules", F.when(F.length(crit_expr) > 0, crit_expr))
        .withColumn("_dq_warning_flags", F.when(F.length(warn_expr) > 0, warn_expr))
        .persist()
    )

    try:
        agg_exprs = [
            F.count(F.lit(1)).alias("__total_rows"),
            F.sum(F.when(F.col("_failed_rules").isNotNull(), 1).otherwise(0)).alias("__quarantined_rows"),
        ]
        for name, cond in critical_rules + warn_rules:
            agg_exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(name))

        stats = df_scored.agg(*agg_exprs).collect()[0].asDict()
        total_rows = int(stats["__total_rows"] or 0)
        quarantined_rows = int(stats["__quarantined_rows"] or 0)
        verified_rows = total_rows - quarantined_rows

        df_verified = (
            df_scored
            .filter(F.col("_failed_rules").isNull())
            .select(*orig_cols, "_dq_warning_flags")
            .withColumn("_verified_at", F.current_timestamp())
        )
        (
            df_verified.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(verified_table)
        )

        df_quarantine = (
            df_scored
            .filter(F.col("_failed_rules").isNotNull())
            .select(*orig_cols, "_failed_rules")
            .withColumn("_quarantined_at", F.current_timestamp())
        )
        (
            df_quarantine.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(quarantine_table)
        )
    finally:
        df_scored.unpersist()

    log_rows = []
    for severity, rules in [("CRITICAL", critical_rules), ("WARN", warn_rules)]:
        for name, _ in rules:
            failed = int(stats[name] or 0)
            passed = total_rows - failed
            pass_rate = round((passed / total_rows) * 100.0, 4) if total_rows > 0 else 0.0
            if total_rows == 0:
                status = "FAIL"
            elif failed == 0:
                status = "PASS"
            else:
                status = "FAIL" if severity == "CRITICAL" else "WARN"

            log_rows.append((
                run_id,
                run_ts,
                source_table,
                name,
                severity,
                total_rows,
                passed,
                failed,
                pass_rate,
                status,
            ))

    summary = {
        "source_table": source_table,
        "total_rows": total_rows,
        "verified_rows": verified_rows,
        "quarantined_rows": quarantined_rows,
        "quarantine_rate": (quarantined_rows / total_rows) if total_rows > 0 else 1.0,
    }
    return log_rows, summary


print(f"DQ Engine initialized | run_id={RUN_ID} | threshold={CRITICAL_FAIL_THRESHOLD:.2%}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

ppd_critical_rules = [
    ("crit_transaction_id_missing", F.col("transaction_id").isNull() | (F.trim(F.col("transaction_id")) == "")),
    ("crit_price_invalid", F.col("price").isNull() | (F.col("price") <= 0)),
    ("crit_date_invalid", F.col("date_of_transfer").isNull() | (F.col("date_of_transfer") > F.current_date())),
    ("crit_postcode_missing", F.col("postcode").isNull() | (F.trim(F.col("postcode")) == "")),
    ("crit_property_type_missing", F.col("property_type").isNull() | (F.trim(F.col("property_type")) == "")),
]

ppd_warn_rules = [
    ("warn_ppd_category_b", F.upper(F.trim(F.col("ppd_category_type"))) == "B"),
    ("warn_extreme_price", (F.col("price") < 10000) | (F.col("price") > 10000000)),
    ("warn_year_out_of_range", F.col("date_of_transfer").isNotNull() & (~F.year(F.col("date_of_transfer")).isin(2024, 2025))),
    ("warn_record_status_not_a", F.col("record_status").isNull() | (F.upper(F.trim(F.col("record_status"))) != "A")),
]

ppd_logs, ppd_summary = run_dq_pipeline(
    source_table="silver_ppd_transactions",
    verified_table="silver_ppd_verified",
    quarantine_table="quarantine_ppd_transactions",
    critical_rules=ppd_critical_rules,
    warn_rules=ppd_warn_rules,
    run_id=RUN_ID,
    run_ts=RUN_TS,
)

print(
    f"[PPD] total={ppd_summary['total_rows']:,} | "
    f"verified={ppd_summary['verified_rows']:,} | "
    f"quarantined={ppd_summary['quarantined_rows']:,} "
    f"({ppd_summary['quarantine_rate']:.4%})"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

flood_critical_rules = [
    ("crit_id_missing", F.col("id").isNull() | (F.trim(F.col("id")) == "")),
    (
        "crit_area_name_invalid",
        F.col("area_name").isNull()
        | (F.trim(F.col("area_name")) == "")
        | (F.upper(F.trim(F.col("area_name"))) == "UNKNOWN"),
    ),
]

flood_warn_rules = [
    ("warn_county_missing", F.col("county").isNull() | (F.trim(F.col("county")) == "")),
    ("warn_county_multi_value", F.col("county").contains(",")),
    ("warn_polygon_missing", F.col("polygon").isNull() | (F.trim(F.col("polygon")) == "")),
]

flood_logs, flood_summary = run_dq_pipeline(
    source_table="silver_flood_areas",
    verified_table="silver_flood_verified",
    quarantine_table="quarantine_flood_areas",
    critical_rules=flood_critical_rules,
    warn_rules=flood_warn_rules,
    run_id=RUN_ID,
    run_ts=RUN_TS,
)

print(
    f"[Flood] total={flood_summary['total_rows']:,} | "
    f"verified={flood_summary['verified_rows']:,} | "
    f"quarantined={flood_summary['quarantined_rows']:,} "
    f"({flood_summary['quarantine_rate']:.4%})"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    LongType,
    DoubleType,
)

log_schema = StructType([
    StructField("run_id", StringType(), False),
    StructField("run_timestamp", TimestampType(), False),
    StructField("source_table", StringType(), False),
    StructField("rule_name", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("total_rows", LongType(), False),
    StructField("passed_rows", LongType(), False),
    StructField("failed_rows", LongType(), False),
    StructField("pass_rate_pct", DoubleType(), False),
    StructField("status", StringType(), False),
])

df_dq_log = spark.createDataFrame(ppd_logs + flood_logs, schema=log_schema)
(
    df_dq_log.write
    .format("delta")
    .mode("append")
    .saveAsTable("dq_validation_log")
)
print(f"Appended {len(ppd_logs) + len(flood_logs)} audit rows to dq_validation_log (run_id={RUN_ID}).")

breaches = []
for s in [ppd_summary, flood_summary]:
    if s["total_rows"] == 0:
        breaches.append(f"{s['source_table']}: source table is empty (0 rows)")
    elif s["quarantine_rate"] > CRITICAL_FAIL_THRESHOLD:
        breaches.append(
            f"{s['source_table']}: quarantine rate {s['quarantine_rate']:.4%} "
            f"exceeds threshold {CRITICAL_FAIL_THRESHOLD:.2%}"
        )

if breaches:
    raise RuntimeError("DQ Circuit Breaker Triggered -> " + " | ".join(breaches))

print("DQ Circuit Breaker PASSED. Pipeline cleared for downstream Gold layer.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

pairs = [
    ("silver_ppd_transactions", "silver_ppd_verified", "quarantine_ppd_transactions", "transaction_id", ["transaction_id", "price", "date_of_transfer", "postcode", "property_type"]),
    ("silver_flood_areas", "silver_flood_verified", "quarantine_flood_areas", "id", ["id", "area_name"]),
]

print("=== 1. Row Conservation & Verified Integrity Check ===")
for src_tbl, ver_tbl, qua_tbl, pk_col, critical_cols in pairs:
    df_src = spark.table(src_tbl)
    df_ver = spark.table(ver_tbl)
    df_qua = spark.table(qua_tbl)

    src_cnt = df_src.count()
    ver_cnt = df_ver.count()
    qua_cnt = df_qua.count()
    diff = src_cnt - (ver_cnt + qua_cnt)
    pk_dups = ver_cnt - df_ver.select(pk_col).distinct().count()

    null_counts = df_ver.select(
        *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in critical_cols]
    ).collect()[0].asDict()

    print(
        f"{src_tbl}: src={src_cnt:,} | verified={ver_cnt:,} | quarantine={qua_cnt:,} | "
        f"diff={diff} | verified_pk_dups={pk_dups} | verified_nulls={null_counts}"
    )

print("\n=== 2. Latest DQ Validation Log ===")
df_log_all = spark.table("dq_validation_log")
target_run_id = globals().get("RUN_ID")
if not target_run_id:
    target_run_id = df_log_all.orderBy(F.col("run_timestamp").desc()).select("run_id").first()["run_id"]

display(
    df_log_all
    .filter(F.col("run_id") == target_run_id)
    .orderBy("source_table", "severity", "rule_name")
)

print("\n=== 3. Quarantine Samples (up to 5 rows each) ===")
display(spark.table("quarantine_ppd_transactions").select("transaction_id", "price", "date_of_transfer", "postcode", "property_type", "_failed_rules", "_quarantined_at").limit(5))
display(spark.table("quarantine_flood_areas").select("id", "area_name", "county", "_failed_rules", "_quarantined_at").limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_ppd_v = spark.table("silver_ppd_verified")
df_flood_v = spark.table("silver_flood_verified")

ppd_counties = (
    df_ppd_v
    .filter(F.col("county").isNotNull() & (F.trim(F.col("county")) != ""))
    .groupBy("county")
    .agg(F.count("*").alias("ppd_txn_count"))
)

flood_counties = (
    df_flood_v
    .filter(F.col("county").isNotNull() & (F.trim(F.col("county")) != ""))
    .groupBy("county")
    .agg(F.count("*").alias("flood_area_count"))
)

multi_county_rows = df_flood_v.filter(F.col("county").contains(",")).count()
flood_total = df_flood_v.count()

ppd_distinct_cnt = ppd_counties.count()
flood_distinct_cnt = flood_counties.count()
direct_match_cnt = ppd_counties.join(flood_counties, on="county", how="inner").count()

print("=== Cross-Table County Mapping Exploration (Read-Only) ===")
print(f"PPD verified distinct counties:    {ppd_distinct_cnt:,}")
print(f"Flood verified distinct counties:  {flood_distinct_cnt:,}")
print(f"Flood rows with comma in county:   {multi_county_rows:,} / {flood_total:,} ({(multi_county_rows / flood_total if flood_total else 0):.2%})")
print(f"Direct exact-match counties:       {direct_match_cnt:,} / {ppd_distinct_cnt:,} PPD counties")

print("\n--- Top 10 Unmatched PPD Counties (by transaction volume) ---")
display(
    ppd_counties
    .join(flood_counties, on="county", how="left_anti")
    .orderBy(F.col("ppd_txn_count").desc())
    .limit(10)
)

print("\n--- Top 10 Unmatched Flood Counties (by flood area count) ---")
display(
    flood_counties
    .join(ppd_counties, on="county", how="left_anti")
    .orderBy(F.col("flood_area_count").desc())
    .limit(10)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
