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

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df_ppd = spark.table("silver_ppd_verified")

bounds = df_ppd.agg(
    F.min("date_of_transfer").alias("min_d"),
    F.max("date_of_transfer").alias("max_d"),
).collect()[0]

start_date = f"{bounds['min_d'].year}-01-01"
end_date = f"{bounds['max_d'].year}-12-31"

df_dim_date = (
    spark.sql(
        f"SELECT explode(sequence(to_date('{start_date}'), to_date('{end_date}'), interval 1 day)) AS date"
    )
    .select(
        F.date_format(F.col("date"), "yyyyMMdd").cast("int").alias("date_key"),
        F.col("date"),
        F.year(F.col("date")).alias("year"),
        F.quarter(F.col("date")).alias("quarter"),
        F.concat(F.year(F.col("date")), F.lit("-Q"), F.quarter(F.col("date"))).alias("quarter_label"),
        F.month(F.col("date")).alias("month"),
        F.date_format(F.col("date"), "MMMM").alias("month_name"),
        F.date_format(F.col("date"), "yyyy-MM").alias("year_month"),
        (((F.dayofweek(F.col("date")) + F.lit(5)) % F.lit(7)) + F.lit(1)).cast("int").alias("day_of_week"),
        F.date_format(F.col("date"), "EEEE").alias("day_name"),
        F.dayofweek(F.col("date")).isin(1, 7).alias("is_weekend"),
    )
)

(
    df_dim_date.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dim_date")
)

w_prop = Window.orderBy("property_type", "old_new", "duration", "ppd_category_type")

df_dim_property = (
    df_ppd
    .select(
        F.when(F.col("property_type").isNull() | (F.trim(F.col("property_type")) == ""), F.lit("UNKNOWN")).otherwise(F.col("property_type")).alias("property_type"),
        F.when(F.col("old_new").isNull() | (F.trim(F.col("old_new")) == ""), F.lit("UNKNOWN")).otherwise(F.col("old_new")).alias("old_new"),
        F.when(F.col("duration").isNull() | (F.trim(F.col("duration")) == ""), F.lit("UNKNOWN")).otherwise(F.col("duration")).alias("duration"),
        F.when(F.col("ppd_category_type").isNull() | (F.trim(F.col("ppd_category_type")) == ""), F.lit("UNKNOWN")).otherwise(F.upper(F.trim(F.col("ppd_category_type")))).alias("ppd_category_type"),
    )
    .distinct()
    .withColumn("property_key", F.row_number().over(w_prop))
    .withColumn(
        "ppd_category_desc",
        F.when(F.col("ppd_category_type") == "A", F.lit("Standard Market (Cat A)"))
        .when(F.col("ppd_category_type") == "B", F.lit("Additional / Non-Standard (Cat B)"))
        .otherwise(F.lit("Unknown")),
    )
    .select("property_key", "property_type", "old_new", "duration", "ppd_category_type", "ppd_category_desc")
)

(
    df_dim_property.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dim_property")
)

print(f"dim_date rows: {spark.table('dim_date').count():,} ({start_date} to {end_date})")
print(f"dim_property rows: {spark.table('dim_property').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df_ppd = spark.table("silver_ppd_verified")


def clean_geo(col_name: str):
    c = F.col(col_name)
    return F.when(c.isNull() | (F.trim(c) == ""), F.lit("UNKNOWN")).otherwise(F.upper(F.trim(c)))


w_loc = Window.orderBy("county", "district", "town_city", "postcode_outcode")

df_dim_location = (
    df_ppd
    .select(
        clean_geo("county").alias("county"),
        clean_geo("district").alias("district"),
        clean_geo("town_city").alias("town_city"),
        clean_geo("postcode_outcode").alias("postcode_outcode"),
    )
    .distinct()
    .withColumn("location_key", F.row_number().over(w_loc))
    .select("location_key", "county", "district", "town_city", "postcode_outcode")
)

(
    df_dim_location.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("dim_location")
)

print(f"dim_location rows: {spark.table('dim_location').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df_ppd = spark.table("silver_ppd_verified")
df_flood = spark.table("silver_flood_verified")


def clean_geo(col_name: str):
    c = F.col(col_name)
    return F.when(c.isNull() | (F.trim(c) == ""), F.lit("UNKNOWN")).otherwise(F.upper(F.trim(c)))


def normalize_geo_name(col_expr):
    s = F.upper(F.trim(col_expr))
    s = F.regexp_replace(s, r"\.", "")
    s = F.regexp_replace(s, r"-", " ")
    s = F.regexp_replace(s, r"\s*&\s*", " AND ")
    s = F.regexp_replace(
        s,
        r"^(CITY OF |COUNTY OF |LONDON BOROUGH OF |ROYAL BOROUGH OF |METROPOLITAN BOROUGH OF |BOROUGH OF )",
        "",
    )
    s = F.regexp_replace(
        s,
        r"( COUNTY COUNCIL| CITY COUNCIL| BOROUGH COUNCIL| METROPOLITAN BOROUGH| DISTRICT COUNCIL| COUNCIL| COUNTY)$",
        "",
    )
    return F.trim(F.regexp_replace(s, r"\s+", " "))


w_top = Window.partitionBy("norm_key").orderBy(F.col("cnt").desc(), F.col("canonical_county").asc())

df_ppd_counties = (
    df_ppd
    .select(clean_geo("county").alias("county"))
    .groupBy("county")
    .agg(F.count("*").alias("cnt"))
)

df_county_norm_map = (
    df_ppd_counties
    .filter(F.col("county") != "UNKNOWN")
    .select(
        normalize_geo_name(F.col("county")).alias("norm_key"),
        F.col("county").alias("canonical_county"),
        F.col("cnt"),
    )
    .withColumn("rn", F.row_number().over(w_top))
    .filter(F.col("rn") == 1)
    .select("norm_key", "canonical_county")
)

df_district_norm_map = (
    df_ppd
    .select(clean_geo("district").alias("district"), clean_geo("county").alias("county"))
    .filter((F.col("district") != "UNKNOWN") & (F.col("county") != "UNKNOWN"))
    .groupBy("district", "county")
    .agg(F.count("*").alias("cnt"))
    .select(
        normalize_geo_name(F.col("district")).alias("norm_key"),
        F.col("county").alias("canonical_county"),
        F.col("cnt"),
    )
    .withColumn("rn", F.row_number().over(w_top))
    .filter(F.col("rn") == 1)
    .select("norm_key", "canonical_county")
)

alias_pairs = [
    ("CUMBERLAND", "CUMBRIA"),
    ("WESTMORLAND AND FURNESS", "CUMBRIA"),
    ("NORTH NORTHAMPTONSHIRE", "NORTHAMPTONSHIRE"),
    ("WEST NORTHAMPTONSHIRE", "NORTHAMPTONSHIRE"),
    ("EAST RIDING", "EAST RIDING OF YORKSHIRE"),
    ("BOURNEMOUTH", "BOURNEMOUTH, CHRISTCHURCH AND POOLE"),
    ("CHRISTCHURCH", "BOURNEMOUTH, CHRISTCHURCH AND POOLE"),
    ("POOLE", "BOURNEMOUTH, CHRISTCHURCH AND POOLE"),
    ("HULL", "KINGSTON UPON HULL"),
    ("LONDON", "GREATER LONDON"),
    ("CITY OF LONDON", "GREATER LONDON"),
    ("WESTMINSTER", "GREATER LONDON"),
    ("DURHAM", "COUNTY DURHAM"),
    ("WIRRAL", "MERSEYSIDE"),
    ("KNOWSLEY", "MERSEYSIDE"),
    ("SEFTON", "MERSEYSIDE"),
    ("ST HELENS", "MERSEYSIDE"),
    ("LIVERPOOL", "MERSEYSIDE"),
    ("WREKIN", "WREKIN"),
    ("TELFORD AND WREKIN", "WREKIN"),
    ("HEREFORDSHIRE", "HEREFORDSHIRE"),
]

df_alias_map = (
    spark.createDataFrame(alias_pairs, ["alias_key", "target_raw"])
    .select(
        normalize_geo_name(F.col("alias_key")).alias("norm_key"),
        normalize_geo_name(F.col("target_raw")).alias("target_norm"),
    )
    .join(
        df_county_norm_map.select(
            F.col("norm_key").alias("target_norm"),
            F.col("canonical_county"),
        ),
        on="target_norm",
        how="inner",
    )
    .select("norm_key", "canonical_county")
    .distinct()
)

df_flood_exploded = (
    df_flood
    .filter(F.col("county").isNotNull() & (F.trim(F.col("county")) != ""))
    .withColumn(
        "county_safe",
        F.regexp_replace(
            F.upper(F.col("county")),
            r"BOURNEMOUTH,\s*CHRISTCHURCH AND POOLE",
            "BOURNEMOUTH__CHRISTCHURCH AND POOLE",
        ),
    )
    .withColumn("raw_token", F.explode(F.split(F.col("county_safe"), ",")))
    .withColumn("raw_token", F.trim(F.regexp_replace(F.col("raw_token"), "__", ", ")))
    .filter(F.col("raw_token") != "")
    .withColumn("norm_token", normalize_geo_name(F.col("raw_token")))
)

df_flood_mapped = (
    df_flood_exploded.alias("f")
    .join(
        df_ppd_counties.select(F.col("county").alias("m_exact")),
        F.col("f.raw_token") == F.col("m_exact"),
        "left",
    )
    .join(
        df_county_norm_map.select(F.col("norm_key").alias("k_norm"), F.col("canonical_county").alias("m_norm")),
        F.col("f.norm_token") == F.col("k_norm"),
        "left",
    )
    .join(
        df_alias_map.select(F.col("norm_key").alias("k_alias"), F.col("canonical_county").alias("m_alias")),
        F.col("f.norm_token") == F.col("k_alias"),
        "left",
    )
    .join(
        df_district_norm_map.select(F.col("norm_key").alias("k_dist"), F.col("canonical_county").alias("m_dist")),
        F.col("f.norm_token") == F.col("k_dist"),
        "left",
    )
    .withColumn("std_county", F.coalesce("m_exact", "m_norm", "m_alias", "m_dist"))
)

unmatched_tokens = (
    df_flood_mapped
    .filter(F.col("std_county").isNull())
    .groupBy("raw_token")
    .agg(F.countDistinct("id").alias("flood_area_count"))
    .orderBy(F.col("flood_area_count").desc())
)
unmatched_token_cnt = unmatched_tokens.count()

df_flood_agg = (
    df_flood_mapped
    .filter(F.col("std_county").isNotNull())
    .groupBy(F.col("std_county").alias("county"))
    .agg(
        F.countDistinct("id").alias("flood_area_count"),
        F.countDistinct("river_or_sea").alias("distinct_rivers_seas"),
    )
)

wales_counties = [
    "BLAENAU GWENT", "BRIDGEND", "CAERPHILLY", "CARDIFF", "CARMARTHENSHIRE",
    "CEREDIGION", "CONWY", "DENBIGHSHIRE", "FLINTSHIRE", "GWYNEDD",
    "ISLE OF ANGLESEY", "MERTHYR TYDFIL", "MONMOUTHSHIRE", "NEATH PORT TALBOT",
    "NEWPORT", "PEMBROKESHIRE", "POWYS", "RHONDDA CYNON TAF", "RHONDDA CYNON TAFF",
    "SWANSEA", "TORFAEN", "VALE OF GLAMORGAN", "THE VALE OF GLAMORGAN", "WREXHAM",
]

w_tier = Window.partitionBy(F.when(F.col("flood_area_count") > 0, 1).otherwise(0)).orderBy(
    F.col("flood_area_count").asc(), F.col("county").asc()
)

df_gold_flood = (
    df_ppd_counties
    .select("county")
    .join(df_flood_agg, on="county", how="left")
    .withColumn("flood_area_count", F.coalesce(F.col("flood_area_count"), F.lit(0)).cast("long"))
    .withColumn("distinct_rivers_seas", F.coalesce(F.col("distinct_rivers_seas"), F.lit(0)).cast("long"))
    .withColumn("is_wales", F.col("county").isin(wales_counties))
    .withColumn("_bucket", F.when(F.col("flood_area_count") > 0, F.ntile(3).over(w_tier)))
    .withColumn(
        "ea_coverage_status",
        F.when((F.col("flood_area_count") > 0) & F.col("is_wales"), F.lit("Cross-Border EA Coverage"))
        .when(F.col("flood_area_count") > 0, F.lit("Covered (England)"))
        .when(F.col("is_wales"), F.lit("Outside EA Scope (Wales)"))
        .otherwise(F.lit("Unmatched (England)")),
    )
    .withColumn(
        "flood_risk_tier",
        F.when(F.col("_bucket") == 3, F.lit("High"))
        .when(F.col("_bucket") == 2, F.lit("Medium"))
        .when(F.col("_bucket") == 1, F.lit("Low"))
        .when(F.col("is_wales"), F.lit("Not Covered (Wales)"))
        .otherwise(F.lit("No Alerts")),
    )
    .withColumn(
        "flood_risk_tier_order",
        F.when(F.col("flood_risk_tier") == "High", F.lit(1))
        .when(F.col("flood_risk_tier") == "Medium", F.lit(2))
        .when(F.col("flood_risk_tier") == "Low", F.lit(3))
        .when(F.col("flood_risk_tier") == "No Alerts", F.lit(4))
        .otherwise(F.lit(5)),
    )
    .withColumn("_modeled_at", F.current_timestamp())
    .select(
        "county",
        "flood_area_count",
        "distinct_rivers_seas",
        "ea_coverage_status",
        "flood_risk_tier",
        "flood_risk_tier_order",
        "_modeled_at",
    )
)

(
    df_gold_flood.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_regional_flood_risk")
)

print(f"gold_regional_flood_risk rows: {spark.table('gold_regional_flood_risk').count():,}")
print(f"Remaining unmatched flood tokens: {unmatched_token_cnt}")
if unmatched_token_cnt > 0:
    display(unmatched_tokens.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_ppd = spark.table("silver_ppd_verified")
df_dim_prop = spark.table("dim_property")
df_dim_loc = spark.table("dim_location")


def clean_str(col_name: str, upper: bool = False):
    c = F.col(col_name)
    expr = F.upper(F.trim(c)) if upper else F.trim(c)
    return F.when(c.isNull() | (F.trim(c) == ""), F.lit("UNKNOWN")).otherwise(expr)


df_ppd_keys = df_ppd.select(
    F.col("transaction_id"),
    F.date_format(F.col("date_of_transfer"), "yyyyMMdd").cast("int").alias("date_key"),
    clean_str("property_type").alias("property_type"),
    clean_str("old_new").alias("old_new"),
    clean_str("duration").alias("duration"),
    clean_str("ppd_category_type", upper=True).alias("ppd_category_type"),
    clean_str("county", upper=True).alias("county"),
    clean_str("district", upper=True).alias("district"),
    clean_str("town_city", upper=True).alias("town_city"),
    clean_str("postcode_outcode", upper=True).alias("postcode_outcode"),
    F.col("price"),
    F.col("_dq_warning_flags"),
)

df_fact = (
    df_ppd_keys
    .join(
        F.broadcast(df_dim_prop.select("property_key", "property_type", "old_new", "duration", "ppd_category_type")),
        on=["property_type", "old_new", "duration", "ppd_category_type"],
        how="left",
    )
    .join(
        F.broadcast(df_dim_loc.select("location_key", "county", "district", "town_city", "postcode_outcode")),
        on=["county", "district", "town_city", "postcode_outcode"],
        how="left",
    )
    .select(
        F.col("transaction_id"),
        F.col("date_key"),
        F.col("property_key"),
        F.col("location_key"),
        F.col("county"),
        F.col("price"),
        (F.col("ppd_category_type") == "A").alias("is_standard_market"),
        F.col("_dq_warning_flags").isNotNull().alias("has_dq_warning"),
        F.col("_dq_warning_flags"),
        F.current_timestamp().alias("_modeled_at"),
    )
)

(
    df_fact.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("fact_property_transactions")
)

print(f"fact_property_transactions rows: {spark.table('fact_property_transactions').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_fact = spark.table("fact_property_transactions")
df_date = spark.table("dim_date").select("date_key", "year", "month", "year_month")
df_risk = spark.table("gold_regional_flood_risk").select(
    "county", "flood_area_count", "flood_risk_tier", "flood_risk_tier_order", "ea_coverage_status"
)

df_summary = (
    df_fact
    .join(F.broadcast(df_date), on="date_key", how="left")
    .groupBy("year_month", "year", "month", "county")
    .agg(
        F.count("*").alias("transaction_count"),
        F.sum(F.when(F.col("is_standard_market"), 1).otherwise(0)).alias("standard_txn_count"),
        F.sum(F.col("price").cast("long")).alias("total_sales_value"),
        F.round(F.avg("price"), 2).alias("avg_price"),
        F.percentile_approx("price", 0.5).cast("int").alias("median_price"),
        F.min("price").alias("min_price"),
        F.max("price").alias("max_price"),
    )
    .join(F.broadcast(df_risk), on="county", how="left")
    .withColumn("_modeled_at", F.current_timestamp())
)

(
    df_summary.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("gold_market_risk_summary")
)

print(f"gold_market_risk_summary rows: {spark.table('gold_market_risk_summary').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_src = spark.table("silver_ppd_verified")
df_fact = spark.table("fact_property_transactions")
df_date = spark.table("dim_date")
df_prop = spark.table("dim_property")
df_loc = spark.table("dim_location")
df_risk = spark.table("gold_regional_flood_risk")
df_sum = spark.table("gold_market_risk_summary")

print("=== 1. Anti-Fan-Out & Financial Conservation Check ===")
src_stats = df_src.agg(F.count("*").alias("cnt"), F.sum(F.col("price").cast("long")).alias("val")).collect()[0]
fact_stats = df_fact.agg(F.count("*").alias("cnt"), F.sum(F.col("price").cast("long")).alias("val")).collect()[0]
sum_stats = df_sum.agg(F.sum("transaction_count").alias("cnt"), F.sum("total_sales_value").alias("val")).collect()[0]

print(f"silver_ppd_verified:       rows={src_stats['cnt']:,} | sum_price={src_stats['val']:,}")
print(f"fact_property_transactions: rows={fact_stats['cnt']:,} | sum_price={fact_stats['val']:,} | row_diff={fact_stats['cnt'] - src_stats['cnt']} | price_diff={fact_stats['val'] - src_stats['val']}")
print(f"gold_market_risk_summary:   rows={sum_stats['cnt']:,} | sum_price={sum_stats['val']:,} | row_diff={sum_stats['cnt'] - src_stats['cnt']} | price_diff={sum_stats['val'] - src_stats['val']}")

print("\n=== 2. Gold Tables Row Count & PK Uniqueness ===")
pk_checks = [
    ("dim_date", df_date, ["date_key"]),
    ("dim_property", df_prop, ["property_key"]),
    ("dim_location", df_loc, ["location_key"]),
    ("gold_regional_flood_risk", df_risk, ["county"]),
    ("fact_property_transactions", df_fact, ["transaction_id"]),
    ("gold_market_risk_summary", df_sum, ["year_month", "county"]),
]
for name, df_t, pk_cols in pk_checks:
    tot = df_t.count()
    dups = tot - df_t.select(*pk_cols).distinct().count()
    print(f"{name:28s} | rows={tot:10,} | pk_dups={dups}")

print("\n=== 3. Fact FK NULL & Referential Integrity Check ===")
fk_nulls = df_fact.select(
    *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in ["transaction_id", "date_key", "property_key", "location_key", "county", "price"]]
).collect()[0].asDict()
orphan_dates = df_fact.join(df_date.select("date_key"), on="date_key", how="left_anti").count()
orphan_counties = df_fact.join(df_risk.select("county"), on="county", how="left_anti").count()
print(f"fact_nulls={fk_nulls} | orphan_date_keys={orphan_dates} | orphan_counties={orphan_counties}")

print("\n=== 4. County Flood Risk Coverage & Tier Breakdown ===")
df_county_txns = df_fact.groupBy("county").agg(F.count("*").alias("txn_count"))
display(
    df_risk
    .join(df_county_txns, on="county", how="left")
    .groupBy("ea_coverage_status", "flood_risk_tier", "flood_risk_tier_order")
    .agg(
        F.count("*").alias("counties"),
        F.min("flood_area_count").alias("min_flood_areas"),
        F.max("flood_area_count").alias("max_flood_areas"),
        F.sum("txn_count").alias("total_transactions"),
    )
    .orderBy("flood_risk_tier_order", "ea_coverage_status")
)

unmatched_eng = df_risk.filter(F.col("ea_coverage_status") == "Unmatched (England)")
if unmatched_eng.count() > 0:
    print("\n--- Unmatched England Counties (inspect for alias tuning) ---")
    display(unmatched_eng.join(df_county_txns, on="county", how="left").orderBy(F.col("txn_count").desc()))

print("\n=== 5. Sample Previews ===")
display(df_risk.orderBy(F.col("flood_area_count").desc()).limit(15))
display(df_fact.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
