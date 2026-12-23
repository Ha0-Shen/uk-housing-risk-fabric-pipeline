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
from pyspark.sql.types import DecimalType, DateType, IntegerType

print("Silver transformation environment successfully initialized.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ppd_raw = spark.table("bronze_ppd_transactions")

df_ppd_clean = (
    df_ppd_raw.dropDuplicates(["transaction_id"])
    .select(
        F.col("transaction_id"),
        F.col("price").cast(IntegerType()).alias("price"),
        F.to_date(F.col("date_of_transfer"), "yyyy-MM-dd HH:mm").alias("date_of_transfer"),
        F.upper(F.trim(F.col("postcode"))).alias("postcode"),
        F.split(F.upper(F.trim(F.col("postcode"))), " ").getItem(0).alias("postcode_outcode"),
        F.when(F.col("property_type") == "D", "Detached")
        .when(F.col("property_type") == "S", "Semi-Detached")
        .when(F.col("property_type") == "T", "Terraced")
        .when(F.col("property_type") == "F", "Flat/Maisonette")
        .otherwise("Other").alias("property_type"),
        F.when(F.col("old_new") == "Y", "New Build")
        .when(F.col("old_new") == "N", "Established")
        .otherwise("Unknown").alias("old_new"),
        F.when(F.col("duration") == "F", "Freehold")
        .when(F.col("duration") == "L", "Leasehold")
        .otherwise("Unknown").alias("duration"),
        F.trim(F.col("paon")).alias("paon"),
        F.trim(F.col("saon")).alias("saon"),
        F.trim(F.col("street")).alias("street"),
        F.trim(F.col("locality")).alias("locality"),
        F.upper(F.trim(F.col("town_city"))).alias("town_city"),
        F.upper(F.trim(F.col("district"))).alias("district"),
        F.upper(F.trim(F.col("county"))).alias("county"),
        F.col("ppd_category_type"),
        F.col("record_status"),
        F.current_timestamp().alias("_processed_at"),
        F.lit("bronze_ppd_transactions").alias("_source_table")
    )
)

(
    df_ppd_clean.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_ppd_transactions")
)

print(f"Bronze raw count: {df_ppd_raw.count():,}")
print(f"Silver clean count: {spark.table('silver_ppd_transactions').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_flood_raw = spark.table("bronze_flood_areas")
print("Actual columns in bronze_flood_areas:", df_flood_raw.columns)

def safe_col(df, col_name):
    return F.col(col_name) if col_name in df.columns else F.lit(None).cast("string")

df_flood_clean = (
    df_flood_raw.dropDuplicates(["id"])
    .select(
        safe_col(df_flood_raw, "id").alias("id"),
        safe_col(df_flood_raw, "notation").alias("notation"),
        F.upper(
            F.trim(
                F.coalesce(
                    safe_col(df_flood_raw, "label"),
                    safe_col(df_flood_raw, "eaAreaName"),
                    F.lit("UNKNOWN")
                )
            )
        ).alias("area_name"),
        F.upper(F.trim(safe_col(df_flood_raw, "eaAreaName"))).alias("ea_area_name"),
        F.upper(F.trim(safe_col(df_flood_raw, "county"))).alias("county"),
        F.upper(F.trim(safe_col(df_flood_raw, "riverOrSea"))).alias("river_or_sea"),
        F.trim(safe_col(df_flood_raw, "description")).alias("description"),
        safe_col(df_flood_raw, "polygon").alias("polygon"),
        F.current_timestamp().alias("_processed_at"),
        F.lit("bronze_flood_areas").alias("_source_table")
    )
)

(
    df_flood_clean.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("silver_flood_areas")
)

print(f"Bronze raw count: {df_flood_raw.count():,}")
print(f"Silver clean count: {spark.table('silver_flood_areas').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_s_ppd = spark.table("silver_ppd_transactions")
df_s_flood = spark.table("silver_flood_areas")

print("--- Data Quality Audit Report ---")
print(f"PPD Missing Prices: {df_s_ppd.filter(F.col('price').isNull()).count()}")
print(f"PPD Missing Dates: {df_s_ppd.filter(F.col('date_of_transfer').isNull()).count()}")
print(f"PPD Missing Postcodes: {df_s_ppd.filter(F.col('postcode').isNull()).count()}")
print(f"Flood Missing Area Names: {df_s_flood.filter(F.col('area_name').isNull()).count()}")

print("\n--- silver_ppd_transactions Sample (5 rows) ---")
display(df_s_ppd.limit(5))

print("\n--- silver_flood_areas Sample (5 rows) ---")
display(df_s_flood.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
