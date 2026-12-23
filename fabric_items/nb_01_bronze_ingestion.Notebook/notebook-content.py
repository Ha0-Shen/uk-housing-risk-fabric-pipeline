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

import os
import requests

raw_dir = "/lakehouse/default/Files/raw/land_registry"
os.makedirs(raw_dir, exist_ok=True)

years = [2024, 2025]
base_url = "http://prod.publicdata.landregistry.gov.uk.s3-website-eu-west-1.amazonaws.com"

for year in years:
    url = f"{base_url}/pp-{year}.csv"
    out_path = f"{raw_dir}/pp-{year}.csv"
    print(f"Downloading {url} ...")
    with requests.get(url, stream=True, timeout=180) as r:
        r.raise_for_status()
        with open(out_path, "wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
    size_mb = os.path.getsize(out_path) / (1024 * 1024)
    print(f"Saved {out_path} ({size_mb:.2f} MB)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType

ppd_schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("price", StringType(), True),
    StructField("date_of_transfer", StringType(), True),
    StructField("postcode", StringType(), True),
    StructField("property_type", StringType(), True),
    StructField("old_new", StringType(), True),
    StructField("duration", StringType(), True),
    StructField("paon", StringType(), True),
    StructField("saon", StringType(), True),
    StructField("street", StringType(), True),
    StructField("locality", StringType(), True),
    StructField("town_city", StringType(), True),
    StructField("district", StringType(), True),
    StructField("county", StringType(), True),
    StructField("ppd_category_type", StringType(), True),
    StructField("record_status", StringType(), True),
])

df_ppd_raw = (
    spark.read
    .option("header", "false")
    .option("quote", '"')
    .option("escape", '"')
    .schema(ppd_schema)
    .csv("Files/raw/land_registry/pp-*.csv")
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
)

(
    df_ppd_raw.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("bronze_ppd_transactions")
)

print(f"bronze_ppd_transactions row count: {spark.table('bronze_ppd_transactions').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
import requests
import json
import re
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, ArrayType

flood_dir = "/lakehouse/default/Files/raw/flood_risk"
os.makedirs(flood_dir, exist_ok=True)

flood_url = "https://environment.data.gov.uk/flood-monitoring/id/floodAreas?_limit=5000"
resp = requests.get(flood_url, timeout=120)
resp.raise_for_status()

raw_json_path = f"{flood_dir}/flood_areas_raw.json"
with open(raw_json_path, "w", encoding="utf-8") as f:
    f.write(resp.text)

items = resp.json().get("items", [])
print(f"Fetched {len(items):,} flood risk areas from Environment Agency API")

jsonl_path = f"{flood_dir}/flood_areas_items.jsonl"
with open(jsonl_path, "w", encoding="utf-8") as f:
    for item in items:
        f.write(json.dumps(item) + "\n")

df_flood_raw = spark.read.json("Files/raw/flood_risk/flood_areas_items.jsonl")

clean_cols = []
for field in df_flood_raw.schema.fields:
    c = field.name
    safe_name = re.sub(r"[^a-zA-Z0-9_]", "_", c).lstrip("_")
    col_expr = F.col(f"`{c}`")
    if isinstance(field.dataType, (StructType, ArrayType)):
        col_expr = F.to_json(col_expr)
    clean_cols.append(col_expr.alias(safe_name))

df_flood_bronze = (
    df_flood_raw.select(*clean_cols)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_url", F.lit(flood_url))
)

(
    df_flood_bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("bronze_flood_areas")
)

print(f"bronze_flood_areas row count: {spark.table('bronze_flood_areas').count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.table("bronze_ppd_transactions").limit(5))
display(spark.table("bronze_flood_areas").limit(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
