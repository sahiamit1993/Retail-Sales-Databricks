# =============================================================
# Notebook : 01_bronze_ingestion.py
# Layer    : Bronze (Raw Ingestion)
# Purpose  : Ingest raw Online Retail II CSV into Delta Lake
#            with zero transformation — preserve raw data as-is
# Dataset  : https://archive.ics.uci.edu/dataset/502/online+retail+ii
# Author   : Your Name
# Date     : 2024-01
# =============================================================

# Databricks Community Edition Note:
#   - SparkSession is pre-created as 'spark' in Databricks notebooks
#   - DBFS root is /FileStore/ for user uploads
#   - Run cells top to bottom; each %md cell is a markdown header

# ── Imports ───────────────────────────────────────────────────
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)
from pyspark.sql.functions import current_timestamp, lit, input_file_name
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("bronze_ingestion")

# ── Configuration (change paths if needed) ────────────────────
RAW_DATA_PATH = "/FileStore/tables/online_retail_II.csv"
BRONZE_DB     = "bronze"
BRONZE_TABLE  = "raw_online_retail"
BRONZE_PATH   = "/delta/bronze/raw_online_retail"
BATCH_ID      = "batch_001"

# ── Step 1: Create Bronze Database ────────────────────────────
spark.sql(f"CREATE DATABASE IF NOT EXISTS {BRONZE_DB}")
logger.info(f"✅ Database '{BRONZE_DB}' ready.")

# ── Step 2: Explicit Schema Definition ────────────────────────
# Best practice: define schema instead of inferSchema=True
# Avoids full file scan for type inference on large files
schema = StructType([
    StructField("InvoiceNo",   StringType(),  True),  # e.g. 536365
    StructField("StockCode",   StringType(),  True),  # e.g. 85123A
    StructField("Description", StringType(),  True),  # product name
    StructField("Quantity",    IntegerType(), True),  # units sold
    StructField("InvoiceDate", StringType(),  True),  # raw string, fix in Silver
    StructField("UnitPrice",   DoubleType(),  True),  # price per unit (GBP)
    StructField("CustomerID",  StringType(),  True),  # nullable (some missing)
    StructField("Country",     StringType(),  True),  # customer country
])

# ── Step 3: Read Raw CSV ───────────────────────────────────────
logger.info("Reading raw CSV from DBFS...")
df_raw = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("encoding", "ISO-8859-1")   # UK retail file uses Latin-1 encoding
    .option("multiLine", "false")
    .schema(schema)
    .load(RAW_DATA_PATH)
)

row_count = df_raw.count()
logger.info(f"📥 Rows ingested: {row_count:,}")

# ── Step 4: Add Audit / Metadata Columns ──────────────────────
# These columns help with lineage tracking and debugging
df_raw = (
    df_raw
    .withColumn("_ingestion_timestamp", current_timestamp())
    .withColumn("_source_file", input_file_name())
    .withColumn("_batch_id", lit(BATCH_ID))
    .withColumn("_layer", lit("bronze"))
)

# ── Step 5: Write to Delta Lake (Bronze) ──────────────────────
# Use overwrite on first load; switch to append for incremental loads
logger.info(f"Writing to Delta at: {BRONZE_PATH}")
(
    df_raw.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")  # allow schema changes on re-run
    .save(BRONZE_PATH)
)

# ── Step 6: Register Table in Hive Metastore ──────────────────
# This lets you query with SQL: SELECT * FROM bronze.raw_online_retail
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_DB}.{BRONZE_TABLE}
    USING DELTA
    LOCATION '{BRONZE_PATH}'
""")

# ── Step 7: Verify Write ───────────────────────────────────────
verified_count = spark.sql(
    f"SELECT COUNT(*) FROM {BRONZE_DB}.{BRONZE_TABLE}"
).collect()[0][0]
logger.info(f"✅ Bronze table verified. Rows: {verified_count:,}")

# ── Step 8: Show Sample + Schema ──────────────────────────────
print("\n=== Sample Bronze Data ===")
display(df_raw.limit(5))

print("\n=== Schema ===")
df_raw.printSchema()

# ── Step 9: Delta Table History (ACID transaction log) ─────────
print("\n=== Delta Transaction History ===")
display(spark.sql(f"DESCRIBE HISTORY delta.`{BRONZE_PATH}`"))
