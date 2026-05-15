# =============================================================
# Notebook : 02_silver_cleaning.py
# Layer    : Silver (Cleaned + Enriched)
# Purpose  : Clean Bronze data — remove nulls, fix types,
#            filter bad records, add derived columns
# Author   : Your Name
# Date     : 2024-01
# =============================================================

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

SILVER_DB    = "silver"
SILVER_TABLE = "cleaned_retail"
SILVER_PATH  = "/delta/silver/cleaned_retail"

spark.sql(f"CREATE DATABASE IF NOT EXISTS {SILVER_DB}")

# ── Step 1: Load Bronze Table ──────────────────────────────────
df = spark.table("bronze.raw_online_retail")

# ── Step 2: Data Quality Report (log BEFORE cleaning) ─────────
# This is your data quality audit — keep these numbers in docs
total_rows   = df.count()
null_cust    = df.filter(F.col("CustomerID").isNull()).count()
null_desc    = df.filter(F.col("Description").isNull()).count()
neg_qty      = df.filter(F.col("Quantity") < 0).count()
neg_price    = df.filter(F.col("UnitPrice") <= 0).count()
cancellations = df.filter(F.col("InvoiceNo").startswith("C")).count()
duplicates   = total_rows - df.dropDuplicates().count()

print("=" * 50)
print("DATA QUALITY REPORT — BRONZE LAYER")
print("=" * 50)
print(f"Total rows          : {total_rows:,}")
print(f"Null CustomerID     : {null_cust:,}  ({null_cust/total_rows*100:.1f}%)")
print(f"Null Description    : {null_desc:,}  ({null_desc/total_rows*100:.1f}%)")
print(f"Negative Quantity   : {neg_qty:,}   ({neg_qty/total_rows*100:.1f}%)")
print(f"Non-positive Price  : {neg_price:,}  ({neg_price/total_rows*100:.1f}%)")
print(f"Cancellations (C*)  : {cancellations:,}  ({cancellations/total_rows*100:.1f}%)")
print(f"Duplicates          : {duplicates:,}  ({duplicates/total_rows*100:.1f}%)")
print("=" * 50)

# ── Step 3: Cleaning Pipeline ─────────────────────────────────
# Each filter is documented so any analyst can understand WHY
df_clean = (
    df

    # FILTER 1: Remove rows without CustomerID
    # Can't do customer analytics (RFM) without this
    .filter(F.col("CustomerID").isNotNull())

    # FILTER 2: Remove cancelled orders
    # Invoices starting with 'C' are credit notes (returns)
    .filter(~F.col("InvoiceNo").startswith("C"))

    # FILTER 3: Remove non-positive quantities
    # Negative quantities indicate returns; zero = data error
    .filter(F.col("Quantity") > 0)

    # FILTER 4: Remove non-positive unit prices
    # Zero/negative prices are erroneous entries
    .filter(F.col("UnitPrice") > 0)

    # FILTER 5: Remove exact duplicate rows
    .dropDuplicates()

    # TYPE FIX: Parse InvoiceDate string to proper Timestamp
    # Format: "12/1/2010 8:26" (M/d/yyyy H:mm)
    .withColumn(
        "InvoiceDate",
        F.to_timestamp(F.col("InvoiceDate"), "M/d/yyyy H:mm")
    )

    # TYPE FIX: Ensure CustomerID is string (not float from CSV)
    .withColumn("CustomerID", F.col("CustomerID").cast("string"))

    # DERIVED COLUMN: TotalAmount = Quantity × UnitPrice
    # Core business metric for all revenue calculations
    .withColumn(
        "TotalAmount",
        F.round(F.col("Quantity") * F.col("UnitPrice"), 2)
    )

    # DERIVED COLUMNS: Date parts for partitioning and analysis
    .withColumn("Year",      F.year("InvoiceDate"))
    .withColumn("Month",     F.month("InvoiceDate"))
    .withColumn("DayOfWeek", F.dayofweek("InvoiceDate"))  # 1=Sun, 7=Sat
    .withColumn("Hour",      F.hour("InvoiceDate"))

    # TEXT CLEAN: Standardize Description to UPPER TRIM
    .withColumn(
        "Description",
        F.trim(F.upper(F.col("Description")))
    )

    # TEXT CLEAN: Trim country whitespace
    .withColumn("Country", F.trim(F.col("Country")))

    # REMOVE Bronze audit columns (not relevant in Silver)
    .drop("_ingestion_timestamp", "_source_file", "_batch_id", "_layer")

    # ADD Silver audit timestamp
    .withColumn("_silver_timestamp", F.current_timestamp())
)

# ── Step 4: Post-Cleaning Summary ─────────────────────────────
clean_rows = df_clean.count()
removed    = total_rows - clean_rows

print(f"\n✅ AFTER CLEANING:")
print(f"Clean rows  : {clean_rows:,}")
print(f"Removed     : {removed:,} ({removed/total_rows*100:.1f}%)")

# ── Step 5: Write to Silver Delta Table ───────────────────────
# Partition by Year and Month for faster time-range queries
(
    df_clean.write
    .format("delta")
    .mode("overwrite")
    .partitionBy("Year", "Month")       # speeds up monthly queries
    .option("overwriteSchema", "true")
    .save(SILVER_PATH)
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_DB}.{SILVER_TABLE}
    USING DELTA
    LOCATION '{SILVER_PATH}'
""")

# ── Step 6: Delta Optimization ────────────────────────────────
# OPTIMIZE compacts small files; ZORDER speeds CustomerID lookups
spark.sql(f"OPTIMIZE delta.`{SILVER_PATH}` ZORDER BY (CustomerID)")
print("\n✅ OPTIMIZE + ZORDER complete.")

# ── Step 7: Verify + Preview ───────────────────────────────────
verified = spark.sql(f"SELECT COUNT(*) FROM {SILVER_DB}.{SILVER_TABLE}").collect()[0][0]
print(f"✅ Silver table verified. Rows: {verified:,}")

display(df_clean.limit(5))
display(df_clean.describe(["Quantity", "UnitPrice", "TotalAmount"]))

# ── Step 8: Country distribution (sanity check) ───────────────
display(
    df_clean.groupBy("Country")
    .count()
    .orderBy(F.desc("count"))
    .limit(10)
)
