# =============================================================
# Notebook : 03_gold_aggregations.py
# Layer    : Gold (Business-Level Aggregations)
# Purpose  : Produce 3 business tables:
#            1. product_summary   — top products by revenue
#            2. customer_rfm      — RFM customer segmentation
#            3. monthly_trends    — revenue trends over time
# Author   : Your Name
# Date     : 2024-01
# =============================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

GOLD_DB   = "gold"
GOLD_PATH = "/delta/gold"
spark.sql(f"CREATE DATABASE IF NOT EXISTS {GOLD_DB}")

# ── Load Silver (our clean, enriched source) ──────────────────
df = spark.table("silver.cleaned_retail")
print(f"Silver rows loaded: {df.count():,}")

# =============================================================
# GOLD TABLE 1: Product Sales Summary
# Business question: Which products drive the most revenue?
# =============================================================

# Window spec: rank products globally by total revenue
revenue_window = Window.orderBy(F.desc("TotalRevenue"))

product_summary = (
    df
    .groupBy("StockCode", "Description")
    .agg(
        F.sum("Quantity").alias("TotalUnitsSold"),
        F.round(F.sum("TotalAmount"), 2).alias("TotalRevenue"),
        F.countDistinct("InvoiceNo").alias("NumTransactions"),
        F.countDistinct("CustomerID").alias("UniqueCustomers"),
        F.round(F.avg("UnitPrice"), 2).alias("AvgUnitPrice"),
        F.round(F.min("UnitPrice"), 2).alias("MinUnitPrice"),
        F.round(F.max("UnitPrice"), 2).alias("MaxUnitPrice"),
    )
    # Revenue rank (1 = highest revenue product)
    .withColumn("RevenueRank", F.rank().over(revenue_window))
    # Revenue share: what % of total revenue does this product contribute?
    .withColumn(
        "RevenuePct",
        F.round(
            F.col("TotalRevenue") / F.sum("TotalRevenue").over(Window.orderBy()) * 100,
            2
        )
    )
    .withColumn("_gold_timestamp", F.current_timestamp())
)

product_summary.write.format("delta").mode("overwrite") \
    .save(f"{GOLD_PATH}/product_summary")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {GOLD_DB}.product_summary
    USING DELTA LOCATION '{GOLD_PATH}/product_summary'
""")
print(f"✅ gold.product_summary: {product_summary.count()} products")

# =============================================================
# GOLD TABLE 2: Customer RFM Segmentation
# Business question: Who are our best customers?
#
# Recency  — days since last purchase (lower = better)
# Frequency — number of unique invoices (higher = better)
# Monetary  — total spend (higher = better)
# =============================================================

# Reference date: 1 day after the last invoice in the dataset
max_invoice_date = df.agg(F.max("InvoiceDate")).collect()[0][0]
print(f"Max invoice date for RFM reference: {max_invoice_date}")

rfm_raw = (
    df
    .groupBy("CustomerID")
    .agg(
        # Recency: days from last purchase to reference date
        F.datediff(
            F.lit(max_invoice_date) + F.expr("INTERVAL 1 DAY"),
            F.max("InvoiceDate")
        ).alias("Recency"),

        # Frequency: number of unique purchase invoices
        F.countDistinct("InvoiceNo").alias("Frequency"),

        # Monetary: total revenue from this customer
        F.round(F.sum("TotalAmount"), 2).alias("Monetary"),

        # Additional context fields
        F.first("Country").alias("Country"),
        F.min("InvoiceDate").alias("FirstPurchaseDate"),
        F.max("InvoiceDate").alias("LastPurchaseDate"),
    )
)

# Score each RFM dimension 1-5 using ntile (5 = best customer)
# NOTE: Recency sorts ascending (fewer days = more recent = score 5)
#       Frequency and Monetary sort descending (higher = score 5)
rfm_scored = (
    rfm_raw
    .withColumn(
        "R_Score",
        F.ntile(5).over(Window.orderBy(F.asc("Recency")))    # lower recency = higher score
    )
    .withColumn(
        "F_Score",
        F.ntile(5).over(Window.orderBy(F.asc("Frequency")))
    )
    .withColumn(
        "M_Score",
        F.ntile(5).over(Window.orderBy(F.asc("Monetary")))
    )
    # Combined RFM score (3-15 range)
    .withColumn(
        "RFM_Score",
        F.col("R_Score") + F.col("F_Score") + F.col("M_Score")
    )
    # Business segment labels based on combined score
    .withColumn(
        "Segment",
        F.when(F.col("RFM_Score") >= 13, "Champions")
         .when(F.col("RFM_Score") >= 10, "Loyal Customers")
         .when(F.col("RFM_Score") >= 7,  "At Risk")
         .otherwise("Lost")
    )
    .withColumn("_gold_timestamp", F.current_timestamp())
)

rfm_scored.write.format("delta").mode("overwrite") \
    .save(f"{GOLD_PATH}/customer_rfm")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {GOLD_DB}.customer_rfm
    USING DELTA LOCATION '{GOLD_PATH}/customer_rfm'
""")
print(f"✅ gold.customer_rfm: {rfm_scored.count()} customers")

# Print segment distribution
print("\n=== Customer Segments ===")
display(
    rfm_scored
    .groupBy("Segment")
    .agg(
        F.count("CustomerID").alias("Customers"),
        F.round(F.avg("Monetary"), 2).alias("AvgSpend"),
        F.round(F.avg("Frequency"), 1).alias("AvgOrders"),
    )
    .orderBy(F.desc("AvgSpend"))
)

# =============================================================
# GOLD TABLE 3: Monthly Revenue Trends
# Business question: How is revenue trending month over month?
# =============================================================

# Window ordered chronologically for lag/cumulative calculations
time_window = Window.orderBy("Year", "Month")

monthly_trends = (
    df
    .groupBy("Year", "Month")
    .agg(
        F.round(F.sum("TotalAmount"), 2).alias("MonthlyRevenue"),
        F.countDistinct("InvoiceNo").alias("NumOrders"),
        F.countDistinct("CustomerID").alias("ActiveCustomers"),
        F.sum("Quantity").alias("TotalUnits"),
        F.round(F.avg("TotalAmount"), 2).alias("AvgOrderValue"),
        F.countDistinct("StockCode").alias("UniqueProducts"),
    )
    # Previous month's revenue using LAG window function
    .withColumn(
        "PrevMonthRevenue",
        F.lag("MonthlyRevenue", 1).over(time_window)
    )
    # Month-over-month growth percentage
    .withColumn(
        "MoM_Growth_Pct",
        F.round(
            (F.col("MonthlyRevenue") - F.col("PrevMonthRevenue"))
            / F.col("PrevMonthRevenue") * 100,
            2
        )
    )
    # Cumulative revenue (running total)
    .withColumn(
        "CumulativeRevenue",
        F.round(
            F.sum("MonthlyRevenue").over(
                time_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)
            ),
            2
        )
    )
    .orderBy("Year", "Month")
    .withColumn("_gold_timestamp", F.current_timestamp())
)

monthly_trends.write.format("delta").mode("overwrite") \
    .save(f"{GOLD_PATH}/monthly_trends")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {GOLD_DB}.monthly_trends
    USING DELTA LOCATION '{GOLD_PATH}/monthly_trends'
""")
print(f"✅ gold.monthly_trends: {monthly_trends.count()} months")

# Final summary
print("\n=== Monthly Revenue Trends ===")
display(monthly_trends)

print("\n\n✅ GOLD LAYER COMPLETE")
print(f"   Tables: {GOLD_DB}.product_summary")
print(f"           {GOLD_DB}.customer_rfm")
print(f"           {GOLD_DB}.monthly_trends")
