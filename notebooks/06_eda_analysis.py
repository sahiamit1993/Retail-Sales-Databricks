# =============================================================
# Notebook : 06_eda_analysis.py
# Purpose  : Exploratory Data Analysis on Silver layer
#            Visualize distributions, outliers, trends
# Author   : Your Name
# Date     : 2024-01
# =============================================================

import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
from pyspark.sql import functions as F

# Load Silver table
df = spark.table("silver.cleaned_retail")

# ── 1. Basic Stats ─────────────────────────────────────────────
print("=== Silver Table Stats ===")
display(df.describe(["Quantity", "UnitPrice", "TotalAmount"]))

# ── 2. Revenue by Country (Top 10) ────────────────────────────
country_rev = (
    df.groupBy("Country")
    .agg(F.round(F.sum("TotalAmount"), 2).alias("Revenue"))
    .orderBy(F.desc("Revenue"))
    .limit(10)
    .toPandas()
)

fig, ax = plt.subplots(figsize=(10, 5))
sns.barplot(data=country_rev, x="Revenue", y="Country", palette="Blues_d", ax=ax)
ax.set_title("Top 10 Countries by Revenue", fontsize=14, fontweight="bold")
ax.set_xlabel("Total Revenue (£)")
ax.xaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"£{x:,.0f}"))
plt.tight_layout()
display(fig)

# ── 3. Monthly Revenue Trend ───────────────────────────────────
monthly = (
    df.groupBy("Year", "Month")
    .agg(F.round(F.sum("TotalAmount"), 2).alias("Revenue"))
    .orderBy("Year", "Month")
    .toPandas()
)
monthly["Period"] = monthly["Year"].astype(str) + "-" + monthly["Month"].astype(str).str.zfill(2)

fig2, ax2 = plt.subplots(figsize=(12, 5))
ax2.plot(monthly["Period"], monthly["Revenue"], marker="o", linewidth=2, color="#1f77b4")
ax2.fill_between(monthly["Period"], monthly["Revenue"], alpha=0.15)
ax2.set_title("Monthly Revenue Trend", fontsize=14, fontweight="bold")
ax2.set_ylabel("Revenue (£)")
ax2.tick_params(axis="x", rotation=45)
ax2.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, _: f"£{x:,.0f}"))
plt.tight_layout()
display(fig2)

# ── 4. Hour-of-Day Order Volume ────────────────────────────────
hourly = (
    df.groupBy("Hour")
    .agg(F.countDistinct("InvoiceNo").alias("NumOrders"))
    .orderBy("Hour")
    .toPandas()
)

fig3, ax3 = plt.subplots(figsize=(10, 4))
ax3.bar(hourly["Hour"], hourly["NumOrders"], color="#2196F3", edgecolor="white")
ax3.set_title("Orders by Hour of Day", fontsize=13, fontweight="bold")
ax3.set_xlabel("Hour")
ax3.set_ylabel("Number of Orders")
ax3.set_xticks(range(0, 24))
plt.tight_layout()
display(fig3)

# ── 5. TotalAmount Distribution (Box Plot) ────────────────────
amount_pd = df.filter(F.col("TotalAmount") < 500).select("TotalAmount").toPandas()

fig4, ax4 = plt.subplots(figsize=(8, 4))
ax4.boxplot(amount_pd["TotalAmount"], vert=False, patch_artist=True,
            boxprops=dict(facecolor="#90CAF9"))
ax4.set_title("Order Amount Distribution (< £500)", fontsize=13, fontweight="bold")
ax4.set_xlabel("Total Amount (£)")
plt.tight_layout()
display(fig4)

print("\n✅ EDA Complete. All charts displayed above.")
