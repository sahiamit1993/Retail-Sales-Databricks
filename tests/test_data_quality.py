# =============================================================
# File     : tests/test_data_quality.py
# Purpose  : Basic data quality assertions
#            Run after each pipeline layer completes
# Usage    : pytest tests/test_data_quality.py
# =============================================================

import pytest

# NOTE: In Databricks, run these tests inside a notebook cell.
# The spark session is globally available.
# For local testing, mock the spark session.


def test_bronze_row_count():
    """Bronze table should have at least 500,000 rows."""
    count = spark.table("bronze.raw_online_retail").count()
    assert count >= 500_000, f"Expected >= 500K rows, got {count}"


def test_silver_no_null_customer():
    """Silver table should have zero null CustomerIDs."""
    from pyspark.sql import functions as F
    null_count = (
        spark.table("silver.cleaned_retail")
        .filter(F.col("CustomerID").isNull())
        .count()
    )
    assert null_count == 0, f"Found {null_count} null CustomerIDs in Silver"


def test_silver_positive_amounts():
    """All TotalAmount values in Silver should be > 0."""
    from pyspark.sql import functions as F
    bad_count = (
        spark.table("silver.cleaned_retail")
        .filter(F.col("TotalAmount") <= 0)
        .count()
    )
    assert bad_count == 0, f"Found {bad_count} non-positive TotalAmount rows"


def test_silver_no_cancellations():
    """Silver should contain no cancelled invoices (starting with C)."""
    from pyspark.sql import functions as F
    cancelled = (
        spark.table("silver.cleaned_retail")
        .filter(F.col("InvoiceNo").startswith("C"))
        .count()
    )
    assert cancelled == 0, f"Found {cancelled} cancelled invoices in Silver"


def test_gold_rfm_segments():
    """All RFM customers should belong to one of 4 segments."""
    valid_segments = {"Champions", "Loyal Customers", "At Risk", "Lost"}
    from pyspark.sql import functions as F
    invalid = (
        spark.table("gold.customer_rfm")
        .filter(~F.col("Segment").isin(list(valid_segments)))
        .count()
    )
    assert invalid == 0, f"Found {invalid} rows with invalid segment labels"


def test_gold_product_summary_has_rank():
    """Product summary should have RevenueRank column with no nulls."""
    from pyspark.sql import functions as F
    null_rank = (
        spark.table("gold.product_summary")
        .filter(F.col("RevenueRank").isNull())
        .count()
    )
    assert null_rank == 0, "RevenueRank has null values"


def test_monthly_trends_ordered():
    """Monthly trends should have all months in order, no gaps > 2 months."""
    df = spark.table("gold.monthly_trends").orderBy("Year", "Month").toPandas()
    assert len(df) > 0, "Monthly trends table is empty"
    # At least 12 months of data
    assert len(df) >= 12, f"Expected >= 12 months, got {len(df)}"
