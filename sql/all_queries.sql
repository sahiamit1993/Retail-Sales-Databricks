-- ============================================================
-- File    : sql/all_queries.sql
-- Purpose : Business analytics SQL queries for Gold layer
--           Use in Databricks SQL Editor or Power BI Direct Query
-- Author  : Your Name
-- Date    : 2024-01
-- ============================================================


-- ============================================================
-- QUERY 1: Top 10 Products by Revenue
-- Business: What are our best-selling products?
-- ============================================================
SELECT
    StockCode,
    Description,
    CONCAT('£', FORMAT_NUMBER(TotalRevenue, 2))   AS TotalRevenue,
    FORMAT_NUMBER(TotalUnitsSold, 0)               AS UnitsSold,
    FORMAT_NUMBER(UniqueCustomers, 0)              AS UniqueCustomers,
    RevenueRank,
    CONCAT(RevenuePct, '%')                        AS RevenueShare
FROM gold.product_summary
WHERE RevenueRank <= 10
ORDER BY RevenueRank;


-- ============================================================
-- QUERY 2: Customer Segment Analysis (RFM)
-- Business: How are our customers distributed by value?
-- ============================================================
SELECT
    Segment,
    COUNT(CustomerID)                              AS NumCustomers,
    ROUND(COUNT(CustomerID) * 100.0
        / SUM(COUNT(CustomerID)) OVER(), 1)        AS PctOfCustomers,
    ROUND(AVG(Monetary), 2)                        AS AvgLifetimeValue,
    ROUND(AVG(Frequency), 1)                       AS AvgOrders,
    ROUND(AVG(Recency), 0)                         AS AvgDaysSincePurchase,
    ROUND(SUM(Monetary), 2)                        AS SegmentTotalRevenue
FROM gold.customer_rfm
GROUP BY Segment
ORDER BY AvgLifetimeValue DESC;


-- ============================================================
-- QUERY 3: Monthly Revenue Trend + MoM Growth
-- Business: Is revenue growing month over month?
-- ============================================================
SELECT
    CONCAT(Year, '-', LPAD(Month, 2, '0'))         AS YearMonth,
    ROUND(MonthlyRevenue, 2)                       AS Revenue,
    NumOrders,
    ActiveCustomers,
    ROUND(AvgOrderValue, 2)                        AS AvgOrderValue,
    CONCAT(MoM_Growth_Pct, '%')                    AS MoMGrowth,
    ROUND(CumulativeRevenue, 2)                    AS RunningTotal
FROM gold.monthly_trends
ORDER BY Year, Month;


-- ============================================================
-- QUERY 4: Revenue by Country (for Power BI Map visual)
-- Business: Where are our customers located?
-- ============================================================
SELECT
    Country,
    COUNT(DISTINCT CustomerID)                     AS Customers,
    ROUND(SUM(TotalAmount), 2)                     AS TotalRevenue,
    COUNT(DISTINCT InvoiceNo)                      AS TotalOrders,
    ROUND(AVG(TotalAmount), 2)                     AS AvgOrderValue,
    ROUND(SUM(TotalAmount) * 100.0
        / SUM(SUM(TotalAmount)) OVER(), 2)         AS RevenueSharePct
FROM silver.cleaned_retail
GROUP BY Country
ORDER BY TotalRevenue DESC;


-- ============================================================
-- QUERY 5: Day-of-Week Revenue Pattern
-- Business: Which days generate the most orders?
-- ============================================================
SELECT
    CASE DayOfWeek
        WHEN 1 THEN 'Sunday'
        WHEN 2 THEN 'Monday'
        WHEN 3 THEN 'Tuesday'
        WHEN 4 THEN 'Wednesday'
        WHEN 5 THEN 'Thursday'
        WHEN 6 THEN 'Friday'
        WHEN 7 THEN 'Saturday'
    END                                            AS DayName,
    DayOfWeek,
    COUNT(DISTINCT InvoiceNo)                      AS NumOrders,
    ROUND(SUM(TotalAmount), 2)                     AS TotalRevenue,
    ROUND(AVG(TotalAmount), 2)                     AS AvgOrderValue
FROM silver.cleaned_retail
GROUP BY DayOfWeek
ORDER BY DayOfWeek;


-- ============================================================
-- QUERY 6: Hour-of-Day Order Volume
-- Business: When do customers shop during the day?
-- ============================================================
SELECT
    Hour,
    COUNT(DISTINCT InvoiceNo)                      AS NumOrders,
    ROUND(SUM(TotalAmount), 2)                     AS TotalRevenue
FROM silver.cleaned_retail
WHERE Hour BETWEEN 6 AND 20                        -- filter business hours
GROUP BY Hour
ORDER BY Hour;


-- ============================================================
-- QUERY 7: Champion Customers (Top 20 by spend)
-- Business: Who are our highest-value customers?
-- ============================================================
SELECT
    r.CustomerID,
    r.Segment,
    r.Monetary                                     AS TotalSpend,
    r.Frequency                                    AS NumOrders,
    r.Recency                                      AS DaysSinceLastPurchase,
    r.RFM_Score,
    r.Country
FROM gold.customer_rfm r
WHERE r.Segment = 'Champions'
ORDER BY r.Monetary DESC
LIMIT 20;


-- ============================================================
-- QUERY 8: Delta Lake Time Travel
-- Business: Compare data across pipeline versions for auditing
-- ============================================================

-- Show all versions of the Silver table
DESCRIBE HISTORY delta.`/delta/silver/cleaned_retail`;

-- Query the original Bronze load (version 0)
SELECT COUNT(*) AS RowCount_V0
FROM delta.`/delta/bronze/raw_online_retail`
VERSION AS OF 0;

-- Query Silver at a specific timestamp
-- SELECT COUNT(*) FROM silver.cleaned_retail
-- TIMESTAMP AS OF '2024-01-15 10:00:00';


-- ============================================================
-- QUERY 9: Products Never Purchased in UK
-- Business: Which products are only international?
-- ============================================================
SELECT DISTINCT
    s.StockCode,
    s.Description,
    COUNT(DISTINCT s.Country)                      AS NumCountries
FROM silver.cleaned_retail s
WHERE s.StockCode NOT IN (
    SELECT StockCode
    FROM silver.cleaned_retail
    WHERE Country = 'United Kingdom'
)
GROUP BY s.StockCode, s.Description
ORDER BY NumCountries DESC
LIMIT 20;


-- ============================================================
-- QUERY 10: Revenue KPI Summary (for Power BI KPI Cards)
-- Business: Single-row summary of all top-level KPIs
-- ============================================================
SELECT
    ROUND(SUM(TotalAmount), 2)                     AS TotalRevenue,
    COUNT(DISTINCT InvoiceNo)                      AS TotalOrders,
    COUNT(DISTINCT CustomerID)                     AS TotalCustomers,
    COUNT(DISTINCT StockCode)                      AS UniqueProducts,
    ROUND(AVG(TotalAmount), 2)                     AS AvgOrderValue,
    COUNT(DISTINCT Country)                        AS CountriesServed
FROM silver.cleaned_retail;
