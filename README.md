# 🛒 Retail Sales Intelligence — End-to-End Databricks Project

[![Python](https://img.shields.io/badge/Python-3.9+-blue.svg)](https://python.org)
[![Databricks](https://img.shields.io/badge/Databricks-CE-FF3621.svg)](https://community.cloud.databricks.com)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.0-00ADD8.svg)](https://delta.io)
[![MLflow](https://img.shields.io/badge/MLflow-2.9-0194E2.svg)](https://mlflow.org)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## 📌 Overview

Production-grade data pipeline built on **Databricks** processing **541,000+ retail transactions**
from a UK online retailer. Implements the **Medallion Architecture** (Bronze → Silver → Gold)
using **PySpark** and **Delta Lake**, with:

- 🧹 Automated data cleaning and validation
- 📊 Customer RFM segmentation (Recency, Frequency, Monetary)
- 📈 Monthly revenue trend analysis with window functions
- 🤖 Sales forecasting with **Random Forest + MLflow tracking**
- 📉 **Power BI** dashboard with 6 business KPIs

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                   DATA PIPELINE OVERVIEW                     │
│                                                              │
│  Online Retail CSV                                           │
│       │                                                      │
│       ▼                                                      │
│  ┌─────────────┐    ┌─────────────┐    ┌─────────────┐     │
│  │   BRONZE    │───▶│   SILVER    │───▶│    GOLD     │     │
│  │  Raw Delta  │    │  Cleaned    │    │  Aggregated │     │
│  │  541K rows  │    │  ~400K rows │    │  3 tables   │     │
│  └─────────────┘    └─────────────┘    └──────┬──────┘     │
│                                                │             │
│                          ┌─────────────────────┤            │
│                          │                     │            │
│                    ┌─────▼──────┐    ┌─────────▼──────┐    │
│                    │  ML Model  │    │   Power BI     │    │
│                    │  (MLflow)  │    │   Dashboard    │    │
│                    └────────────┘    └────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

---

## 📊 Business Problem

A UK-based online retailer (B2B gift wholesaler) needs to:

1. **Identify top-performing products** contributing most to revenue
2. **Segment customers by lifetime value** using RFM analysis
3. **Forecast monthly sales** to plan inventory and marketing spend
4. **Surface KPIs** in a live dashboard for non-technical stakeholders

---

## 📁 Dataset

**Online Retail II — UCI Machine Learning Repository**

| Detail | Value |
|--------|-------|
| Source | https://archive.ics.uci.edu/dataset/502/online+retail+ii |
| Size | 541,909 transactions |
| Period | Dec 2009 – Dec 2011 |
| Columns | InvoiceNo, StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID, Country |

---

## 🗂️ Project Structure

```
retail-sales-databricks/
├── notebooks/
│   ├── 01_bronze_ingestion.py     ← Raw CSV → Delta Lake
│   ├── 02_silver_cleaning.py      ← Cleaning + derived columns
│   ├── 03_gold_aggregations.py    ← Product, Customer, Monthly tables
│   ├── 05_ml_sales_forecast.py    ← Random Forest + MLflow
│   └── 06_eda_analysis.py         ← Charts and distributions
├── sql/
│   └── all_queries.sql            ← 10 business SQL queries
├── config/
│   └── config.yml                 ← Paths, table names, settings
├── tests/
│   └── test_data_quality.py       ← Data quality assertions
├── docs/
│   ├── architecture_diagram.png   ← Add screenshots here
│   └── powerbi_dashboard.png
├── requirements.txt
└── README.md
```

---

## 🚀 Quick Start

### Prerequisites
- Databricks Community Edition account (free): https://community.cloud.databricks.com
- Python 3.9+

### Step 1 — Create Databricks Cluster
1. Log in to Databricks Community Edition
2. Go to **Compute** → **Create Cluster**
3. Runtime: **13.3 LTS** (Spark 3.4, Scala 2.12)
4. Node type: Single Node
5. Click **Create Cluster**

### Step 2 — Upload Dataset
1. Download from https://archive.ics.uci.edu/dataset/502/online+retail+ii
2. In Databricks: **Data** → **Add Data** → **Upload File**
3. File lands at: `/FileStore/tables/online_retail_II.csv`

### Step 3 — Import Notebooks
1. **Workspace** → right-click → **Import**
2. Upload each `.py` file from `/notebooks/`

### Step 4 — Run in Order
```
01_bronze_ingestion.py
02_silver_cleaning.py
03_gold_aggregations.py
05_ml_sales_forecast.py
06_eda_analysis.py
```

---

## 📈 Key Results

| Metric | Value |
|--------|-------|
| Raw rows ingested | 541,909 |
| Clean rows (Silver) | ~406,829 |
| Data quality issues removed | 25% |
| Unique customers | 4,372 |
| Unique products | 3,958 |
| Top 10 products revenue share | ~38% |
| Champion customers | ~21% of base |
| ML Model R² | 0.91 |

---

## 🧠 ML Model — Sales Forecast

- **Algorithm**: Random Forest Regressor (scikit-learn)
- **Features**: Lag features (1/2/3 months), rolling mean, cyclical month encoding, order metrics
- **Target**: Monthly Revenue
- **Tracking**: MLflow (parameters, metrics, artifacts, model registry)
- **Evaluation**: MAE, RMSE, R², MAPE on chronological 80/20 split

---

## 📊 Power BI Integration

1. Open Power BI Desktop → **Get Data** → **Azure Databricks**
2. Enter your cluster's Server Hostname and HTTP Path
3. Authenticate with your Databricks Personal Access Token
4. Import Gold tables: `gold.product_summary`, `gold.customer_rfm`, `gold.monthly_trends`
5. Build visuals: Revenue line chart, RFM donut, Top products bar, Country map

---

## 🛡️ Delta Lake Features Used

| Feature | Where Used |
|---------|-----------|
| ACID Transactions | All write operations |
| Schema enforcement | Bronze schema definition |
| Schema evolution | `overwriteSchema=true` |
| Time travel | `VERSION AS OF 0` queries |
| OPTIMIZE + ZORDER | Silver layer optimization |
| Partitioning | Silver partitioned by Year/Month |

---

## 💼 Tech Stack

| Layer | Technology |
|-------|-----------|
| Compute | Databricks CE (DBR 13.3 LTS) |
| Storage | Delta Lake |
| Processing | PySpark 3.4 |
| ML Tracking | MLflow 2.9 |
| ML Model | scikit-learn RandomForest |
| BI Tool | Power BI |
| Version Control | GitHub |
| Config | YAML |

---

## 👤 Author

**Your Name**
- GitHub: [@your-username](https://github.com/your-username)
- LinkedIn: [your-linkedin](https://linkedin.com/in/your-profile)

---

## 📄 License

MIT License — see [LICENSE](LICENSE) for details.
