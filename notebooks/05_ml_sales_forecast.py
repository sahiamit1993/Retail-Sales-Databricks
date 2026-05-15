# =============================================================
# Notebook : 05_ml_sales_forecast.py
# Purpose  : Forecast monthly revenue using Random Forest
#            Track all experiments in MLflow (params, metrics,
#            artifacts, model registration)
# Author   : Your Name
# Date     : 2024-01
# =============================================================

import mlflow
import mlflow.sklearn
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns

from sklearn.ensemble import RandomForestRegressor
from sklearn.model_selection import train_test_split, cross_val_score
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import Pipeline

# ── Step 1: Load Gold Monthly Trends ──────────────────────────
# Convert PySpark DataFrame to Pandas for scikit-learn
df_monthly = (
    spark.table("gold.monthly_trends")
    .drop("_gold_timestamp")          # remove audit column
    .toPandas()
)

# Sort chronologically (critical for time-series lag features)
df_monthly = df_monthly.sort_values(["Year", "Month"]).reset_index(drop=True)
print(f"Months of data: {len(df_monthly)}")
print(df_monthly[["Year", "Month", "MonthlyRevenue"]].to_string())

# ── Step 2: Feature Engineering ───────────────────────────────
# Time-series features: lag values give the model "memory"

# LAG features: previous N months' revenue
for lag in [1, 2, 3]:
    df_monthly[f"Lag_{lag}"] = df_monthly["MonthlyRevenue"].shift(lag)

# Rolling statistics: smoothed trend signal
df_monthly["Rolling_Mean_3"] = df_monthly["MonthlyRevenue"].rolling(window=3).mean()
df_monthly["Rolling_Std_3"]  = df_monthly["MonthlyRevenue"].rolling(window=3).std()

# Seasonality: month as a cyclic feature
df_monthly["Month_Sin"] = np.sin(2 * np.pi * df_monthly["Month"] / 12)
df_monthly["Month_Cos"] = np.cos(2 * np.pi * df_monthly["Month"] / 12)

# Drop NaN rows created by lag/rolling (first few months)
df_ml = df_monthly.dropna().reset_index(drop=True)
print(f"\nRows available for ML (after lag): {len(df_ml)}")

# ── Step 3: Define Features and Target ────────────────────────
FEATURES = [
    "Month", "Year",
    "NumOrders", "ActiveCustomers", "TotalUnits",
    "AvgOrderValue", "UniqueProducts",
    "Lag_1", "Lag_2", "Lag_3",
    "Rolling_Mean_3", "Rolling_Std_3",
    "Month_Sin", "Month_Cos",
]
TARGET = "MonthlyRevenue"

X = df_ml[FEATURES]
y = df_ml[TARGET]

print(f"\nFeatures: {FEATURES}")
print(f"X shape: {X.shape} | y shape: {y.shape}")

# ── Step 4: Train/Test Split ───────────────────────────────────
# No shuffle=True for time series — preserve temporal order
# Last 20% of months = test set
X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.2, shuffle=False
)
print(f"\nTrain months: {len(X_train)} | Test months: {len(X_test)}")

# ── Step 5: MLflow Experiment Setup ───────────────────────────
# Set experiment — creates it if it doesn't exist
EXPERIMENT_NAME = "/Users/your_email@domain.com/retail_sales_forecast"
mlflow.set_experiment(EXPERIMENT_NAME)

# ── Step 6: MLflow Training Run ───────────────────────────────
with mlflow.start_run(run_name="RandomForest_v1") as run:

    # --- Hyperparameters (log everything you'll want to compare later) ---
    params = {
        "n_estimators":   200,
        "max_depth":      6,
        "min_samples_split": 2,
        "min_samples_leaf":  1,
        "random_state":   42,
        "n_jobs":         -1,
    }

    # Log each parameter to MLflow
    for param_name, param_val in params.items():
        mlflow.log_param(param_name, param_val)

    mlflow.log_param("features",     FEATURES)
    mlflow.log_param("target",       TARGET)
    mlflow.log_param("train_months", len(X_train))
    mlflow.log_param("test_months",  len(X_test))
    mlflow.log_param("split_method", "chronological_80_20")

    # --- Train Model ---
    model = RandomForestRegressor(**params)
    model.fit(X_train, y_train)

    # --- Evaluate on Test Set ---
    y_pred = model.predict(X_test)

    mae  = mean_absolute_error(y_test, y_pred)
    rmse = np.sqrt(mean_squared_error(y_test, y_pred))
    r2   = r2_score(y_test, y_pred)
    mape = np.mean(np.abs((y_test - y_pred) / y_test)) * 100  # % error

    # Log all metrics
    mlflow.log_metric("MAE",  round(mae, 2))
    mlflow.log_metric("RMSE", round(rmse, 2))
    mlflow.log_metric("R2",   round(r2, 4))
    mlflow.log_metric("MAPE", round(mape, 2))

    print("=" * 45)
    print("MODEL EVALUATION RESULTS")
    print("=" * 45)
    print(f"MAE  : £{mae:,.2f}  (mean absolute error)")
    print(f"RMSE : £{rmse:,.2f}  (root mean square error)")
    print(f"R²   : {r2:.4f}  (1.0 = perfect)")
    print(f"MAPE : {mape:.2f}%  (mean abs % error)")

    # --- Feature Importance Plot (logged as artifact) ---
    fi = pd.Series(model.feature_importances_, index=FEATURES)
    fi_sorted = fi.sort_values(ascending=True)

    fig, ax = plt.subplots(figsize=(9, 6))
    fi_sorted.plot(kind="barh", ax=ax, color="#4472C4", edgecolor="white")
    ax.set_title("Feature Importance — Sales Forecast Model", fontsize=14, fontweight="bold")
    ax.set_xlabel("Importance Score")
    ax.axvline(x=0.1, color="red", linestyle="--", alpha=0.5, label="10% threshold")
    ax.legend()
    plt.tight_layout()
    plt.savefig("/tmp/feature_importance.png", dpi=120, bbox_inches="tight")
    mlflow.log_artifact("/tmp/feature_importance.png")
    plt.show()

    # --- Actual vs Predicted Plot ---
    fig2, ax2 = plt.subplots(figsize=(10, 5))
    ax2.plot(range(len(y_test)), y_test.values,  label="Actual",    marker="o", linewidth=2)
    ax2.plot(range(len(y_test)), y_pred,          label="Predicted", marker="s", linewidth=2, linestyle="--")
    ax2.set_title("Actual vs Predicted — Monthly Revenue", fontsize=13, fontweight="bold")
    ax2.set_ylabel("Revenue (£)")
    ax2.set_xlabel("Month Index (Test Set)")
    ax2.legend()
    ax2.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, p: f"£{x:,.0f}"))
    plt.tight_layout()
    plt.savefig("/tmp/actual_vs_predicted.png", dpi=120, bbox_inches="tight")
    mlflow.log_artifact("/tmp/actual_vs_predicted.png")
    plt.show()

    # --- Log Model to MLflow Model Registry ---
    # This allows you to version and deploy models via MLflow
    mlflow.sklearn.log_model(
        sk_model            = model,
        artifact_path       = "random_forest_model",
        registered_model_name = "retail_sales_forecast",  # creates registry entry
    )

    print(f"\n✅ Run complete!")
    print(f"   Run ID     : {run.info.run_id}")
    print(f"   Experiment : {EXPERIMENT_NAME}")
    print(f"   Model      : retail_sales_forecast (MLflow Model Registry)")

# ── Step 7: Cross-Validation Score ────────────────────────────
# Run 3-fold CV on full dataset as additional validation
cv_model = RandomForestRegressor(n_estimators=200, max_depth=6, random_state=42)
cv_scores = cross_val_score(cv_model, X, y, cv=3, scoring="r2")
print(f"\nCross-Validation R² scores: {cv_scores.round(3)}")
print(f"Mean CV R²: {cv_scores.mean():.3f} ± {cv_scores.std():.3f}")

# ── Step 8: Load Registered Model (demonstrate MLflow loading) ─
print("\n--- Loading model from MLflow Registry ---")
loaded_model = mlflow.sklearn.load_model(f"models:/retail_sales_forecast/1")
test_pred = loaded_model.predict(X_test)
print(f"Loaded model RMSE: £{np.sqrt(mean_squared_error(y_test, test_pred)):,.2f}")
