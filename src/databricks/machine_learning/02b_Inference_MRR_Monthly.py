# Databricks notebook source
# Databricks notebook source
import mlflow
import pandas as pd
from pyspark.sql.functions import col, concat_ws, to_date, lpad, lit
from pyspark.sql.types import DoubleType
from datetime import date

# Calculate "today" dynamically in YYYY-MM-DD format
today_str = date.today().strftime('%Y-%m-01')

target_month = today_str

storage_account = "stsaasdatalake"
client_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-clientID")
tenant_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-tenantID")
client_secret = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-secretValue")

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net", client_id)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net", client_secret)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")

gold_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/gold"

print(f"Starting MRR Forecast Inference for {target_month}...")

# COMMAND ----------

# ==========================================
# 2. LOAD GOLD DATA & ZENSHORI (Preprocessing)
# ==========================================
df_mrr = spark.read.format("delta").load(f"{gold_base}/fact_mrr_summary")

df_mrr_dates = df_mrr.withColumn("date_str", concat_ws("-", col("year"), lpad(col("month"), 2, "0"), lit("01"))) \
    .withColumn("forecast_date", to_date("date_str")) \
    .withColumn("total_mrr", col("total_mrr").cast(DoubleType())) \
    .orderBy("forecast_date")

pdf_mrr = df_mrr_dates.toPandas()

# Shift to recreate the exact 3-month lag features
pdf_mrr['mrr_lag_1'] = pdf_mrr['total_mrr'].shift(1)
pdf_mrr['mrr_lag_2'] = pdf_mrr['total_mrr'].shift(2)
pdf_mrr['mrr_lag_3'] = pdf_mrr['total_mrr'].shift(3)

# Filter for the specific target month passed by Airflow
# We want the features from the month PRIOR to the target_month to predict the target_month
pdf_mrr_target = pdf_mrr[pdf_mrr['forecast_date'] == pd.to_datetime(target_month)]

features = ['mrr_lag_1', 'mrr_lag_2', 'mrr_lag_3', 'active_subscriptions', 'churn_rate_percentage']
X_inference = pdf_mrr_target[features]

# COMMAND ----------

# ==========================================
# 3. SUIRON (Inference)
# ==========================================
# IMPORTANT: Replace YOUR_RUN_ID with the 32-character ID from your MLflow registry
model_uri = "runs:/f22bbce0f0f7442ca9b7505a477c06a1/model"
loaded_model = mlflow.sklearn.load_model(model_uri)

forecast = loaded_model.predict(X_inference)

# COMMAND ----------

# ==========================================
# 4. SAVE PREDICTIONS
# ==========================================
df_forecast = spark.createDataFrame(
    pd.DataFrame({"forecast_date": [pd.to_datetime(target_month)], "forecasted_mrr": forecast})
)

# Overwrite mode for a monthly table
df_forecast.write.format("delta").mode("append").save(f"{gold_base}/fact_mrr_forecasts")

print(f"Kanryou! (Finished!) MRR Forecast for {target_month} complete.")