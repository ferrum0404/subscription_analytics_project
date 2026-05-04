# Databricks notebook source
# Databricks notebook source
import mlflow
import pandas as pd
from pyspark.sql.functions import col, sum as spark_sum, current_date, to_date, lit
from datetime import date

# Calculate "today" dynamically in YYYY-MM-DD format
today_str = date.today().strftime('%Y-%m-%d')

# Initialize the widgets with the dynamic default
dbutils.widgets.text("target_date", today_str)
target_date = dbutils.widgets.get("target_date")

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

print(f"Starting Segmentation Inference for {target_date}...")

# COMMAND ----------

# ==========================================
# 2. LOAD GOLD DATA & ZENSHORI
# ==========================================
df_users = spark.read.format("delta").load(f"{gold_base}/dim_users")
df_usage = spark.read.format("delta").load(f"{gold_base}/fact_daily_usage")

df_lifetime_usage = df_usage.groupBy("user_id").agg(
    spark_sum("total_daily_events").alias("total_lifetime_events")
)

df_matrix = df_users.join(df_lifetime_usage, on="user_id", how="inner")

pdf_matrix = df_matrix.toPandas().fillna(0)

pdf_matrix['signup_date'] = pd.to_datetime(pdf_matrix['signup_date'])
reference_date = pd.to_datetime(target_date) # Use Airflow date
pdf_matrix['account_age_days'] = (reference_date - pdf_matrix['signup_date']).dt.days

features = ['total_lifetime_subscriptions', 'total_lifetime_events', 'account_age_days']
X_inference_raw = pdf_matrix[features]
user_ids = pdf_matrix["user_id"]

# COMMAND ----------

# ==========================================
# 3. SUIRON (Inference)
# ==========================================
# IMPORTANT: Replace YOUR_RUN_ID with the 32-character ID from your MLflow registry
kmeans_uri = "runs:/da98666067ff40f2981ccb601331274f/best_model"
scaler_uri = "runs:/da98666067ff40f2981ccb601331274f/scaler"

loaded_model = mlflow.sklearn.load_model(kmeans_uri)
loaded_scaler = mlflow.sklearn.load_model(scaler_uri)

# Transform data using the loaded scaler
X_scaled = loaded_scaler.transform(X_inference_raw)

# Predict segments
predictions = loaded_model.predict(X_scaled)

# COMMAND ----------

# ==========================================
# 4. SAVE PREDICTIONS
# ==========================================
df_predictions = spark.createDataFrame(
    pd.DataFrame({"user_id": user_ids, "segment_id": predictions})
).withColumn("prediction_date", to_date(lit(target_date)))

# Write to a dimensional table. In a full production setup, this should be a MERGE INTO (upsert)
df_predictions.write.format("delta").mode("overwrite").save(f"{gold_base}/dim_user_segments")

print("Kanryou! (Finished!) Segmentation Inference complete.")