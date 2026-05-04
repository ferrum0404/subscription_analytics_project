# Databricks notebook source
# Databricks notebook source
import mlflow
import pandas as pd
from pyspark.sql import Window
from pyspark.sql.functions import col, sum, when, row_number, current_date, lit, to_date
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

print(f"Starting Churn Inference for {target_date}...")

# Load Delta tables
df_usage = spark.read.format("delta").load(f"{gold_base}/fact_daily_usage")
df_users = spark.read.format("delta").load(f"{gold_base}/dim_users")

# COMMAND ----------

# ==========================================
# 3. ZENSHORI (Preprocessing)
# ==========================================
# Recreate the 14-day decay ratio logic EXACTLY as trained
window_14d = Window.partitionBy("user_id").orderBy("usage_date").rowsBetween(-13, 0)
window_prior_14d = Window.partitionBy("user_id").orderBy("usage_date").rowsBetween(-27, -14)

df_features = df_usage.withColumn("usage_last_14d", sum("total_daily_events").over(window_14d)) \
    .withColumn("usage_prior_14d", sum("total_daily_events").over(window_prior_14d)) \
    .withColumn("decay_ratio", col("usage_last_14d") / (col("usage_prior_14d") + 1))

window_latest_usage = Window.partitionBy("user_id").orderBy(col("usage_date").desc())
df_latest_features = df_features.withColumn("row_num", row_number().over(window_latest_usage)) \
    .filter(col("row_num") == 1) \
    .select("user_id", "usage_last_14d", "usage_prior_14d", "decay_ratio")

df_matrix = df_users.join(df_latest_features, on="user_id", how="inner")

pdf_matrix = df_matrix.toPandas().fillna(0)

# Engineer account age
pdf_matrix['signup_date'] = pd.to_datetime(pdf_matrix['signup_date'])
reference_date = pd.to_datetime(target_date) # Use Airflow date
pdf_matrix['account_age_days'] = (reference_date - pdf_matrix['signup_date']).dt.days

# Categorical Encoding
pdf_matrix = pd.get_dummies(pdf_matrix, columns=['country', 'acquisition_channel'], drop_first=True)

# Define strict drop list matching training phase
columns_to_drop = [
    "user_id", "signup_date", "ingestion_timestamp", "silver_processing_time", "source_system"
]
X_inference = pdf_matrix.drop(columns=columns_to_drop, errors='ignore')
user_ids = pdf_matrix["user_id"]

# COMMAND ----------

# ==========================================
# 4. SUIRON (Inference)
# ==========================================
# IMPORTANT: Replace YOUR_RUN_ID with the 32-character ID from your MLflow registry
model_uri = "runs:/639c5d967ab4409399f754596fedad65/model" 
loaded_model = mlflow.sklearn.load_model(model_uri)

predictions = loaded_model.predict(X_inference)

# COMMAND ----------

# ==========================================
# 5. SAVE PREDICTIONS
# ==========================================
df_predictions = spark.createDataFrame(
    pd.DataFrame({"user_id": user_ids, "churn_prediction": predictions})
).withColumn("prediction_date", to_date(lit(target_date)))

df_predictions.write.format("delta").mode("append").save(f"{gold_base}/fact_churn_predictions")

print("Kanryou! (Finished!) Churn Inference complete.")