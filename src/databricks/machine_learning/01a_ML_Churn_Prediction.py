# Databricks notebook source
# Databricks notebook source
import mlflow
import mlflow.sklearn
import pandas as pd
from pyspark.sql import Window
from pyspark.sql.functions import col, sum, max, when, lit, row_number
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, f1_score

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
silver_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/silver"

# Load Delta tables
df_usage = spark.read.format("delta").load(f"{gold_base}/fact_daily_usage")
df_users = spark.read.format("delta").load(f"{gold_base}/dim_users")
df_subs = spark.read.format("delta").load(f"{silver_base}/subscriptions")

# COMMAND ----------

# Extract Target Label
window_latest_sub = Window.partitionBy("user_id").orderBy(col("start_date").desc())
df_labels = df_subs.withColumn("row_num", row_number().over(window_latest_sub)) \
    .filter(col("row_num") == 1) \
    .withColumn("is_churned", when(col("status") == "cancelled", 1).otherwise(0)) \
    .select("user_id", "is_churned")

# COMMAND ----------

# Zenshori: 14-Day Decay Ratio Engineering
window_14d = Window.partitionBy("user_id").orderBy("usage_date").rowsBetween(-13, 0)
window_prior_14d = Window.partitionBy("user_id").orderBy("usage_date").rowsBetween(-27, -14)

df_features = df_usage.withColumn("usage_last_14d", sum("total_daily_events").over(window_14d)) \
    .withColumn("usage_prior_14d", sum("total_daily_events").over(window_prior_14d)) \
    .withColumn("decay_ratio", col("usage_last_14d") / (col("usage_prior_14d") + 1))

window_latest_usage = Window.partitionBy("user_id").orderBy(col("usage_date").desc())
df_latest_features = df_features.withColumn("row_num", row_number().over(window_latest_usage)) \
    .filter(col("row_num") == 1) \
    .select("user_id", "usage_last_14d", "usage_prior_14d", "decay_ratio")

# COMMAND ----------

# Matrix Assembly & One-Hot Encoding
df_matrix = df_users.join(df_latest_features, on="user_id", how="inner") \
    .join(df_labels, on="user_id", how="inner")

pdf_matrix = df_matrix.toPandas().fillna(0)
pdf_matrix = pd.get_dummies(pdf_matrix, columns=['country', 'acquisition_channel'], drop_first=True)
pdf_matrix['signup_date'] = pd.to_datetime(pdf_matrix['signup_date'])
reference_date = pd.to_datetime('today')
pdf_matrix['account_age_days'] = (reference_date - pdf_matrix['signup_date']).dt.days

# Define strict drop list for ML compatibility
columns_to_drop = [
    "user_id", 
    "is_churned", 
    "signup_date",             # Replaced by account_age_days
    "ingestion_timestamp",     # Silver layer metadata
    "silver_processing_time",  # Silver layer metadata
    "source_system"            # Silver layer metadata (string)
]

# Assemble final tensors
X = pdf_matrix.drop(columns=columns_to_drop, errors='ignore')
y = pdf_matrix["is_churned"]

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

# COMMAND ----------

# Gakushu: Model Training with MLflow
with mlflow.start_run(run_name="churn_rf_baseline"):
    model = RandomForestClassifier(n_estimators=100, random_state=42)
    model.fit(X_train, y_train)
    
    preds = model.predict(X_test)
    acc = accuracy_score(y_test, preds)
    f1 = f1_score(y_test, preds)
    
    mlflow.log_metric("accuracy", acc)
    mlflow.log_metric("f1_score", f1)
    mlflow.sklearn.log_model(model, "model")
    
    print(f"Kanryou! (Finished!) Baseline Accuracy: {acc:.4f} | F1-Score: {f1:.4f}")