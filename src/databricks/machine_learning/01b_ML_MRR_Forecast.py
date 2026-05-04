# Databricks notebook source
# Databricks notebook source
import mlflow
import mlflow.sklearn
import pandas as pd
from pyspark.sql.functions import col, concat_ws, to_date, lpad, lit
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error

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

# Load Delta tables
df_mrr = spark.read.format("delta").load(f"{gold_base}/fact_mrr_summary")

# COMMAND ----------

from pyspark.sql.types import DoubleType

# 2. Zenshori: Chronological Indexing & Type Casting
df_mrr_dates = df_mrr.withColumn("date_str", concat_ws("-", col("year"), lpad(col("month"), 2, "0"), lit("01"))) \
    .withColumn("forecast_date", to_date("date_str")) \
    .withColumn("total_mrr", col("total_mrr").cast(DoubleType())) \
    .orderBy("forecast_date")

pdf_mrr = df_mrr_dates.toPandas()

# 3. Feature Engineering: Lagged Variables
# Shift the total_mrr to create historical predictors
pdf_mrr['mrr_lag_1'] = pdf_mrr['total_mrr'].shift(1)
pdf_mrr['mrr_lag_2'] = pdf_mrr['total_mrr'].shift(2)
pdf_mrr['mrr_lag_3'] = pdf_mrr['total_mrr'].shift(3)

# Drop the rows with NaN values created by the shift operation
pdf_mrr = pdf_mrr.dropna()

# COMMAND ----------

# 4. Chronological Train/Test Split
# Never use train_test_split(random_state=...) for time series!
split_index = int(len(pdf_mrr) * 0.8)
train_data = pdf_mrr.iloc[:split_index]
test_data = pdf_mrr.iloc[split_index:]

features = ['mrr_lag_1', 'mrr_lag_2', 'mrr_lag_3', 'active_subscriptions', 'churn_rate_percentage']
X_train = train_data[features]
y_train = train_data['total_mrr']
X_test = test_data[features]
y_test = test_data['total_mrr']

# COMMAND ----------

# ==========================================
# Kakunin: Matrix Shape Verification
# ==========================================
total_raw_months = len(df_mrr_dates.toPandas())
total_actionable_months = len(pdf_mrr) # After dropna()

print(f"Raw historical months: {total_raw_months}")
print(f"Actionable months after 3-month lag: {total_actionable_months}")
print("-" * 30)
print(f"Training set shape: {X_train.shape[0]} months")
print(f"Testing set shape: {X_test.shape[0]} months")

# COMMAND ----------

# 5. Gakushu: MLflow Training
with mlflow.start_run(run_name="mrr_forecast_baseline"):
    model = RandomForestRegressor(n_estimators=100, random_state=42)
    model.fit(X_train, y_train)
    
    preds = model.predict(X_test)
    mae = mean_absolute_error(y_test, preds)
    rmse = mean_squared_error(y_test, preds, squared=False)
    
    mlflow.log_metric("mae", mae)
    mlflow.log_metric("rmse", rmse)
    mlflow.sklearn.log_model(model, "model")
    
    print(f"Kanryou! Baseline MAE: {mae:.2f} | RMSE: {rmse:.2f}")