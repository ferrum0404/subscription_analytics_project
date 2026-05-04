# Databricks notebook source
import mlflow
import mlflow.sklearn
import pandas as pd
from pyspark.sql.functions import col, sum as spark_sum
from sklearn.cluster import KMeans
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import silhouette_score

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

# 1. Load Data
df_users = spark.read.format("delta").load(f"{gold_base}/dim_users")
df_usage = spark.read.format("delta").load(f"{gold_base}/fact_daily_usage")

# COMMAND ----------

# 2. Zenshori: Matrix Assembly
# Aggregate lifetime usage per user
df_lifetime_usage = df_usage.groupBy("user_id").agg(
    spark_sum("total_daily_events").alias("total_lifetime_events")
)

df_matrix = df_users.join(df_lifetime_usage, on="user_id", how="inner")

pdf_matrix = df_matrix.toPandas().fillna(0)

# Engineer account age
pdf_matrix['signup_date'] = pd.to_datetime(pdf_matrix['signup_date'])
pdf_matrix['account_age_days'] = (pd.Timestamp.now() - pdf_matrix['signup_date']).dt.days

# Select strictly numerical, continuous features for K-Means
features = ['total_lifetime_subscriptions', 'total_lifetime_events', 'account_age_days']
X = pdf_matrix[features]

# COMMAND ----------

# 3. Zenshori: Standardization
scaler = StandardScaler()
X_scaled = scaler.fit_transform(X)

# COMMAND ----------

# 4. Gakushu: Unsupervised Training Loop with MLflow
best_k = 2
best_score = -1

# Parent run to group the experiments
with mlflow.start_run(run_name="segmentation_kmeans_optimization"):
    
    # Iterate through potential cluster sizes
    for k in range(2, 11):
        with mlflow.start_run(run_name=f"k_{k}", nested=True):
            kmeans = KMeans(n_clusters=k, random_state=42, n_init=10)
            cluster_labels = kmeans.fit_predict(X_scaled)
            
            sil_score = silhouette_score(X_scaled, cluster_labels)
            
            mlflow.log_param("k_clusters", k)
            mlflow.log_metric("silhouette_score", sil_score)
            
            # Track the best performing model
            if sil_score > best_score:
                best_score = sil_score
                best_k = k
                best_model = kmeans
    
    # Log the overall best model and the scaler to the parent run
    mlflow.sklearn.log_model(best_model, "best_model")
    mlflow.sklearn.log_model(scaler, "scaler")
    mlflow.log_param("optimal_k", best_k)
    mlflow.log_metric("best_silhouette_score", best_score)

print(f"Kanryou! (Finished!) Optimal K found: {best_k} | Best Silhouette Score: {best_score:.4f}")