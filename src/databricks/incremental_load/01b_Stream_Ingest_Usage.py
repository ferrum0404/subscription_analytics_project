# Databricks notebook source
from pyspark.sql.functions import current_timestamp, lit

print("Initializing Real-Time Streaming Configuration...")

# 1. Authentication (Standard Key Vault Setup)
storage_account = "stsaasdatalake"

client_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-clientID")
tenant_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-tenantID")
client_secret = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-secretValue")

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net", client_id)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net", client_secret)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")

# 2. Define all critical paths
source_path = f"abfss://staging@{storage_account}.dfs.core.windows.net/streaming/usage_events/"
target_table_path = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/bronze/usage_events"

# Crucial streaming state directories
checkpoint_path = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/_checkpoints/usage_events"
schema_path = f"abfss://staging@{storage_account}.dfs.core.windows.net/_schemas/usage_events"

# COMMAND ----------

# ==========================================
# 2. AUTO LOADER INGESTION (Jidou Yomikomi)
# ==========================================
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType
from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.types import LongType

# Adjust the schema to match the inferred state of the existing Delta table
event_schema = StructType([
    StructField("event_id", LongType(), True), 
    StructField("event_time", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("product_id", LongType(), True),
    StructField("user_id", LongType(), True)
])

# Initialize Auto Loader stream
raw_stream_df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.schemaEvolutionMode", "failOnNewColumns") # Enforce strict governance
    .schema(event_schema)
    .load(source_path)
)

# COMMAND ----------

# ==========================================
# 3. BRONZE LAYER APPEND (Cost-Optimized Batch)
# ==========================================

# Enrich the streaming DataFrame
bronze_stream_df = (raw_stream_df
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_system", lit("realtime_telemetry_daemon"))
)

# Start the cost-optimized batch-writing process
streaming_query = (bronze_stream_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True) 
    .queryName("usage_events_bronze_ingestion")
    .start(target_table_path)
)

# Block the notebook execution until the 'availableNow' batch completes.
# This ensures Airflow knows exactly when the job is done.
streaming_query.awaitTermination()

print("Jidou Yomikomi (Auto Loader) batch processing complete. Safe to shut down cluster.")