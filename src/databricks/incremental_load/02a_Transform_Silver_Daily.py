# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, when, abs, current_timestamp, to_date, initcap
from pyspark.sql.types import IntegerType, DecimalType, TimestampType
from delta.tables import DeltaTable
from datetime import date

# Calculate "today" dynamically in YYYY-MM-DD format
today_str = date.today().strftime('%Y-%m-%d')

# Initialize the widgets with the dynamic default
dbutils.widgets.text("run_type", "daily_incremental")
dbutils.widgets.text("target_date", today_str)

target_date = dbutils.widgets.get("target_date")
run_type = dbutils.widgets.get("run_type")

print(f"Starting Silver Layer: Daily Incremental Load for {target_date}")

# 2. Authentication & Paths
storage_account = "stsaasdatalake"
client_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-clientID")
tenant_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-tenantID")
client_secret = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-secretValue")

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net", client_id)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net", client_secret)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")

bronze_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/bronze"
silver_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/silver"

# COMMAND ----------

# We reuse your excellent execute_upsert function
def execute_upsert(df_updates, target_table_path, merge_key, partition_cols=None):
    if not DeltaTable.isDeltaTable(spark, target_table_path):
        print(f"Target table not found at {target_table_path}. Performing initial creation.")
        if partition_cols:
            df_updates.write.format("delta").partitionBy(*partition_cols).save(target_table_path)
        else:
            df_updates.write.format("delta").save(target_table_path)
        return

    print(f"Upserting (MERGE INTO) data to {target_table_path}...")
    target_table = DeltaTable.forPath(spark, target_table_path)
    
    # Dynamically build the merge condition (e.g., "target.user_id = source.user_id")
    merge_condition = f"target.{merge_key} = source.{merge_key}"
    
    target_table.alias("target").merge(
        df_updates.alias("source"),
        merge_condition
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc
print("Processing Dimensional Data...")

# Users: Filter Bronze for only users who signed up on the target_date
df_users = spark.read.format("delta").load(f"{bronze_base}/users") \
    .filter(to_date(col("signup_date")) == target_date) \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("country", when(col("country").isNull(), "Unknown").otherwise(trim(col("country")))) \
    .withColumn("acquisition_channel", initcap(trim(col("acquisition_channel")))) \
    .withColumn("signup_date", to_date(col("signup_date"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_users, f"{silver_base}/users", "user_id")

# Reference Tables (Products, Plans, Keys) 
# These are now daily snapshots in Bronze. We MUST filter for today's snapshot!
ref_tables = [("products", "product_id"), ("subscription_plans", "plan_id"), ("license_keys", "license_id")]

# 1. Define window to partition by Primary Key and order by latest ingestion
for table, pk in ref_tables:
    window_spec = Window.partitionBy(pk).orderBy(desc("ingestion_timestamp"))

    df_ref = spark.read.format("delta").load(f"{bronze_base}/{table}") \
        .filter(to_date(col("ingestion_timestamp")) == target_date) \
        .withColumn(pk, col(pk).cast(IntegerType())) \
        .withColumn("row_num", row_number().over(window_spec)) \
        .filter(col("row_num") == 1) \
        .drop("row_num") \
        .withColumn("silver_processing_time", current_timestamp())
        
    execute_upsert(df_ref, f"{silver_base}/{table}", pk)

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc

print("Processing Transactional Data...")

# Subscriptions: Filter for state changes on target_date
# 1. Load and Filter
df_raw = spark.read.format("delta").load(f"{bronze_base}/subscriptions") \
    .filter((to_date(col("start_date")) == target_date) | (to_date(col("end_date")) == target_date))

# 2. Deduplicate using Window function
# Assuming 'ingestion_timestamp' exists in Bronze to identify the latest record
window_spec = Window.partitionBy("subscription_id").orderBy(desc("silver_processing_time"))

df_deduped = df_raw \
    .withColumn("subscription_id", col("subscription_id").cast(IntegerType())) \
    .withColumn("silver_processing_time", current_timestamp()) \
    .withColumn("rn", row_number().over(window_spec)) \
    .filter(col("rn") == 1) \
    .drop("rn")

# 3. Execute Upsert
execute_upsert(df_deduped, f"{silver_base}/subscriptions", "subscription_id", ["year", "month"])

# Payments: Filter for payments processed on target_date
df_payments = spark.read.format("delta").load(f"{bronze_base}/payments") \
    .filter(to_date(col("payment_date")) == target_date) \
    .withColumn("payment_id", col("payment_id").cast(IntegerType())) \
    .withColumn("subscription_id", col("subscription_id").cast(IntegerType())) \
    .withColumn("amount", abs(col("amount").cast(DecimalType(10, 2)))) \
    .withColumn("currency", when(col("currency").isNull(), "USD").otherwise(col("currency"))) \
    .withColumn("payment_date", to_date(col("payment_date"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_payments, f"{silver_base}/payments", "payment_id", ["year", "month"])

# Support Tickets
df_tickets = spark.read.format("delta").load(f"{bronze_base}/support_tickets") \
    .filter(to_date(col("created_date")) == target_date) \
    .dropDuplicates(["ticket_id"]) \
    .withColumn("ticket_id", col("ticket_id").cast(IntegerType())) \
    .withColumn("created_date", to_date(col("created_date"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_tickets, f"{silver_base}/support_tickets", "ticket_id")

print("\nKanryou! (Finished!) Silver Layer Incremental Pipeline Complete.")

# COMMAND ----------

from pyspark.sql.types import TimestampType, LongType
# ==========================================
# MISSING TRANSACTIONAL & TELEMETRY DATA
# ==========================================

print("Processing License Allocations...")

# 1. Define the window to isolate the latest ingestion
window_spec = Window.partitionBy("allocation_id").orderBy(desc("ingestion_timestamp"))

# 2. Extract, format, and deduplicate
df_allocs = spark.read.format("delta").load(f"{bronze_base}/license_allocations") \
    .filter(to_date(col("ingestion_timestamp")) == target_date) \
    .filter((to_date(col("activation_date")) == target_date) | (to_date(col("deactivation_date")) == target_date)) \
    .withColumn("allocation_id", col("allocation_id").cast(IntegerType())) \
    .withColumn("license_id", col("license_id").cast(IntegerType())) \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("row_num", row_number().over(window_spec)) \
    .filter(col("row_num") == 1) \
    .drop("row_num") \
    .withColumn("silver_processing_time", current_timestamp())

# 3. Execute safe upsert
execute_upsert(df_allocs, f"{silver_base}/license_allocations", "allocation_id")


print("Processing Streaming Telemetry (Usage Events)...")

# 2. Usage Events (Handling massive telemetry data & Anomaly Filtering)
df_usage = spark.read.format("delta").load(f"{bronze_base}/usage_events") \
    .filter(to_date(col("ingestion_timestamp")) == target_date) \
    .withColumn("event_time", col("event_time").cast(TimestampType())) \
    .filter(col("event_time") <= current_timestamp()) \
    .dropDuplicates(["event_id"]) \
    .withColumn("event_id", col("event_id").cast(LongType())) \
    .withColumn("event_date", to_date(col("event_time"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_usage, f"{silver_base}/usage_events", "event_id", ["event_date"])

print("\nKanryou! (Finished!) Silver Layer Incremental Pipeline is now COMPLETE.")