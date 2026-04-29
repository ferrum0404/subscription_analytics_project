# Databricks notebook source
from pyspark.sql.functions import col, trim, lower, when, abs, current_timestamp, to_date, initcap
from pyspark.sql.types import IntegerType, DecimalType, TimestampType
from delta.tables import DeltaTable # Crucial import for MERGE operations

# ==========================================
# 1. SETUP CLOUD PATHS
# ==========================================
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

print("Starting Silver Layer: Incremental Load & Deta Hinshitsu (Data Quality)...")

# COMMAND ----------

# ==========================================
# 2. UPSERT HELPER FUNCTION (DRY Principle)
# ==========================================
def execute_upsert(df_source, target_path, pk_column, partition_cols=None):
    """
    Dynamically executes a MERGE (Upsert) if the table exists, 
    otherwise performs an initial load.
    """
    if DeltaTable.isDeltaTable(spark, target_path):
        target_table = DeltaTable.forPath(spark, target_path)
        
        # Build the dynamic merge condition (e.g., "target.user_id = source.user_id")
        merge_condition = f"target.{pk_column} = source.{pk_column}"
        
        (target_table.alias("target")
            .merge(df_source.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        print(f"  -> MERGE Kanryou: {target_path.split('/')[-1]}")
    else:
        # Initial Load Strategy
        writer = df_source.write.format("delta")
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.save(target_path)
        print(f"  -> Initial Load Kanryou: {target_path.split('/')[-1]}")

# COMMAND ----------

# ==========================================
# 3. UPSERT ENTITIES (SCD Type 1)
# ==========================================

# --- A. Users ---
df_users = spark.read.format("delta").load(f"{bronze_base}/users") \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("country", when(col("country").isNull(), "Unknown").otherwise(col("country"))) \
    .withColumn("acquisition_channel", initcap(trim(col("acquisition_channel")))) \
    .withColumn("signup_date", to_date(col("signup_date"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_users, f"{silver_base}/users", "user_id")

# COMMAND ----------

# --- B. Payments ---
df_payments = spark.read.format("delta").load(f"{bronze_base}/payments") \
    .withColumn("payment_id", col("payment_id").cast(IntegerType())) \
    .withColumn("subscription_id", col("subscription_id").cast(IntegerType())) \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("amount", abs(col("amount")).cast(DecimalType(10, 2))) \
    .withColumn("currency", when(col("currency").isNull(), "USD").otherwise(col("currency"))) \
    .withColumn("payment_date", to_date(col("payment_date"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_payments, f"{silver_base}/payments", "payment_id", ["year", "month"])

# COMMAND ----------

# --- C. Support Tickets ---
df_tickets = spark.read.format("delta").load(f"{bronze_base}/support_tickets") \
    .dropDuplicates(["ticket_id"]) \
    .withColumn("ticket_id", col("ticket_id").cast(IntegerType())) \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("created_date", to_date(col("created_date"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_tickets, f"{silver_base}/support_tickets", "ticket_id")

# COMMAND ----------

# --- D. Dimensional Catalog Data ---
df_products = spark.read.format("delta").load(f"{bronze_base}/products") \
    .withColumn("product_id", col("product_id").cast(IntegerType())) \
    .withColumn("silver_processing_time", current_timestamp())
execute_upsert(df_products, f"{silver_base}/products", "product_id")

df_plans = spark.read.format("delta").load(f"{bronze_base}/subscription_plans") \
    .withColumn("plan_id", col("plan_id").cast(IntegerType())) \
    .withColumn("product_id", col("product_id").cast(IntegerType())) \
    .withColumn("price", col("price").cast(DecimalType(10, 2))) \
    .withColumn("silver_processing_time", current_timestamp())
execute_upsert(df_plans, f"{silver_base}/subscription_plans", "plan_id")

df_keys = spark.read.format("delta").load(f"{bronze_base}/license_keys") \
    .withColumn("license_id", col("license_id").cast(IntegerType())) \
    .withColumn("subscription_id", col("subscription_id").cast(IntegerType())) \
    .withColumn("max_seats", col("max_seats").cast(IntegerType())) \
    .withColumn("silver_processing_time", current_timestamp())
execute_upsert(df_keys, f"{silver_base}/license_keys", "license_id")

df_allocations = spark.read.format("delta").load(f"{bronze_base}/license_allocations") \
    .withColumn("allocation_id", col("allocation_id").cast(IntegerType())) \
    .withColumn("license_id", col("license_id").cast(IntegerType())) \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("activation_date", to_date(col("activation_date"))) \
    .withColumn("deactivation_date", to_date(col("deactivation_date"))) \
    .withColumn("silver_processing_time", current_timestamp())
execute_upsert(df_allocations, f"{silver_base}/license_allocations", "allocation_id")

# COMMAND ----------

# ==========================================
# 4. APPEND ENTITIES (Immutable Logs)
# ==========================================
print("Processing Immutable Logs (Tsuika/Append)...")
# Usage events are logs. They don't change, they only append. 
# We use .mode("append") instead of MERGE to save compute costs.
df_events = spark.read.format("delta").load(f"{bronze_base}/usage_events") \
    .filter(col("event_time") <= current_timestamp()) \
    .withColumn("event_id", col("event_id").cast(IntegerType())) \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("product_id", col("product_id").cast(IntegerType())) \
    .withColumn("event_time", col("event_time").cast(TimestampType())) \
    .withColumn("event_date", to_date(col("event_time"))) \
    .withColumn("silver_processing_time", current_timestamp())

df_events.write.format("delta").partitionBy("event_date").mode("append").save(f"{silver_base}/usage_events")
print("  -> Usage Events Appended.")

# COMMAND ----------

# ==========================================
# 5. SUBSCRIPTIONS (SCD Type 1 / Upsert)
# ==========================================
print("Processing Subscriptions (SCD Type 1 Upsert)...")

df_subs = spark.read.format("delta").load(f"{bronze_base}/subscriptions") \
    .withColumn("subscription_id", col("subscription_id").cast(IntegerType())) \
    .withColumn("user_id", col("user_id").cast(IntegerType())) \
    .withColumn("plan_id", col("plan_id").cast(IntegerType())) \
    .withColumn("start_date", to_date(col("start_date"))) \
    .withColumn("end_date", to_date(col("end_date"))) \
    .withColumn("silver_processing_time", current_timestamp())

execute_upsert(df_subs, f"{silver_base}/subscriptions", "subscription_id", ["year", "month"])

print("\nKanryou! (Finished!) Entire Silver Pipeline Incremental Refactor Complete.")