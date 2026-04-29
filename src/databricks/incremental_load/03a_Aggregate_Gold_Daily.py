# Databricks notebook source
import pyspark
from delta.tables import DeltaTable
from pyspark.sql.functions import col, sum, count, when, round, year, month, to_date, lit, countDistinct, current_timestamp
from datetime import date

# Calculate "today" dynamically in YYYY-MM-DD format
today_str = date.today().strftime('%Y-%m-%d')

# Initialize the widgets with the dynamic default
dbutils.widgets.text("run_type", "daily_incremental")
dbutils.widgets.text("target_date", today_str)

target_date = dbutils.widgets.get("target_date")
run_type = dbutils.widgets.get("run_type")

print(f"Starting Gold Layer: Daily Incremental Aggregation for {target_date}")

# 2. Authentication (Key Vault)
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
gold_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/gold"

# COMMAND ----------

def execute_gold_upsert(df_updates, target_table_path, merge_key, partition_cols=None):
    if not DeltaTable.isDeltaTable(spark, target_table_path):
        print(f"Gold table not found at {target_table_path}. Performing initial creation.")
        if partition_cols:
            df_updates.write.format("delta").partitionBy(*partition_cols).save(target_table_path)
        else:
            df_updates.write.format("delta").save(target_table_path)
        return

    print(f"Upserting to Gold: {target_table_path}...")
    target_table = DeltaTable.forPath(spark, target_table_path)
    
    # Advanced logic: If we merge on multiple keys (like user_id AND usage_date)
    if isinstance(merge_key, list):
        merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in merge_key])
    else:
        merge_condition = f"target.{merge_key} = source.{merge_key}"
        
    target_table.alias("target").merge(
        df_updates.alias("source"),
        merge_condition
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()

# COMMAND ----------

print("--- Phase 1: Incremental Updates (Sashibun Koushin) ---")

df_subs_daily = spark.read.format("delta").load(f"{silver_base}/subscriptions")
df_users_all = spark.read.format("delta").load(f"{silver_base}/users")

# 1. Find users who SIGNED UP today
new_user_ids = df_users_all.filter(to_date(col("silver_processing_time")) == target_date).select("user_id")

# 2. Find users who had a SUBSCRIPTION change today
active_user_ids = df_subs_daily.filter(to_date(col("silver_processing_time")) == target_date).select("user_id")

# Combine them to ensure no one is left behind
users_to_update = new_user_ids.union(active_user_ids).distinct()

if users_to_update.count() > 0:
    df_sub_counts = df_subs_daily.join(users_to_update, "user_id").groupBy("user_id") \
        .agg(count("subscription_id").alias("total_lifetime_subscriptions"))
    
    df_dim_users_daily = df_users_all.join(users_to_update, "user_id").join(df_sub_counts, "user_id", "left") \
        .fillna({"total_lifetime_subscriptions": 0}) \
        .withColumn("gold_processing_time", current_timestamp())
        
    execute_gold_upsert(df_dim_users_daily, f"{gold_base}/dim_users", "user_id")
else:
    print("No user dimensions to update today.")

# 2. Update Daily Support Tickets
df_tickets_daily = spark.read.format("delta").load(f"{silver_base}/support_tickets") \
    .filter(to_date(col("created_date")) == target_date) \
    .withColumn("gold_processing_time", current_timestamp())

if df_tickets_daily.count() > 0:
    execute_gold_upsert(df_tickets_daily, f"{gold_base}/fact_support_tickets", "ticket_id")

# COMMAND ----------

print("--- Phase 2: Daily Usage Aggregation ---")
usage_path = f"{silver_base}/usage_events"

if DeltaTable.isDeltaTable(spark, usage_path):
    df_usage_silver = spark.read.format("delta").load(usage_path)
    
    df_daily_usage = df_usage_silver.filter(to_date(col("event_time")) == target_date) \
        .groupBy("user_id", to_date("event_time").alias("usage_date")) \
        .agg(
            count("event_id").alias("total_daily_events"),
            sum(when(col("event_type") == "Login", 1).otherwise(0)).alias("logins"),
            sum(when(col("event_type") == "content_view", 1).otherwise(0)).alias("content_views"),
            sum(when(col("event_type") == "feature_used", 1).otherwise(0)).alias("features_used")
        ).withColumn("gold_processing_time", current_timestamp())

    if df_daily_usage.count() > 0:
        execute_gold_upsert(df_daily_usage, f"{gold_base}/fact_daily_usage", ["user_id", "usage_date"], ["usage_date"])
else:
    print(f"Bypass: Streaming table {usage_path} not yet established. Skipping daily usage aggregation.")

# COMMAND ----------

from pyspark.sql.functions import year, month

print("--- Phase 3: Aggregated Metrics (Zenken-ikou) ---")

df_subs = spark.read.format("delta").load(f"{silver_base}/subscriptions")
df_plans = spark.read.format("delta").load(f"{silver_base}/subscription_plans")

# Parse target date for reporting
target_year = int(target_date.split("-")[0])
target_month = int(target_date.split("-")[1])

# 1. MRR & CHURN SUMMARY
# A) Calculate MRR from currently active subscriptions
df_active_subs = df_subs.filter(col("status") == "active")
df_mrr = df_active_subs.join(df_plans, "plan_id") \
    .withColumn("mrr_contribution", 
                when(col("billing_cycle") == "Annual", col("price") / 12)
                .otherwise(col("price"))) \
    .agg(
        sum("mrr_contribution").alias("total_mrr"),
        count("subscription_id").alias("active_subscriptions")
    )

# B) Calculate Churned Subscriptions exactly for the target month
df_churned = df_subs.filter((col("status") == "cancelled") & 
                            (year("end_date") == target_year) & 
                            (month("end_date") == target_month)) \
    .agg(count("subscription_id").alias("churned_subscriptions"))

# C) Combine metrics, calculate Churn Rate %, and assign original temporal columns
df_mrr_summary = df_mrr.crossJoin(df_churned) \
    .withColumn("total_mrr", round(col("total_mrr"), 2)) \
    .withColumn("churn_rate_percentage", 
                when((col("active_subscriptions") + col("churned_subscriptions")) > 0, 
                     round((col("churned_subscriptions") / (col("active_subscriptions") + col("churned_subscriptions"))) * 100, 2))
                .otherwise(0.0)) \
    .withColumn("year", lit(target_year)) \
    .withColumn("month", lit(target_month)) \
    .withColumn("gold_processing_time", current_timestamp())

# Upsert using the original column names matching your physical Delta table
execute_gold_upsert(df_mrr_summary, f"{gold_base}/fact_mrr_summary", ["year", "month"], ["year"])
print("  -> Upserted fact_mrr_summary")

# ... [Keep your License Utilization logic exactly as it was below this] ...

# COMMAND ----------

print("--- Phase 4: Delta Lake Optimizations ---")

# Apply Z-Ordering to ensure PowerBI and Machine Learning queries remain lightning fast
spark.sql(f"OPTIMIZE delta.`{gold_base}/fact_daily_usage` ZORDER BY (user_id, usage_date)")
spark.sql(f"OPTIMIZE delta.`{gold_base}/dim_users` ZORDER BY (acquisition_channel, country)")

print("\nKanryou! (Finished!) Gold Layer Daily Pipeline Complete.")