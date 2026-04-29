# Databricks notebook source
import pyspark
from delta import *
from pyspark.sql.functions import (
    col, sum, count, when, round, year, month, 
    to_date, lit, countDistinct
)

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

silver_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/silver"
gold_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/gold"

print("Starting Gold Layer: Dimensional Modeling & Aggregation...")

# COMMAND ----------

# ==========================================
# 2. LOAD SILVER DATA
# ==========================================
df_users = spark.read.format("delta").load(f"{silver_base}/users")
df_subs = spark.read.format("delta").load(f"{silver_base}/subscriptions")
df_plans = spark.read.format("delta").load(f"{silver_base}/subscription_plans")
df_keys = spark.read.format("delta").load(f"{silver_base}/license_keys")
df_allocations = spark.read.format("delta").load(f"{silver_base}/license_allocations")
df_tickets = spark.read.format("delta").load(f"{silver_base}/support_tickets")
df_events = spark.read.format("delta").load(f"{silver_base}/usage_events")

# COMMAND ----------

# ==========================================
# 3. DIMENSION TABLES (Jigen)
# ==========================================
print("Building dim_users...")
# Calculate lifetime subscriptions per user
df_latest_subs = df_subs.groupBy("user_id").agg(
    count("subscription_id").alias("total_lifetime_subscriptions")
)

dim_users = df_users.join(df_latest_subs, on="user_id", how="left") \
    .fillna({"total_lifetime_subscriptions": 0})

dim_users.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(f"{gold_base}/dim_users")

# COMMAND ----------

# ==========================================
# 4. FACT TABLES (Jijitsu)
# ==========================================
print("Building fact_mrr_summary...")
df_subs_enriched = df_subs.join(df_plans, on="plan_id", how="inner")

df_mrr_calc = df_subs_enriched.withColumn(
    "mrr_contribution",
    when(col("billing_cycle") == "Annual", col("price") / 12)
    .otherwise(col("price"))
)

fact_mrr_summary = df_mrr_calc.groupBy(year("start_date").alias("year"), month("start_date").alias("month")) \
    .agg(
        round(sum(when(col("status") == "active", col("mrr_contribution")).otherwise(0)), 2).alias("total_mrr"),
        count(when(col("status") == "cancelled", True)).alias("churned_subscriptions"),
        count(when(col("status") == "active", True)).alias("active_subscriptions")
    ) \
    .withColumn(
        "churn_rate_percentage", 
        round((col("churned_subscriptions") / (col("active_subscriptions") + col("churned_subscriptions"))) * 100, 2)
    ).fillna({"churn_rate_percentage": 0.0})

fact_mrr_summary.write.format("delta").mode("overwrite").save(f"{gold_base}/fact_mrr_summary")


print("Building fact_license_utilization...")
df_active_allocs = df_allocations.filter(col("status") == "active") \
    .groupBy("license_id").agg(count("allocation_id").alias("allocated_seats"))

fact_license_utilization = df_keys.join(df_active_allocs, on="license_id", how="left") \
    .fillna({"allocated_seats": 0}) \
    .withColumn(
        "utilization_percentage",
        round((col("allocated_seats") / col("max_seats")) * 100, 2)
    )

fact_license_utilization.write.format("delta").mode("overwrite").save(f"{gold_base}/fact_license_utilization")


print("Staging ML-Ready Facts (Support Tickets & Daily Usage)...")
df_tickets.write.format("delta").mode("overwrite").save(f"{gold_base}/fact_support_tickets")

fact_daily_usage = df_events.groupBy(to_date("event_time").alias("usage_date"), "user_id") \
    .agg(count("event_id").alias("total_daily_events"))

fact_daily_usage.write.format("delta").mode("overwrite").save(f"{gold_base}/fact_daily_usage")

# COMMAND ----------

# ==========================================
# 5. PERFORMANCE TUNING (Saitekika)
# ==========================================
print("Applying Delta Lake Optimizations (Z-Ordering)...")

# Optimize the daily usage table based on how the ML model will query it
spark.sql(f"OPTIMIZE delta.`{gold_base}/fact_daily_usage` ZORDER BY (user_id, usage_date)")

# Optimize the dimension table based on how PowerBI will filter it
spark.sql(f"OPTIMIZE delta.`{gold_base}/dim_users` ZORDER BY (acquisition_channel, country)")

print("Kanryou! (Finished!) Gold Layer deployment is complete.")