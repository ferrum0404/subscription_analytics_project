# Databricks notebook source
# Databricks notebook source
from synapse.ml.services import TextSentiment
from pyspark.sql.functions import col, to_date, current_timestamp, when
from delta.tables import DeltaTable
from datetime import date

# ==========================================
# 1. SETUP WIDGETS & PARAMETERS (Bekitousei)
# ==========================================
today_str = date.today().strftime('%Y-%m-%d')
dbutils.widgets.text("run_type", "daily_incremental")
dbutils.widgets.text("target_date", today_str)

target_date = dbutils.widgets.get("target_date")
print(f"Starting Gold Layer: Daily Sentiment Inference for {target_date}")

# ==========================================
# 2. SETUP CLOUD PATHS & AUTHENTICATION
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

# AI Language Authentication
ai_language_key = dbutils.secrets.get(scope="mockproject", key="mockproject-lng-apikey")
ai_language_url = dbutils.secrets.get(scope="mockproject", key="mockproject-lng-endpoint")

# COMMAND ----------

# ==========================================
# 3. UPSERT HELPER
# ==========================================
def execute_gold_upsert(df_updates, target_table_path, merge_key):
    if not DeltaTable.isDeltaTable(spark, target_table_path):
        print(f"Gold table not found at {target_table_path}. Performing initial creation.")
        df_updates.write.format("delta").save(target_table_path)
        return

    print(f"Upserting to Gold: {target_table_path}...")
    target_table = DeltaTable.forPath(spark, target_table_path)
    merge_condition = f"target.{merge_key} = source.{merge_key}"
        
    target_table.alias("target").merge(
        df_updates.alias("source"), merge_condition
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()

# ==========================================
# 4. EXTRACT (Filter strictly for Target Date)
# ==========================================
# We only process tickets created on the target_date to save API costs
df_silver_tickets = spark.read.format("delta").load(f"{silver_base}/support_tickets") \
    .filter(to_date(col("created_date")) == target_date)

# COMMAND ----------

# ==========================================
# 5. DISTRIBUTED INFERENCE & UPSERT
# ==========================================
# Only instantiate the API and run the cluster if we actually have data today
if df_silver_tickets.count() > 0:
    
    # Configure SynapseML with the exact routing fix we implemented earlier
    sentiment_analyzer = (TextSentiment()
        .setTextCol("description")
        .setSubscriptionKey(ai_language_key)
        .setUrl(f"{ai_language_url.rstrip('/')}/text/analytics/v3.1/sentiment") 
        .setOutputCol("sentiment_response")
        .setErrorCol("api_error")
        .setLanguage("en")
    )

    # Distributed Execution
    df_scored = sentiment_analyzer.transform(df_silver_tickets)

    # Apply defense-in-depth error handling
    df_gold_sentiment = df_scored.withColumn(
        "sentiment_label", 
        when(col("api_error").isNotNull(), "HTTP_Error")
        .when(col("sentiment_response.error").isNotNull(), "API_Doc_Error")
        .otherwise(col("sentiment_response.document.sentiment"))
    ).select(
        col("ticket_id"),
        col("user_id"),
        col("category"),
        col("sentiment_label"),
        col("created_date")
    ).withColumn("gold_processing_time", current_timestamp())

    # Execute Delta Lake MERGE
    execute_gold_upsert(df_gold_sentiment, f"{gold_base}/fact_ticket_sentiment", "ticket_id")
    print(f"Kanryou! Processed and upserted sentiment for {target_date}.")
else:
    print(f"No new support tickets found for target_date: {target_date}. Skipping API inference.")