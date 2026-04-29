# Databricks notebook source
# Databricks notebook source
from synapse.ml.services import TextSentiment
from pyspark.sql.functions import col, current_timestamp

print("Starting Gold Layer: Initial Sentiment Analysis Inference...")

# ==========================================
# 1. SETUP CLOUD PATHS & AUTHENTICATION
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

# 1.b AI Language Authentication
ai_language_key = dbutils.secrets.get(scope="mockproject", key="mockproject-lng-apikey")
ai_language_url = dbutils.secrets.get(scope="mockproject", key="mockproject-lng-endpoint")

# COMMAND ----------

# ==========================================
# 2. EXTRACT (Historical Silver Tickets)
# ==========================================
df_silver_tickets = spark.read.format("delta").load(f"{silver_base}/support_tickets")

# ==========================================
# 3. CONFIGURE SYNAPSEML
# ==========================================
sentiment_analyzer = (TextSentiment()
    .setTextCol("description")
    .setSubscriptionKey(ai_language_key)
    # FIX: Explicitly route to the Text Analytics v3.1 endpoint path
    .setUrl(f"{ai_language_url.rstrip('/')}/text/analytics/v3.1/sentiment") 
    .setOutputCol("sentiment_response")
    .setErrorCol("api_error")
    .setLanguage("en")
)

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp, when

# ==========================================
# 4. DISTRIBUTED INFERENCE & CLEANSING
# ==========================================
df_scored = sentiment_analyzer.transform(df_silver_tickets)

# FIX: Evaluate both HTTP errors and Document-level API errors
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

# COMMAND ----------

# ==========================================
# 5. LOAD TO GOLD (Initial Overwrite)
# ==========================================
df_gold_sentiment.write \
    .format("delta") \
    .mode("overwrite") \
    .save(f"{gold_base}/fact_ticket_sentiment")

print("Kanryou! Historical Sentiment Analysis Complete.")