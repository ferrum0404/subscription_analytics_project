# Databricks notebook source
from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.types import StructType

# ==========================================
# 1. SETUP & AUTHENTICATION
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

staging_base = f"abfss://staging@{storage_account}.dfs.core.windows.net"
bronze_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/bronze"

print("Authentication configured.")

# COMMAND ----------

# ==========================================
# 2. ADLS DATA INGESTION (CSV & JSON)
# ==========================================
print("Starting ADLS Ingestion...")

def ingest_adls_file(source_path, target_name, file_format, is_partitioned=False):
    # Read
    if file_format == "csv":
        df = spark.read.format("csv").option("header", "true").option("inferSchema", "true").load(source_path)
    elif file_format == "json":
        df = spark.read.format("json").option("multiline", "true").load(source_path)
    
    # Enrich
    df = df.withColumn("ingestion_timestamp", current_timestamp()) \
           .withColumn("source_system", lit(f"adls_{file_format}"))
           
    # Write
    writer = df.write.format("delta").mode("overwrite")
    if is_partitioned:
        writer = writer.partitionBy("year", "month")
    writer.save(f"{bronze_base}/{target_name}")
    print(f"  -> {target_name} ingested to Bronze.")

# COMMAND ----------

# Standard CSVs
ingest_adls_file(f"{staging_base}/csv_landing/users.csv", "users", "csv")
ingest_adls_file(f"{staging_base}/csv_landing/support_tickets.csv", "support_tickets", "csv")

# Partitioned CSVs (Spark discovers partitions automatically)
ingest_adls_file(f"{staging_base}/csv_landing/subscriptions", "subscriptions", "csv", is_partitioned=True)
ingest_adls_file(f"{staging_base}/csv_landing/payments", "payments", "csv", is_partitioned=True)

# JSON
ingest_adls_file(f"{staging_base}/usage_events_landing", "usage_events", "json")

# COMMAND ----------

# ==========================================
# 3. AZURE SQL DATA INGESTION (JDBC)
# ==========================================
print("Starting Azure SQL JDBC Ingestion...")

jdbc_username = "huyndn3"
jdbc_password = dbutils.secrets.get(scope="mockproject", key="sql-db-password")
jdbc_url = "jdbc:sqlserver://sql-mockproject-server.database.windows.net:1433;database=staging_db"

def ingest_sql_table(table_name, target_name):
    # Read
    df = spark.read.format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", f"dbo.{table_name}") \
        .option("user", jdbc_username) \
        .option("password", jdbc_password) \
        .load()
        
    # Enrich
    df = df.withColumn("ingestion_timestamp", current_timestamp()) \
           .withColumn("source_system", lit("azure_sql_db"))
           
    # Write
    df.write.format("delta").mode("overwrite").save(f"{bronze_base}/{target_name}")
    print(f"  -> {target_name} ingested to Bronze.")

sql_tables = ["products", "subscription_plans", "license_keys", "license_allocations"]
for table in sql_tables:
    ingest_sql_table(table, table)

print("Kanryou! (Finished!) All data successfully written to Bronze Layer.")