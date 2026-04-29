# Databricks notebook source
from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.types import StructType
from datetime import date

# Calculate "today" dynamically in YYYY-MM-DD format
today_str = date.today().strftime('%Y-%m-%d')

# Initialize the widgets with the dynamic default
dbutils.widgets.text("run_type", "daily_incremental")
dbutils.widgets.text("target_date", today_str)

target_date = dbutils.widgets.get("target_date")
run_type = dbutils.widgets.get("run_type")

print(f"Hajimemashou! Running Bronze Ingestion for date: {target_date} (Type: {run_type})")

# 2. Authentication (Using your exact Key Vault setup)
storage_account = "stsaasdatalake"
client_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-clientID")
tenant_id = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-tenantID")
client_secret = dbutils.secrets.get(scope="mockproject", key="entra-mockproject-databricks-secretValue")

spark.conf.set(f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net", "OAuth")
spark.conf.set(f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net", "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider")
spark.conf.set(f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net", client_id)
spark.conf.set(f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net", client_secret)
spark.conf.set(f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net", f"https://login.microsoftonline.com/{tenant_id}/oauth2/token")

print("Authentication configured securely.")

# COMMAND ----------

# 3. Path Configuration
staging_base = f"abfss://staging@{storage_account}.dfs.core.windows.net/csv_landing"
bronze_base = f"abfss://lakehouse@{storage_account}.dfs.core.windows.net/bronze"

# Helper function to gracefully handle days with no data
def path_exists(path):
    try:
        dbutils.fs.ls(path)
        return True
    except Exception as e:
        if "java.io.FileNotFoundException" in str(e):
            return False
        raise e

# COMMAND ----------

def ingest_standard_csv(file_prefix, target_name):
    file_path = f"{staging_base}/{file_prefix}_{target_date}.csv"
    
    if path_exists(file_path):
        print(f"Ingesting {file_path}...")
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(file_path)
        
        # Enrich
        df = df.withColumn("ingestion_timestamp", current_timestamp()) \
               .withColumn("source_system", lit("daily_batch_adls"))
               
        # Write (APPEND MODE)
        df.write.format("delta").mode("append").save(f"{bronze_base}/{target_name}")
        print(f"  -> Successfully appended to Bronze: {target_name}")
    else:
        print(f"No daily file found at {file_path}. Skipping {target_name}.")

ingest_standard_csv("users", "users")
ingest_standard_csv("support_tickets", "support_tickets")

# COMMAND ----------

def ingest_partitioned_csv(folder_name, target_name):
    # Parse target_date to match your local partition structure
    year, month, _ = target_date.split("-")
    file_path = f"{staging_base}/{folder_name}/year={year}/month={month.zfill(2)}/data_{target_date}.csv"
    
    if path_exists(file_path):
        print(f"Ingesting {file_path}...")
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(file_path)
        
        # Enrich (adding partition columns back)
        df = df.withColumn("year", lit(int(year))) \
               .withColumn("month", lit(int(month))) \
               .withColumn("ingestion_timestamp", current_timestamp()) \
               .withColumn("source_system", lit("daily_batch_adls"))
               
        # Write (APPEND MODE)
        df.write.format("delta").mode("append").save(f"{bronze_base}/{target_name}")
        print(f"  -> Successfully appended to Bronze: {target_name}")
    else:
        print(f"No daily file found at {file_path}. Skipping {target_name}.")

ingest_partitioned_csv("subscriptions", "subscriptions")
ingest_partitioned_csv("payments", "payments")

# COMMAND ----------

# JDBC Configuration
jdbc_hostname = "sql-mockproject-server.database.windows.net"
jdbc_port = 1433
jdbc_database = "staging_db"
jdbc_username = "huyndn3"
jdbc_password = dbutils.secrets.get(scope="mockproject", key="sql-db-password")
jdbc_url = f"jdbc:sqlserver://{jdbc_hostname}:{jdbc_port};database={jdbc_database}"

def ingest_sql_table(table_name, target_name):
    print(f"Extracting {table_name} from staging_db...")
    df = spark.read.format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", f"dbo.{table_name}") \
        .option("user", jdbc_username) \
        .option("password", jdbc_password) \
        .load()
        
    df = df.withColumn("ingestion_timestamp", current_timestamp()) \
           .withColumn("source_system", lit("azure_sql_db_daily_snapshot"))
           
    # Architectural Correction: Bronze must be append-only to preserve history
    df.write.format("delta").mode("append").save(f"{bronze_base}/{target_name}")
    print(f"  -> {target_name} snapshot successfully appended to Bronze.")

sql_tables = ["products", "subscription_plans", "license_keys", "license_allocations"]
for table in sql_tables:
    ingest_sql_table(table, table)

print("\nKanryou! (Finished!) Daily Bronze Ingestion Complete.")