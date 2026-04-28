import os
import sys
import pyodbc
import argparse
import time
from pathlib import Path
from azure.storage.filedatalake import DataLakeServiceClient
from dotenv import load_dotenv

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
load_dotenv()

# ADLS Config
ADLS_CONNECTION_STRING = os.getenv("ADLS_CONNECTION_STRING")
FILE_SYSTEM_NAME = "staging"
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DAILY_EXPORT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, '..', 'data', 'daily_export'))

# Database Config
SERVER = os.getenv("SQL_SERVER")
SOURCE_DB = os.getenv("SQL_DATABASE") # MockProject_db
TARGET_DB = "staging_db"
USERNAME = os.getenv("SQL_USER")
PASSWORD = os.getenv("SQL_PASSWORD")

SOURCE_CONN_STR = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};DATABASE={SOURCE_DB};UID={USERNAME};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=no;"
TARGET_CONN_STR = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};DATABASE={TARGET_DB};UID={USERNAME};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=no;"

# Reference Tables to sync from Source to Staging
DB_TABLES = ["products", "subscription_plans", "license_keys", "license_allocations"]

# ==========================================
# 1. ADLS UPLOAD LOGIC
# ==========================================
def get_adls_client() -> DataLakeServiceClient:
    if not ADLS_CONNECTION_STRING:
        raise ValueError("ADLS_CONNECTION_STRING missing. Cannot proceed with ADLS ingestion.")
    return DataLakeServiceClient.from_connection_string(ADLS_CONNECTION_STRING)

def upload_to_adls(local_path: str, adls_path: str, service_client: DataLakeServiceClient):
    try:
        file_client = service_client.get_file_system_client(FILE_SYSTEM_NAME).get_file_client(adls_path)
        with open(local_path, "rb") as data:
            file_client.upload_data(data, overwrite=True)
        print(f"  -> Uploaded: {adls_path}")
    except Exception as e:
        print(f"  -> Failed ADLS upload for {local_path}: {e}")

def ingest_daily_adls(target_date: str):
    print(f"\n--- Phase 1: ADLS2 Datalake Ingestion ({target_date}) ---")
    client = get_adls_client()
    base_dir = Path(DAILY_EXPORT_DIR)
    
    if not base_dir.exists():
        print(f"Warning: Daily export directory {DAILY_EXPORT_DIR} does not exist. Skipping ADLS upload.")
        return

    # 1. Upload Standard CSV Files (Users, Tickets)
    # The generator safely skips making these files if empty, so we must check if they exist
    for file_prefix in ["users", "support_tickets"]:
        filename = f"{file_prefix}_{target_date}.csv"
        local_path = base_dir / filename
        if local_path.exists():
            upload_to_adls(str(local_path), f"csv_landing/{filename}", client)
        else:
            print(f"  -> No data found for {filename} today. Skipping.")

    # 2. Upload Partitioned CSV Files (Subscriptions, Payments)
    for folder in ["subscriptions_partitioned", "payments_partitioned"]:
        folder_path = base_dir / folder
        if folder_path.exists():
            base_name = folder.replace("_partitioned", "")
            for root, _, files in os.walk(folder_path):
                for file in files:
                    # ONLY upload files that strictly match the target_date
                    if target_date in file and file.endswith(".csv"):
                        local_file = Path(root) / file
                        relative_path = local_file.relative_to(folder_path)
                        adls_path = f"csv_landing/{base_name}/{relative_path.as_posix()}"
                        upload_to_adls(str(local_file), adls_path, client)

# ==========================================
# 2. DATABASE SYNC LOGIC
# ==========================================
def establish_resilient_connection(conn_str, db_name, max_retries=3, delay_seconds=10):
    if "Timeout=" not in conn_str: 
        conn_str += "Timeout=60;"
    
    attempt = 1
    while attempt <= max_retries:
        try:
            return pyodbc.connect(conn_str)
        except pyodbc.OperationalError as e:
            if attempt < max_retries:
                print(f"Database unavailable. Retrying in {delay_seconds}s... ({attempt}/{max_retries})")
                time.sleep(delay_seconds)
                attempt += 1
            else:
                raise e

def load_table(source_cursor, target_cursor, table_name):
    print(f"  -> Syncing table: {table_name}")
    
    # 1. Clear staging table
    target_cursor.execute(f"DELETE FROM {table_name}")
    
    # 2. Extract from source
    source_cursor.execute(f"SELECT * FROM {table_name}")
    rows = source_cursor.fetchall()
    
    if not rows: 
        print(f"     No records found in {table_name}.")
        return

    # 3. Load to staging using PyODBC fast_executemany
    placeholders = ",".join(["?"] * len(source_cursor.description))
    insert_query = f"INSERT INTO {table_name} VALUES ({placeholders})"
    
    target_cursor.fast_executemany = True
    target_cursor.executemany(insert_query, [tuple(row) for row in rows])
    print(f"     Migrated {len(rows)} records.")

def ingest_daily_database():
    print("\n--- Phase 2: Source to Staging DB Sync ---")
    try:
        source_conn = establish_resilient_connection(SOURCE_CONN_STR, SOURCE_DB)
        target_conn = establish_resilient_connection(TARGET_CONN_STR, TARGET_DB)
        
        with source_conn, target_conn:
            source_cursor = source_conn.cursor()
            target_cursor = target_conn.cursor()
            
            # Delete children first to respect foreign keys
            for table in reversed(DB_TABLES): 
                target_cursor.execute(f"DELETE FROM {table}")
                
            # Insert parents first
            for table in DB_TABLES: 
                load_table(source_cursor, target_cursor, table)
            
            target_conn.commit()
            print("  -> Database sync complete.")
            
    except Exception as e:
        print(f"Fatal Anomaly during DB sync: {e}")
        if 'target_conn' in locals(): 
            target_conn.rollback()
        raise e

# ==========================================
# MAIN PIPELINE
# ==========================================
def main():
    parser = argparse.ArgumentParser(description="Upload daily incremental data to Azure.")
    parser.add_argument('--date', type=str, required=True, help='Target date (YYYY-MM-DD)')
    args = parser.parse_args()
    
    print(f"Hajimemashou! Running Daily Ingestion for: {args.date}")
    
    try:
        ingest_daily_adls(args.date)
        ingest_daily_database()
        print("\nKanryou! [Finished!] Daily ingestion pipeline executed successfully.")
    except Exception as e:
        print(f"\nPipeline halted due to critical error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()