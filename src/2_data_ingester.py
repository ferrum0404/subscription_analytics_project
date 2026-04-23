import os
import pyodbc # pyright: ignore[reportMissingModuleSource]
from pathlib import Path
from azure.storage.filedatalake import DataLakeServiceClient # type: ignore
from dotenv import load_dotenv # pyright: ignore[reportMissingImports]

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
load_dotenv()

# ADLS Config
ADLS_CONNECTION_STRING = os.getenv("ADLS_CONNECTION_STRING")
FILE_SYSTEM_NAME = "staging"
OUTPUT_DIR = "../data/mock_data_export"

# SQL Config (Granular variables as defined in sql_execution.py)
SQL_OUTPUT_DIR = "../data/sql_scripts"
SERVER = os.getenv("SQL_SERVER")
DATABASE = os.getenv("SQL_DATABASE")
USERNAME = os.getenv("SQL_USER")
PASSWORD = os.getenv("SQL_PASSWORD")

if all([SERVER, DATABASE, USERNAME, PASSWORD]):
    SQL_CONNECTION_STRING = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
else:
    SQL_CONNECTION_STRING = None

# ==========================================
# 1. ADLS INGESTION FUNCTIONS
# ==========================================
def get_adls_client() -> DataLakeServiceClient:
    if not ADLS_CONNECTION_STRING:
        raise ValueError("ADLS_CONNECTION_STRING missing. Cannot proceed with ADLS ingestion.")
    try:
        client = DataLakeServiceClient.from_connection_string(ADLS_CONNECTION_STRING)
        print("ADLS2 Client connected successfully.\n")
        return client
    except Exception as e:
        raise ConnectionError(f"ADLS2 connection failed: {e}")

def upload_to_adls(local_path: str, adls_path: str, service_client: DataLakeServiceClient):
    try:
        file_client = service_client.get_file_system_client(FILE_SYSTEM_NAME).get_file_client(adls_path)
        with open(local_path, "rb") as data:
            file_client.upload_data(data, overwrite=True)
        print(f"  -> Uploaded: {adls_path}")
    except Exception as e:
        print(f"  -> Failed ADLS upload for {local_path}: {e}")

def ingest_adls_data():
    print("--- Phase 1: ADLS2 Datalake Ingestion ---")
    client = get_adls_client()
    base_dir = Path(OUTPUT_DIR)
    
    if not base_dir.exists():
        print(f"Warning: Staging directory {OUTPUT_DIR} does not exist. Skipping ADLS upload.")
        return

    # Standard CSV Files
    for file in ["users.csv", "support_tickets.csv"]:
        local_path = base_dir / file
        if local_path.exists():
            upload_to_adls(str(local_path), f"csv_landing/{file}", client)

    # Partitioned CSV Files
    for folder in ["subscriptions_partitioned", "payments_partitioned"]:
        folder_path = base_dir / folder
        if folder_path.exists():
            base_name = folder.replace("_partitioned", "")
            for root, _, files in os.walk(folder_path):
                for file in files:
                    if file.endswith(".csv"):
                        local_file = Path(root) / file
                        relative_path = local_file.relative_to(folder_path)
                        adls_path = f"csv_landing/{base_name}/{relative_path.as_posix()}"
                        upload_to_adls(str(local_file), adls_path, client)

    # Usage Events (JSON)
    json_folder = base_dir / "usage_events"
    if json_folder.exists():
        for root, _, files in os.walk(json_folder):
            for file in files:
                if file.endswith(".json"):
                    local_file = Path(root) / file
                    relative_path = local_file.relative_to(json_folder)
                    adls_path = f"usage_events_landing/{relative_path.as_posix()}"
                    upload_to_adls(str(local_file), adls_path, client)

# ==========================================
# 2. SQL EXECUTION FUNCTIONS
# ==========================================
def execute_sql_file(file_path: Path, cursor: pyodbc.Cursor):
    """Reads and executes a single .sql file containing batched transactions."""
    print(f"Executing: {file_path.name}...")
    
    try:
        with open(file_path, 'r', encoding='utf-8') as file:
            sql_script = file.read()
            
            # Execute the entire script block
            cursor.execute(sql_script)
            print(f"  -> Seikou! [Success!] Execution complete.\n")
            
    except pyodbc.Error as e:
        print(f"  -> Kiken! [Danger!] Database error executing {file_path.name}: {e}")
    except Exception as e:
        print(f"  -> Kiken! [Danger!] File read error for {file_path.name}: {e}")

def execute_sql_scripts():
    print("\n--- Phase 2: Azure SQL Database Ingestion ---")
    
    if not SQL_CONNECTION_STRING:
        print("Error: Missing SQL Database credentials in .env file. Skipping SQL execution.")
        return

    script_dir = Path(SQL_OUTPUT_DIR)
    if not script_dir.exists():
        print(f"Warning: SQL directory {SQL_OUTPUT_DIR} does not exist. Skipping SQL execution.")
        return

    # Execution Junban [Order] is critical for Foreign Key integrity
    execution_order = [
        "products_insert.sql",
        "plans_insert.sql",
        "license_keys_insert.sql",
        "license_allocations_insert.sql"
    ]

    try:
        print(f"Connecting to Azure SQL Database at {SERVER}...")
        # autocommit=True is utilized here because explicit BEGIN TRANSACTION 
        # and COMMIT blocks exist inside your .sql generation logic.
        conn = pyodbc.connect(SQL_CONNECTION_STRING, autocommit=True) 
        cursor = conn.cursor()
        print("Connected successfully.\n")

        for filename in execution_order:
            filepath = script_dir / filename
            if filepath.exists():
                execute_sql_file(filepath, cursor)
            else:
                print(f"Warning: Expected script {filename} not found. Skipping.")
                
    except pyodbc.Error as e:
        print(f"SQL Setsuzoku shippai (Connection failed): {e}")
        print("Ensure the Azure SQL server firewall allows the VM's IP address.")
    finally:
        if 'cursor' in locals():
            cursor.close()
        if 'conn' in locals():
            conn.close()
        print("Database connection closed.")

# ==========================================
# 3. MAIN ORCHESTRATION
# ==========================================
def main():
    print("Initiating Unified VM-based Ingestion Pipeline...")
    
    try:
        ingest_adls_data()
        execute_sql_scripts()
        print("\nKanryou! [Finished!] Entire ingestion pipeline executed.")
        
    except Exception as e:
        print(f"\nPipeline halted due to critical error: {e}")

if __name__ == "__main__":
    main()