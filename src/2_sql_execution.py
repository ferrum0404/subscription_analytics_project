import os
import pyodbc # pyright: ignore[reportMissingModuleSource]
from pathlib import Path
from dotenv import load_dotenv # pyright: ignore[reportMissingImports]

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
load_dotenv()

# SQL Config
SQL_OUTPUT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'data', 'sql_scripts'))
SERVER = os.getenv("SQL_SERVER")
DATABASE = os.getenv("SQL_DATABASE")
USERNAME = os.getenv("SQL_USER")
PASSWORD = os.getenv("SQL_PASSWORD")

if all([SERVER, DATABASE, USERNAME, PASSWORD]):
    SQL_CONNECTION_STRING = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
else:
    SQL_CONNECTION_STRING = None

# ==========================================
# SQL EXECUTION FUNCTIONS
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
    print("--- Azure SQL Database Ingestion ---")
    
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

def main():
    print("Initiating SQL Execution Pipeline...")
    try:
        execute_sql_scripts()
        print("\nKanryou! [Finished!] SQL execution pipeline complete.")
    except Exception as e:
        print(f"\nPipeline halted due to critical error: {e}")

if __name__ == "__main__":
    main()