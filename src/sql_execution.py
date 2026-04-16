import os
import pyodbc # type: ignore
from dotenv import load_dotenv # type: ignore

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
# Load environment variables from the .env file on the VM
load_dotenv()

SQL_OUTPUT_DIR = "../data/sql_scripts" # Adjusted for VM relative pathing
SERVER = os.getenv("SQL_SERVER")
DATABASE = os.getenv("SQL_DATABASE")
USERNAME = os.getenv("SQL_USER")
PASSWORD = os.getenv("SQL_PASSWORD")

# Using ODBC Driver 18 (Standard for modern Azure SQL connections)
CONNECTION_STRING = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};DATABASE={DATABASE};UID={USERNAME};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"

def execute_sql_file(file_path: str, cursor: pyodbc.Cursor):
    """Reads and executes a single .sql file containing batched transactions."""
    print(f"Executing: {os.path.basename(file_path)}...")
    
    try:
        with open(file_path, 'r', encoding='utf-8') as file:
            sql_script = file.read()
            
            # Execute the entire script block
            cursor.execute(sql_script)
            print(f"  -> Seikou! [Success!] Execution complete.\n")
            
    except Exception as e:
        print(f"  -> Kiken! [Danger!] Error executing {os.basename(file_path)}: {e}")

def main():
    print("Initiating Azure VM SQL Seeding *Jidouka* [Automation]...")
    
    if not all([SERVER, DATABASE, USERNAME, PASSWORD]):
        print("Error: Missing SQL Database credentials in .env file. Please verify your VM setup.")
        return

    # Execution *Junban* [Order] is critical for Foreign Key integrity
    execution_order = [
        "products_insert.sql",
        "plans_insert.sql",
        "license_keys_insert.sql",
        "license_allocations_insert.sql"
    ]

    try:
        print(f"Connecting to Azure SQL Database at {SERVER}...")
        conn = pyodbc.connect(CONNECTION_STRING)
        conn.autocommit = True # Safe for our scripts since we mapped explicit COMMITs
        cursor = conn.cursor()
        print("Connected successfully.\n")

        for filename in execution_order:
            file_path = os.path.join(SQL_OUTPUT_DIR, filename)
            if os.path.exists(file_path):
                execute_sql_file(file_path, cursor)
            else:
                print(f"Warning: File not found - {file_path}")

    except pyodbc.Error as e:
        print(f"Database Connection Error: {e}")
        print("Ensure the Azure SQL server firewall allows the VM's IP address.")
    finally:
        if 'cursor' in locals():
            cursor.close()
        if 'conn' in locals():
            conn.close()
        print("Connection closed.")

if __name__ == "__main__":
    main()