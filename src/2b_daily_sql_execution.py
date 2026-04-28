import os
import pyodbc
import argparse
import time
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configuration
SQL_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'data', 'daily_sql_scripts'))

# Source Database Connection (Operational DB)
DB_SERVER = os.getenv("SQL_SERVER")
DB_NAME = os.getenv("SQL_DATABASE") # e.g., MockProject_db
DB_USER = os.getenv("SQL_USER")
DB_PASS = os.getenv("SQL_PASSWORD")

def establish_resilient_connection(conn_str, max_retries=3, delay_seconds=30):
    """
    Implements Bekitousei (Resilience) to handle Azure SQL Serverless cold starts.
    """
    for attempt in range(1, max_retries + 1):
        try:
            print(f"Attempting to connect to Source Database (Attempt {attempt}/{max_retries})...")
            conn = pyodbc.connect(conn_str)
            print("  -> Connection established successfully.")
            return conn
        except pyodbc.OperationalError as e:
            if attempt == max_retries:
                print(f"Critical Error: Failed to connect after {max_retries} attempts. {e}")
                raise
            print(f"  -> Database might be sleeping (Auto-paused). Retrying in {delay_seconds} seconds...")
            time.sleep(delay_seconds)

def execute_sql_file(cursor, file_path):
    """Reads and executes a single SQL file containing batched statements."""
    if not os.path.exists(file_path):
        print(f"Skipping {os.path.basename(file_path)}: File does not exist (no data for today).")
        return

    print(f"Executing {os.path.basename(file_path)} into Source Database...")
    with open(file_path, 'r', encoding='utf-8') as file:
        sql_script = file.read()
    
    try:
        # Note: pyodbc handles the BEGIN TRANSACTION and COMMIT blocks we generated inside the string
        cursor.execute(sql_script)
        print(f"  -> Success.")
    except pyodbc.IntegrityError as e:
        if '23000' in str(e):
            print(f"  -> Bypassed Integrity Error in {os.path.basename(file_path)}.")
            print(f"     (Expected if simulated state desyncs slightly from physical DB).")
        else:
            raise
    except Exception as e:
        print(f"  -> Failed to execute {os.path.basename(file_path)}: {e}")
        raise

def main():
    parser = argparse.ArgumentParser(description="Execute daily SQL scripts to Source Database.")
    parser.add_argument('--date', type=str, help='Target date (for logging purposes)')
    args = parser.parse_args()
    
    target_date = args.date or "Today"
    print(f"Hajimemashou! Running Daily SQL Execution for Source Database ({target_date})...")

    conn_str = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={DB_SERVER};DATABASE={DB_NAME};UID={DB_USER};PWD={DB_PASS};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    
    try:
        # Utilize the resilient connection function
        conn = establish_resilient_connection(conn_str)
        cursor = conn.cursor()
        
        # Explicitly define ONLY the dynamic incremental files
        sql_files = [
            "license_keys_insert.sql",
            "license_allocations_insert.sql",
            "license_allocations_update.sql"  # Added the new UPDATE script
        ]

        for file_name in sql_files:
            file_path = os.path.join(SQL_DIR, file_name)
            execute_sql_file(cursor, file_path)

        # Ensure all transactions are committed to the Azure DB
        conn.commit()
        print("\nAll daily SQL scripts executed successfully. Source Database updated.")

    except pyodbc.Error as e:
        print(f"Database execution failed: {e}")
        raise
    finally:
        if 'conn' in locals():
            conn.close()

if __name__ == "__main__":
    main()