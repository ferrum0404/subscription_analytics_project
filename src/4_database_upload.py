import pyodbc
import os
import sys
from dotenv import load_dotenv

load_dotenv()

# Define Source and Target variables
SERVER = os.getenv("SQL_SERVER")
SOURCE_DB = os.getenv("SQL_DATABASE") # MockProject_db
TARGET_DB = "staging_db"
USERNAME = os.getenv("SQL_USER")
PASSWORD = os.getenv("SQL_PASSWORD")

# Connection Strings
SOURCE_CONN_STR = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};DATABASE={SOURCE_DB};UID={USERNAME};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=no;"
TARGET_CONN_STR = f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={SERVER};DATABASE={TARGET_DB};UID={USERNAME};PWD={PASSWORD};Encrypt=yes;TrustServerCertificate=no;"

# --- Relational Dependency Configuration ---
# Enforce Top-Down hierarchy for INSERTS (Parents first)
INSERT_ORDER = [
    "products",             # Tier 1 Parent
    "subscription_plans",   # Tier 2 (Depends on products)
    "license_keys",         # Tier 3 (Depends on subscription_plans)
    "license_allocations"   # Tier 4 Child (Depends on license_keys)
]

# Enforce Bottom-Up hierarchy for DELETES (Children first)
DELETE_ORDER = list(reversed(INSERT_ORDER))

def clear_table(target_cursor, table_name):
    """Executes a DELETE statement against the staging table."""
    print(f"Executing sakujo (deletion) for table: {table_name}")
    target_cursor.execute(f"DELETE FROM {table_name}")

def load_table(source_cursor, target_cursor, table_name):
    """Extracts data from the source and inserts it into the target table."""
    print(f"Initiating ikou (migration) for table: {table_name}")
    
    # Extract data from source
    source_cursor.execute(f"SELECT * FROM {table_name}")
    rows = source_cursor.fetchall()
    
    if not rows:
        print(f"No data found in {table_name}. Skipping.")
        return

    # Dynamically generate the INSERT statement
    num_columns = len(source_cursor.description)
    placeholders = ",".join(["?"] * num_columns)
    insert_query = f"INSERT INTO {table_name} VALUES ({placeholders})"
    
    # Prepare data for fast insertion
    data_to_insert = [tuple(row) for row in rows]
    
    # Load data into target using fast_executemany
    target_cursor.fast_executemany = True
    target_cursor.executemany(insert_query, data_to_insert)
    
    print(f"Successfully migrated {len(rows)} records to {table_name} in staging_db.")

def main():
    print("Starting DB to Staging DB Pipeline...")
    
    try:
        # Utilizing Context Managers ensures connections are closed appropriately
        with pyodbc.connect(SOURCE_CONN_STR) as source_conn, \
             pyodbc.connect(TARGET_CONN_STR) as target_conn:
            
            source_cursor = source_conn.cursor()
            target_cursor = target_conn.cursor()
            
            # Phase 1: Sakujo (Deletion) - Strict Bottom-Up Order
            print("\n=== Phase 1: Target Staging Cleanup ===")
            for table in DELETE_ORDER:
                clear_table(target_cursor, table)
            
            # Phase 2: Ikou (Insertion) - Strict Top-Down Order
            print("\n=== Phase 2: Target Staging Ingestion ===")
            for table in INSERT_ORDER:
                load_table(source_cursor, target_cursor, table)
            
            # Commit all changes to the target database as a single transaction
            target_conn.commit()
            print("\nKanryou! Pipeline completed successfully.")
            
    except pyodbc.Error as e:
        # Phase 3: Fail-Fast Error Handling
        print(f"\nFatal Ijou (Anomaly): Database execution failed: {e}")
        print("Executing ROLLBACK to protect data integrity.")
        
        # Note: If target_conn exists in the current scope, roll back the transaction
        if 'target_conn' in locals():
            target_conn.rollback()
            
        # Exit with a non-zero status code so the orchestrator (e.g., Airflow) marks it as FAILED
        sys.exit(1)

if __name__ == "__main__":
    main()