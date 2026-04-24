import pyodbc
import os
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

# Tables to migrate based on your schema
TABLES_TO_MIGRATE = [
    "license_keys",
    "license_allocations",
    "products",
    "subscription_plans",
]

def transfer_table_data(source_cursor, target_cursor, table_name):
    print(f"Initiating transfer for table: {table_name}")
    
    # Extract data from source
    source_cursor.execute(f"SELECT * FROM {table_name}")
    rows = source_cursor.fetchall()
    
    if not rows:
        print(f"No data found in {table_name}. Skipping.")
        return

    # Truncate target table to ensure idempotency
    # Note: If Foreign Keys exist in staging, DELETE FROM might be required instead, 
    # or you must drop/recreate constraints.
    target_cursor.execute(f"DELETE FROM {table_name}")
    
    # Dynamically generate the INSERT statement
    num_columns = len(source_cursor.description)
    placeholders = ",".join(["?"] * num_columns)
    insert_query = f"INSERT INTO {table_name} VALUES ({placeholders})"
    
    # Prepare data for fast insertion
    # pyodbc requires tuples for executemany
    data_to_insert = [tuple(row) for row in rows]
    
    # Load data into target using fast_executemany
    target_cursor.fast_executemany = True
    target_cursor.executemany(insert_query, data_to_insert)
    
    print(f"Successfully migrated {len(rows)} records to {table_name} in staging_db.")

def main():
    print("Starting DB to Staging DB Ikou (Migration)...")
    
    try:
        with pyodbc.connect(SOURCE_CONN_STR) as source_conn, \
             pyodbc.connect(TARGET_CONN_STR) as target_conn:
            
            source_cursor = source_conn.cursor()
            target_cursor = target_conn.cursor()
            
            for table in TABLES_TO_MIGRATE:
                transfer_table_data(source_cursor, target_cursor, table)
            
            # Commit all changes to the target database
            target_conn.commit()
            print("Migration completed successfully.")
            
    except pyodbc.Error as e:
        print(f"Database connection or execution failed: {e}")

if __name__ == "__main__":
    main()