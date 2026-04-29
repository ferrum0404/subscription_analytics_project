import pandas as pd # type: ignore
import numpy as np
import random
import os
import glob
import argparse
from faker import Faker
from datetime import date, timedelta

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
fake = Faker()

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, '..', 'data', 'mock_data_export')) 
OUTPUT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, '..', 'data', 'daily_export'))
SQL_OUTPUT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, '..', 'data', 'daily_sql_scripts'))

os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(SQL_OUTPUT_DIR, exist_ok=True)

# ==========================================
# 1. STATE RETRIEVAL (Read Joutai)
# ==========================================
def load_partitioned_csv(entity_name):
    """Explicitly loads data from Hive-style partitioned directories."""
    part_dir = f"{STATE_DIR}/{entity_name}_partitioned"
    if not os.path.exists(part_dir):
        return pd.DataFrame()

    all_files = glob.glob(os.path.join(part_dir, '**', '*.csv'), recursive=True)
    if not all_files:
        return pd.DataFrame()
    
    df_list = [pd.read_csv(f) for f in all_files]
    return pd.concat(df_list, ignore_index=True)

def load_flat_csv(entity_name):
    """Explicitly loads data from a standard flat CSV file."""
    flat_path = f"{STATE_DIR}/{entity_name}.csv"
    if os.path.exists(flat_path):
        return pd.read_csv(flat_path)
    return pd.DataFrame()

def load_current_state():
    """Loads the historical state to calculate deltas and track exact IDs."""
    print("Loading existing state from local storage...")
    
    users_df = load_flat_csv("users")
    allocs_df = load_flat_csv("license_allocations")
    keys_df = load_flat_csv("license_keys")
    tickets_df = load_flat_csv("support_tickets")
    subs_df = load_partitioned_csv("subscriptions")
    payments_df = load_partitioned_csv("payments")
    
    if users_df.empty or subs_df.empty:
        print(f"Critical Error: Core state files missing in {STATE_DIR}. Run initial load first.")
        exit(1)
        
    subs_df['start_date'] = pd.to_datetime(subs_df['start_date']).dt.date
    subs_df['end_date'] = pd.to_datetime(subs_df['end_date']).dt.date
    
    max_ids = {
        'user_id': users_df['user_id'].max() if not users_df.empty else 0,
        'subscription_id': subs_df['subscription_id'].max() if not subs_df.empty else 0,
        'payment_id': payments_df['payment_id'].max() if not payments_df.empty else 0,
        'license_id': keys_df['license_id'].max() if not keys_df.empty else 0,
        'allocation_id': allocs_df['allocation_id'].max() if not allocs_df.empty else 0,
        'ticket_id': tickets_df['ticket_id'].max() if not tickets_df.empty else 0
    }
    
    return users_df, subs_df, allocs_df, tickets_df, max_ids

# ==========================================
# 2. DELTA GENERATION (Create Sabun)
# ==========================================
def generate_daily_users(target_date, current_max_id, num_new=50):
    new_users = []
    for i in range(1, num_new + 1):
        new_users.append({
            "user_id": current_max_id + i,
            "country": fake.country(),
            "acquisition_channel": random.choice(["Organic", "Paid Ads", "Referral", "Social Media"]),
            "signup_date": target_date
        })
    return pd.DataFrame(new_users)

def process_daily_subscriptions_and_payments(target_date, active_subs_df, new_users_df, max_ids):
    new_payments, updated_subs, new_subs = [], [], []
    payment_id_counter = max_ids['payment_id'] + 1
    sub_id_counter = max_ids['subscription_id'] + 1

    # 1. Existing Subscriptions (Billing and Churn)
    for _, sub in active_subs_df.iterrows():
        if random.random() < 0.01: # 1% daily churn
            sub['status'] = 'cancelled'
            sub['end_date'] = target_date
            updated_subs.append(sub.to_dict())
            continue 
            
        months_diff = (target_date.year - sub['start_date'].year) * 12 + target_date.month - sub['start_date'].month
        is_anniversary = (target_date.day == sub['start_date'].day)
        
        if is_anniversary and months_diff > 0:
            new_payments.append({
                "payment_id": payment_id_counter,
                "subscription_id": sub['subscription_id'],
                "user_id": sub['user_id'],
                "amount": 9.99, # Simplified for mock
                "currency": "USD",
                "status": "successful" if random.random() > 0.05 else "failed",
                "payment_date": target_date
            })
            payment_id_counter += 1

    # 2. New Subscriptions
    for _, user in new_users_df.iterrows():
        if random.random() < 0.8: # 80% buy rate for new users
            new_subs.append({
                "subscription_id": sub_id_counter,
                "user_id": user['user_id'],
                "plan_id": random.choice([1, 2, 3]), 
                "status": "active",
                "start_date": target_date,
                "end_date": None
            })
            sub_id_counter += 1

    return pd.DataFrame(updated_subs + new_subs), pd.DataFrame(new_payments), pd.DataFrame(new_subs)

def process_daily_licenses(target_date, new_subs_df, active_allocs_df, all_users_list, max_ids):
    new_keys, new_allocations, updated_allocations = [], [], []
    key_id_counter = max_ids['license_id'] + 1
    alloc_id_counter = max_ids['allocation_id'] + 1

    # 1. New Keys and Allocations (INSERTS)
    if not new_subs_df.empty:
        b2b_subs = new_subs_df.sample(frac=0.10, random_state=None) 
        for _, sub in b2b_subs.iterrows():
            max_seats = random.choice([5, 10, 20, 50])
            new_keys.append({
                "license_id": key_id_counter, 
                "subscription_id": sub['subscription_id'],
                "key_string": fake.uuid4(), 
                "max_seats": max_seats
            })
            
            assigned_users = random.sample(all_users_list, random.randint(1, max_seats))
            for u_id in assigned_users:
                new_allocations.append({
                    "allocation_id": alloc_id_counter,
                    "license_id": key_id_counter,
                    "user_id": u_id,
                    "activation_date": target_date,
                    "deactivation_date": None,
                    "status": "active"
                })
                alloc_id_counter += 1
            key_id_counter += 1

    # 2. Deactivations (UPDATES)
    if not active_allocs_df.empty:
        deactivated_mask = [random.random() < 0.02 for _ in range(len(active_allocs_df))]
        deactivated_df = active_allocs_df[deactivated_mask].copy()
        for _, alloc in deactivated_df.iterrows():
            alloc['deactivation_date'] = target_date
            alloc['status'] = 'deactivated'
            updated_allocations.append(alloc.to_dict())

    return pd.DataFrame(new_keys), pd.DataFrame(new_allocations), pd.DataFrame(updated_allocations)

def generate_daily_tickets(active_users_list, target_date, current_max_ticket_id):
    """Generates new support tickets for a small subset of active users."""
    new_tickets = []
    ticket_id = current_max_ticket_id + 1
    
    if not active_users_list:
        return pd.DataFrame()
        
    # Simulate a 1.5% daily ticket creation rate among users
    num_tickets_today = max(1, int(len(active_users_list) * 0.015))
    num_tickets_today = min(num_tickets_today, len(active_users_list))
        
    complaining_users = random.sample(active_users_list, num_tickets_today)
    categories = ["billing", "technical", "account", "general", "cancellation_request"]
    
    for uid in complaining_users:
        new_tickets.append({
            "ticket_id": ticket_id,
            "user_id": uid,
            "category": random.choice(categories),
            "description": fake.paragraph(nb_sentences=3).replace("\n", " "), # Clean up newline characters
            "status": "Open",
            "created_date": target_date
        })
        ticket_id += 1
        
    return pd.DataFrame(new_tickets)

# ==========================================
# 3. EXPORT HELPERS
# ==========================================
def export_partitioned_csv_local(df: pd.DataFrame, base_name: str, date_column: str, target_date):
    if df.empty: return
    df = df.copy()
    df['temp_date'] = pd.to_datetime(df[date_column])
    df['year'] = df['temp_date'].dt.year
    df['month'] = df['temp_date'].dt.month
    grouped = df.groupby(['year', 'month'])
    for (year, month), group_df in grouped:
        partition_dir = f"{OUTPUT_DIR}/{base_name}_partitioned/year={year}/month={month:02d}"
        os.makedirs(partition_dir, exist_ok=True)
        local_path = f"{partition_dir}/data_{target_date}.csv"
        export_df = group_df.drop(columns=['temp_date', 'year', 'month'])
        export_df.to_csv(local_path, index=False)

def generate_incremental_sql(df: pd.DataFrame, table_name: str, file_path: str, operation: str = "INSERT", pk_column: str = None):
    if df.empty: return
    with open(file_path, 'w', encoding='utf-8') as f:
        f.write(f"-- Auto-generated SQL {operation} for {table_name}\nBEGIN TRANSACTION;\n\n")
        if operation == "INSERT":
            columns = ", ".join(df.columns)
            for i in range(0, len(df), 1000): # Batch size 1000
                batch = df.iloc[i:i+1000]
                f.write(f"INSERT INTO {table_name} ({columns}) VALUES\n")
                values_list = []
                for _, row in batch.iterrows():
                    row_vals = ["NULL" if pd.isna(val) else str(val) if isinstance(val, (int, float)) else f"'{str(val).replace(chr(39), chr(39)+chr(39))}'" for val in row]
                    values_list.append("(" + ", ".join(row_vals) + ")")
                f.write(",\n".join(values_list) + ";\n\n")
        elif operation == "UPDATE":
            for _, row in df.iterrows():
                set_clauses = []
                pk_value = None
                for col in df.columns:
                    val = row[col]
                    sql_val = "NULL" if pd.isna(val) else str(val) if isinstance(val, (int, float)) else f"'{str(val).replace(chr(39), chr(39)+chr(39))}'"
                    if col == pk_column: pk_value = sql_val
                    else: set_clauses.append(f"{col} = {sql_val}")
                f.write(f"UPDATE {table_name} SET {', '.join(set_clauses)} WHERE {pk_column} = {pk_value};\n")
        f.write("COMMIT;\n")

# ==========================================
# 4. MAIN PIPELINE
# ==========================================
def main():
    parser = argparse.ArgumentParser(description="Generate daily incremental data (Sabun).")
    parser.add_argument('--date', type=str, default=str(date.today()), help='Target date in YYYY-MM-DD format')
    args = parser.parse_args()
    target_date = pd.to_datetime(args.date).date()
    
    print(f"Hajimemashou! Running Daily Incremental Generation for: {target_date}\n")

    # 1. State Retrieval
    users_df, subs_df, allocs_df, tickets_df, max_ids = load_current_state()
    active_subs_df = subs_df[subs_df['status'] == 'active'].copy()
    active_allocs_df = allocs_df[allocs_df['status'] == 'active'].copy() if not allocs_df.empty else pd.DataFrame()
    all_users_list = users_df['user_id'].tolist()

    # 2. Compute Deltas
    daily_users = generate_daily_users(target_date, max_ids['user_id'], num_new=50)
    
    daily_subs_export, daily_payments, new_subs_only = process_daily_subscriptions_and_payments(
        target_date, active_subs_df, daily_users, max_ids
    )
    
    all_users_list.extend(daily_users['user_id'].tolist()) # Add new users so they can get licenses
    
    new_keys, new_allocs, updated_allocs = process_daily_licenses(
        target_date, new_subs_only, active_allocs_df, all_users_list, max_ids
    )
    
    # Generate Support Tickets Delta
    new_tickets_df = generate_daily_tickets(all_users_list, target_date, max_ids['ticket_id'])

    # 3. Export CSVs to ADLS2 landing zone (Daily Deltas)
    print("Exporting flat and partitioned CSV files...")
    if not daily_users.empty: daily_users.to_csv(f"{OUTPUT_DIR}/users_{target_date}.csv", index=False)
    if not new_tickets_df.empty:
        new_tickets_df.to_csv(f"{OUTPUT_DIR}/support_tickets_{target_date}.csv", index=False)
        # Update local state machine for tickets
        state_tickets_path = f"{STATE_DIR}/support_tickets.csv"
        new_tickets_df.to_csv(state_tickets_path, mode='a', header=not os.path.exists(state_tickets_path), index=False)
        
    export_partitioned_csv_local(daily_subs_export, "subscriptions", "start_date", target_date)
    export_partitioned_csv_local(daily_payments, "payments", "payment_date", target_date)

    # 4. Export SQL Scripts for Azure SQL Database
    print("Exporting SQL INSERT and UPDATE scripts...")
    generate_incremental_sql(new_keys, "license_keys", f"{SQL_OUTPUT_DIR}/license_keys_insert.sql", "INSERT")
    generate_incremental_sql(new_allocs, "license_allocations", f"{SQL_OUTPUT_DIR}/license_allocations_insert.sql", "INSERT")
    generate_incremental_sql(updated_allocs, "license_allocations", f"{SQL_OUTPUT_DIR}/license_allocations_update.sql", "UPDATE", pk_column="allocation_id")

    print("\nData Engineering principles applied. Generation complete.")

if __name__ == "__main__":
    main()