import argparse
import pandas as pd
import numpy as np
import random
import os
import math
from faker import Faker
from datetime import date, datetime, timedelta
from dateutil.relativedelta import relativedelta

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
fake = Faker()
# Important: We must keep the same seed so the "history" generated in memory matches your initial load!
Faker.seed(42)  
random.seed(42)

NUM_USERS = 5000
NUM_SUBSCRIPTIONS = 20000
NUM_TICKETS = 2000
SQL_BATCH_SIZE = 1000

# We use a separate output directory for daily batches to avoid mixing with the initial load
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, '..', 'data', 'daily_export'))
SQL_OUTPUT_DIR = os.path.abspath(os.path.join(SCRIPT_DIR, '..', 'data', 'daily_sql_scripts'))
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(SQL_OUTPUT_DIR, exist_ok=True)

# ==========================================
# 1. GENERATOR FUNCTIONS (Historical In-Memory)
# ==========================================
def generate_users(n):
    users = [{"user_id": i, "country": fake.country(), "acquisition_channel": random.choice(["Organic", "Paid Ads", "Referral", "Social Media"]), "signup_date": fake.date_between(start_date='-3y', end_date='today')} for i in range(1, n + 1)]
    return pd.DataFrame(users)

def generate_products_and_plans():
    products = [{"product_id": 1, "name": "StreamMax", "category": "Streaming"}, {"product_id": 2, "name": "LearnPro", "category": "E-Learning"}, {"product_id": 3, "name": "CloudSync", "category": "Cloud Tools"}]
    plans = [
        {"plan_id": 1, "product_id": 1, "tier": "Basic", "billing_cycle": "Monthly", "price": 9.99},
        {"plan_id": 2, "product_id": 1, "tier": "Premium", "billing_cycle": "Annual", "price": 99.99},
        {"plan_id": 3, "product_id": 2, "tier": "Basic", "billing_cycle": "Monthly", "price": 14.99},
        {"plan_id": 4, "product_id": 3, "tier": "Enterprise", "billing_cycle": "Annual", "price": 499.99}
    ]
    return pd.DataFrame(products), pd.DataFrame(plans)

def generate_subs_and_payments(num_subs, users_df, plans_df):
    users_list = users_df['user_id'].tolist()
    plan_list = plans_df['plan_id'].tolist()
    user_signup_dict = dict(zip(users_df['user_id'], pd.to_datetime(users_df['signup_date']).dt.date))
    plan_dict = plans_df.set_index('plan_id').to_dict('index')
    
    subscriptions, payments = [], []
    payment_id_counter = 1
    today = date.today()
    
    for sub_id in range(1, num_subs + 1):
        user_id = random.choice(users_list)
        plan_id = random.choice(plan_list)
        start_date = fake.date_between_dates(date_start=user_signup_dict[user_id], date_end=today)
        status = random.choices(['active', 'cancelled', 'expired', 'trial'], weights=[0.60, 0.25, 0.10, 0.05], k=1)[0]
        
        end_date = fake.date_between_dates(date_start=start_date, date_end=today) if status in ['cancelled', 'expired'] else (start_date + relativedelta(days=14) if status == 'trial' else None)
        subscriptions.append({"subscription_id": sub_id, "user_id": user_id, "plan_id": plan_id, "status": status, "start_date": start_date, "end_date": end_date})
        
        if status == 'trial': continue 
            
        current_payment_date = start_date
        billing_cycle, plan_dict[plan_id]['billing_cycle'], price = plan_dict[plan_id]['billing_cycle'], plan_dict[plan_id]['billing_cycle'], plan_dict[plan_id]['price']
        cutoff_date = end_date if end_date else today
        
        while current_payment_date <= cutoff_date:
            payment_status = "successful"
            is_last_payment_before_cancel = (status == 'cancelled') and ((billing_cycle == 'Monthly' and current_payment_date + relativedelta(months=1) > cutoff_date) or (billing_cycle == 'Annual' and current_payment_date + relativedelta(years=1) > cutoff_date))
            
            if is_last_payment_before_cancel or random.random() < 0.02: payment_status = "failed"
            payments.append({"payment_id": payment_id_counter, "subscription_id": sub_id, "user_id": user_id, "amount": price, "currency": "USD", "status": payment_status, "payment_date": current_payment_date})
            payment_id_counter += 1
            current_payment_date += relativedelta(months=1) if billing_cycle == 'Monthly' else relativedelta(years=1)

    return pd.DataFrame(subscriptions), pd.DataFrame(payments)

def generate_support_tickets(n, subs_df):
    tickets = []
    
    negative_texts = [
        "I was overcharged on my last billing cycle.", "The app keeps crashing when I try to log in.",
        "Terrible service, I want a refund immediately!", "I want to cancel my subscription, this is too hard to use.",
        "Your customer support is unresponsive.", "The video buffering is completely unacceptable.",
        "Why did my price go up without any warning?", "I cannot reset my password, the link is broken.",
        "This platform is a waste of money.", "Features are missing that were promised during the trial.",
        "I am being billed for a canceled account!", "The data synchronization is constantly failing."
    ]
    positive_neutral_texts = [
        "How do I upgrade to the Enterprise tier?", "Great platform, just having a minor issue with my profile picture.",
        "Can I add more seats to my license?", "Where can I find the billing history?",
        "I love the new UI update, very clean.", "Is there a student discount available?",
        "How do I export my usage reports to PDF?", "The platform is running very smoothly today.",
        "Can you help me understand the difference between Basic and Premium?", "Excellent video quality on the streaming service.",
        "Are there any upcoming features on the roadmap?", "Just submitting feedback: the mobile app works great."
    ]
    
    sampled_subs = subs_df.sample(n=min(n, len(subs_df)), replace=True).to_dict('records')
    
    for ticket_id, sub in enumerate(sampled_subs, 1):
        if sub['status'] == 'cancelled':
            text, category = random.choice(negative_texts), random.choice(["billing", "technical", "cancellation"])
            end_date = sub['end_date'] if pd.notnull(sub['end_date']) else date.today()
            ticket_date = max(sub['start_date'], end_date - timedelta(days=random.randint(1, 15)))
        else:
            text, category = random.choice(positive_neutral_texts), random.choice(["general", "feedback", "technical"])
            end_date = sub['end_date'] if pd.notnull(sub['end_date']) else date.today()
            ticket_date = sub['start_date'] + timedelta(days=random.randint(0, max(0, (end_date - sub['start_date']).days)))

        tickets.append({"ticket_id": ticket_id, "user_id": sub['user_id'], "category": category, "description": text, "status": random.choice(["Open", "Closed"]), "created_date": ticket_date})
        
    return pd.DataFrame(tickets)

def generate_licenses_and_allocations(subs_df, users_df):
    b2b_subs = subs_df[subs_df['status'] == 'active'].sample(frac=0.10, random_state=42)
    license_keys, allocations = [], []
    license_id_counter, allocation_id_counter = 1, 1
    all_users = users_df['user_id'].tolist()
    
    for _, sub in b2b_subs.iterrows():
        max_seats = random.choice([5, 10, 20, 50])
        license_keys.append({"license_id": license_id_counter, "subscription_id": sub['subscription_id'], "key_string": fake.uuid4(), "max_seats": max_seats})
        
        for u_id in random.sample(all_users, random.randint(1, max_seats)):
            allocations.append({"allocation_id": allocation_id_counter, "license_id": license_id_counter, "user_id": u_id, "activation_date": sub['start_date'] + timedelta(days=random.randint(0, 5)), "deactivation_date": None, "status": "active"})
            allocation_id_counter += 1
        license_id_counter += 1
        
    return pd.DataFrame(license_keys), pd.DataFrame(allocations)

def inject_anomalies(users_df, payments_df, tickets_df):
    null_country_idx = users_df.sample(frac=0.05, random_state=42).index
    users_df.loc[null_country_idx, 'country'] = np.nan
    
    dirty_channel_idx = users_df.sample(frac=0.10, random_state=42).index
    users_df.loc[dirty_channel_idx, 'acquisition_channel'] = users_df.loc[dirty_channel_idx, 'acquisition_channel'].apply(
        lambda x: f"  {str(x).lower()}  " if pd.notnull(x) else x
    )

    neg_amount_idx = payments_df.sample(frac=0.02, random_state=42).index
    payments_df.loc[neg_amount_idx, 'amount'] = payments_df.loc[neg_amount_idx, 'amount'] * -1
    
    null_currency_idx = payments_df.sample(frac=0.03, random_state=42).index
    payments_df.loc[null_currency_idx, 'currency'] = np.nan

    duplicates = tickets_df.sample(frac=0.05, random_state=42)
    tickets_df = pd.concat([tickets_df, duplicates], ignore_index=True)

    return users_df, payments_df, tickets_df

# ==========================================
# 2. LOCAL EXPORT FUNCTIONS (Helpers)
# ==========================================
def generate_batched_sql_inserts(df: pd.DataFrame, table_name: str, file_path: str):
    with open(file_path, 'w', encoding='utf-8') as f:
        f.write(f"-- Auto-generated SQL INSERTS for {table_name}\nBEGIN TRANSACTION;\n\n")
        columns = ", ".join(df.columns)
        for i in range(0, len(df), SQL_BATCH_SIZE):
            batch = df.iloc[i:i+SQL_BATCH_SIZE]
            f.write(f"INSERT INTO {table_name} ({columns}) VALUES\n")
            values_list = []
            for _, row in batch.iterrows():
                row_vals = ["NULL" if pd.isna(val) else str(val) if isinstance(val, (int, float)) else f"'{str(val).replace(chr(39), chr(39)+chr(39))}'" for val in row]
                values_list.append("(" + ", ".join(row_vals) + ")")
            f.write(",\n".join(values_list) + ";\n\n")
        f.write("COMMIT;\n")

def export_partitioned_csv_local(df: pd.DataFrame, base_name: str, date_column: str, target_date):
    if df.empty:
        print(f"  -> Skipping {base_name}: No records for target date.")
        return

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

# ==========================================
# 3. INCREMENTAL FILTERING & EXPORT
# ==========================================
def export_local_data_incremental(target_date, users_df, products_df, plans_df, subs_df, payments_df, tickets_df, keys_df, allocs_df):
    print(f"Filtering and Exporting data strictly for target date: {target_date}...")
    
    # 1. Transactional Data (Toranzakushon)
    daily_payments = payments_df[pd.to_datetime(payments_df['payment_date']).dt.date == target_date]
    daily_tickets = tickets_df[pd.to_datetime(tickets_df['created_date']).dt.date == target_date]
    
    # Capture subscriptions that either started or ended/churned on the target date
    daily_subs = subs_df[
        (pd.to_datetime(subs_df['start_date']).dt.date == target_date) | 
        (pd.to_datetime(subs_df['end_date']).dt.date == target_date)
    ]
    
    # Capture new or removed license assignments
    daily_allocs = allocs_df[
        (pd.to_datetime(allocs_df['activation_date']).dt.date == target_date) |
        (pd.to_datetime(allocs_df['deactivation_date']).dt.date == target_date)
    ]

    # 2. Dimensional Data (Masuta-data)
    daily_users = users_df[pd.to_datetime(users_df['signup_date']).dt.date == target_date]
    
    # 3. Execution
    print(f"  -> Found {len(daily_users)} new users.")
    print(f"  -> Found {len(daily_payments)} daily payments.")
    print(f"  -> Found {len(daily_subs)} subscription state changes.")
    print(f"  -> Found {len(daily_tickets)} new support tickets.")
    
    # Export full reference data (Products, Plans, Keys) to let Databricks MERGE handle it
    generate_batched_sql_inserts(products_df, "products", f"{SQL_OUTPUT_DIR}/products_insert.sql")
    generate_batched_sql_inserts(plans_df, "subscription_plans", f"{SQL_OUTPUT_DIR}/plans_insert.sql")
    generate_batched_sql_inserts(keys_df, "license_keys", f"{SQL_OUTPUT_DIR}/license_keys_insert.sql")
    
    # Export incremental SQL data
    if not daily_allocs.empty:
        generate_batched_sql_inserts(daily_allocs, "license_allocations", f"{SQL_OUTPUT_DIR}/license_allocations_insert.sql")

    # Standard CSVs
    if not daily_users.empty: daily_users.to_csv(f"{OUTPUT_DIR}/users_{target_date}.csv", index=False)
    if not daily_tickets.empty: daily_tickets.to_csv(f"{OUTPUT_DIR}/support_tickets_{target_date}.csv", index=False)

    # Partitioned CSVs
    export_partitioned_csv_local(daily_subs, "subscriptions", "start_date", target_date)
    export_partitioned_csv_local(daily_payments, "payments", "payment_date", target_date)

    print("\nIncremental batch generation complete. Files staged locally.")

# ==========================================
# MAIN PIPELINE
# ==========================================
def main():
    parser = argparse.ArgumentParser(description="Generate and filter daily incremental data.")
    parser.add_argument('--date', type=str, default=str(date.today()), help='Target date in YYYY-MM-DD format')
    args = parser.parse_args()
    
    target_date = pd.to_datetime(args.date).date()
    print(f"Hajimemashou! Running Sashibun roodo (Incremental Load) for: {target_date}\n")
    print("Generating full historical state in memory (Required for logic)...")

    users_df = generate_users(NUM_USERS)
    products_df, plans_df = generate_products_and_plans()
    subs_df, payments_df = generate_subs_and_payments(NUM_SUBSCRIPTIONS, users_df, plans_df)
    tickets_df = generate_support_tickets(NUM_TICKETS, subs_df)
    keys_df, allocs_df = generate_licenses_and_allocations(subs_df, users_df)

    # Inject anomalies
    users_df, payments_df, tickets_df = inject_anomalies(users_df, payments_df, tickets_df)

    # Filter and export ONLY the target date
    export_local_data_incremental(target_date, users_df, products_df, plans_df, subs_df, payments_df, tickets_df, keys_df, allocs_df)

if __name__ == "__main__":
    main()