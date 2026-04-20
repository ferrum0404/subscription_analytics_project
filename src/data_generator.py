import pandas as pd # pyright: ignore[reportMissingModuleSource]
import random
import os
import math
from faker import Faker # type: ignore
from datetime import date, datetime, timedelta
from dateutil.relativedelta import relativedelta
from azure.storage.filedatalake import DataLakeServiceClient # type: ignore
from dotenv import load_dotenv # pyright: ignore[reportMissingImports]

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
load_dotenv()
fake = Faker()
Faker.seed(42)  
random.seed(42)

NUM_USERS = 5000
NUM_SUBSCRIPTIONS = 20000
NUM_TICKETS = 2000
CHUNK_SIZE_JSON = 5000
SQL_BATCH_SIZE = 1000

OUTPUT_DIR = "../data/mock_data_export"
SQL_OUTPUT_DIR = "../data/sql_scripts"
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(SQL_OUTPUT_DIR, exist_ok=True)

ADLS_CONNECTION_STRING = os.getenv("ADLS_CONNECTION_STRING")
FILE_SYSTEM_NAME = "staging"

if not ADLS_CONNECTION_STRING:
    print("Warning: ADLS_CONNECTION_STRING missing. Files will only be generated locally.")

# ==========================================
# 1. GENERATOR FUNCTIONS (Business Logic)
# ==========================================
def generate_users(n):
    print(f"Generating {n} Users...")
    users = [{"user_id": i, "country": fake.country(), "acquisition_channel": random.choice(["Organic", "Paid Ads", "Referral", "Social Media"]), "signup_date": fake.date_between(start_date='-3y', end_date='today')} for i in range(1, n + 1)]
    return pd.DataFrame(users)

def generate_products_and_plans():
    print("Generating Products and Plans...")
    products = [{"product_id": 1, "name": "StreamMax", "category": "Streaming"}, {"product_id": 2, "name": "LearnPro", "category": "E-Learning"}, {"product_id": 3, "name": "CloudSync", "category": "Cloud Tools"}]
    plans = [
        {"plan_id": 1, "product_id": 1, "tier": "Basic", "billing_cycle": "Monthly", "price": 9.99},
        {"plan_id": 2, "product_id": 1, "tier": "Premium", "billing_cycle": "Annual", "price": 99.99},
        {"plan_id": 3, "product_id": 2, "tier": "Basic", "billing_cycle": "Monthly", "price": 14.99},
        {"plan_id": 4, "product_id": 3, "tier": "Enterprise", "billing_cycle": "Annual", "price": 499.99}
    ]
    return pd.DataFrame(products), pd.DataFrame(plans)

def generate_subs_and_payments(num_subs, users_df, plans_df):
    print(f"Generating {num_subs} Subscriptions and mapping Payments...")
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
        billing_cycle, price = plan_dict[plan_id]['billing_cycle'], plan_dict[plan_id]['price']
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
    print(f"Generating {n} Support Tickets...")
    tickets = []
    
    # Expanded corpora for Azure AI Sentiment Analysis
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

def generate_usage_events(subs_df, products_df):
    print("Generating Usage Events...")
    events = []
    event_id_counter = 1
    products_list = products_df['product_id'].tolist()
    event_types = ["Login", "content_view", "feature_used", "session_end"]
    
    for _, sub in subs_df.iterrows():
        days_active = ((sub['end_date'] if pd.notnull(sub['end_date']) else date.today()) - sub['start_date']).days
        if days_active <= 0: continue
            
        num_user_events = min(days_active * random.randint(1, 3), 300)
        for _ in range(num_user_events):
            active_days = random.randint(0, int(days_active * 0.70)) if (sub['status'] == 'cancelled' and random.random() < 0.85) else random.randint(0, days_active)
            event_time = datetime.combine(sub['start_date'] + timedelta(days=active_days), datetime.min.time()) + timedelta(hours=random.randint(0, 23), minutes=random.randint(0, 59))
            events.append({"event_id": event_id_counter, "user_id": sub['user_id'], "product_id": random.choice(products_list), "event_type": random.choices(event_types, weights=[0.15, 0.60, 0.20, 0.05])[0], "event_time": event_time})
            event_id_counter += 1

    return pd.DataFrame(events).sort_values(by='event_time').reset_index(drop=True)

def generate_licenses_and_allocations(subs_df, users_df):
    print("Generating B2B License Keys and Allocations...")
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

# ==========================================
# 1.5. ANOMALY INJECTION (Dirty-rization)
# ==========================================
def inject_anomalies(users_df, payments_df, tickets_df, events_df):
    print("Injecting Deta Hinshitsu [Data Quality] anomalies...")
    
    # 1. Users: NULLs and Formatting Issues
    # Inject NULLs into the country column (5% of data)
    null_country_idx = users_df.sample(frac=0.05, random_state=42).index
    users_df.loc[null_country_idx, 'country'] = np.nan
    
    # Inject inconsistent casing and trailing spaces into acquisition_channel (10% of data)
    dirty_channel_idx = users_df.sample(frac=0.10, random_state=42).index
    users_df.loc[dirty_channel_idx, 'acquisition_channel'] = users_df.loc[dirty_channel_idx, 'acquisition_channel'].apply(
        lambda x: f"  {str(x).lower()}  " if pd.notnull(x) else x
    )

    # 2. Payments: Logical Outliers and Missing Data
    # Inject negative payment amounts (2% of data) to simulate processing errors
    neg_amount_idx = payments_df.sample(frac=0.02, random_state=42).index
    payments_df.loc[neg_amount_idx, 'amount'] = payments_df.loc[neg_amount_idx, 'amount'] * -1
    
    # Drop currency codes to simulate missing payload data (3% of data)
    null_currency_idx = payments_df.sample(frac=0.03, random_state=42).index
    payments_df.loc[null_currency_idx, 'currency'] = np.nan

    # 3. Tickets: Duplicates
    # Duplicate 5% of support tickets to simulate system retry bugs
    duplicates = tickets_df.sample(frac=0.05, random_state=42)
    tickets_df = pd.concat([tickets_df, duplicates], ignore_index=True)
    
    # 4. Usage Events: Future Dates
    # Inject impossible future dates into usage events (1% of data)
    future_date_idx = events_df.sample(frac=0.01, random_state=42).index
    events_df.loc[future_date_idx, 'event_time'] = events_df.loc[future_date_idx, 'event_time'] + pd.Timedelta(days=3650)

    return users_df, payments_df, tickets_df, events_df

# ==========================================
# 2. EXPORT & INGESTION FUNCTIONS
# ==========================================
def generate_batched_sql_inserts(df: pd.DataFrame, table_name: str, file_path: str):
    print(f"Generating SQL script for {table_name}...")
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

def upload_to_adls(local_path: str, adls_path: str, service_client: DataLakeServiceClient):
    try:
        file_client = service_client.get_file_system_client(FILE_SYSTEM_NAME).get_file_client(adls_path)
        with open(local_path, "rb") as data:
            file_client.upload_data(data, overwrite=True)
        print(f"  -> Uploaded: {adls_path}")
    except Exception as e:
        print(f"  -> Failed ADLS upload for {local_path}: {e}")

def export_partitioned_csv(df: pd.DataFrame, base_name: str, date_column: str, adls_client: DataLakeServiceClient):
    """Handles Bunkatsu (Partitioning) logic for DataFrames before upload."""
    print(f"\nPartitioning and exporting {base_name}...")
    
    # Ensure the date column is datetime to extract year and month
    df['temp_date'] = pd.to_datetime(df[date_column])
    df['year'] = df['temp_date'].dt.year
    df['month'] = df['temp_date'].dt.month
    
    grouped = df.groupby(['year', 'month'])
    
    for (year, month), group_df in grouped:
        # Create partitioned directory structure locally
        partition_dir = f"{OUTPUT_DIR}/{base_name}_partitioned/year={year}/month={month:02d}"
        os.makedirs(partition_dir, exist_ok=True)
        
        local_path = f"{partition_dir}/data.csv"
        adls_path = f"csv_landing/{base_name}/year={year}/month={month:02d}/data.csv"
        
        # Drop temporary columns before saving
        export_df = group_df.drop(columns=['temp_date', 'year', 'month'])
        export_df.to_csv(local_path, index=False)
        
        if adls_client:
            upload_to_adls(local_path, adls_path, adls_client)

def export_and_ingest(users_df, products_df, plans_df, subs_df, payments_df, tickets_df, events_df, keys_df, allocs_df):
    print("\nStarting Data Export and Kiban [Infrastructure] Ingestion Phase...")
    
    # 1. SQL Generation (Now includes license_allocations)
    generate_batched_sql_inserts(products_df, "products", f"{SQL_OUTPUT_DIR}/products_insert.sql")
    generate_batched_sql_inserts(plans_df, "subscription_plans", f"{SQL_OUTPUT_DIR}/plans_insert.sql")
    generate_batched_sql_inserts(keys_df, "license_keys", f"{SQL_OUTPUT_DIR}/license_keys_insert.sql")
    generate_batched_sql_inserts(allocs_df, "license_allocations", f"{SQL_OUTPUT_DIR}/license_allocations_insert.sql")

    # Initialize ADLS Client
    adls_client = None
    if ADLS_CONNECTION_STRING:
        try:
            adls_client = DataLakeServiceClient.from_connection_string(ADLS_CONNECTION_STRING)
            print("ADLS2 Client connected successfully.")
        except Exception as e:
            print(f"ADLS2 connection failed: {e}")

    # 2. Standard CSV Exports (Users and Tickets)
    standard_csvs = {"users.csv": users_df, "support_tickets.csv": tickets_df}
    print("\nExporting Standard CSV files...")
    for filename, df in standard_csvs.items():
        local_path = f"{OUTPUT_DIR}/{filename}"
        df.to_csv(local_path, index=False)
        if adls_client: upload_to_adls(local_path, f"csv_landing/{filename}", adls_client)

    # 3. Partitioned CSV Exports (Subscriptions and Payments)
    export_partitioned_csv(subs_df, "subscriptions", "start_date", adls_client)
    export_partitioned_csv(payments_df, "payments", "payment_date", adls_client)

    # 4. JSON Chunking
    print("\nChunking and exporting Usage Events (JSON)...")
    num_chunks = math.ceil(len(events_df) / CHUNK_SIZE_JSON)
    for i in range(num_chunks):
        chunk_df = events_df.iloc[i * CHUNK_SIZE_JSON : (i + 1) * CHUNK_SIZE_JSON]
        filename = f"usage_events_part_{i+1:03d}.json"
        local_path = f"{OUTPUT_DIR}/usage_events/{filename}"
        
        chunk_df.to_json(local_path, orient='records', date_format='iso', indent=4)
        if adls_client: upload_to_adls(local_path, f"usage_events_landing/{filename}", adls_client)

    print(f"\nKanryou! [Finished!] Pipeline generated and exported successfully.")

# ==========================================
# 3. MAIN PIPELINE
# ==========================================
def main():
    print("Hajimemashou! (Let's begin!) Pipeline initialized.\n")
    users_df = generate_users(NUM_USERS)
    products_df, plans_df = generate_products_and_plans()
    subs_df, payments_df = generate_subs_and_payments(NUM_SUBSCRIPTIONS, users_df, plans_df)
    tickets_df = generate_support_tickets(NUM_TICKETS, subs_df)
    events_df = generate_usage_events(subs_df, products_df)
    keys_df, allocs_df = generate_licenses_and_allocations(subs_df, users_df)

    # Inject anomalies before exporting
    users_df, payments_df, tickets_df, events_df = inject_anomalies(users_df, payments_df, tickets_df, events_df)

    export_and_ingest(users_df, products_df, plans_df, subs_df, payments_df, tickets_df, events_df, keys_df, allocs_df)

if __name__ == "__main__":
    main() 