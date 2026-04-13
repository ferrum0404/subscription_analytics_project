import pandas as pd
import random
from faker import Faker
from datetime import date
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
import os

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
fake = Faker()
Faker.seed(42)  # For reproducibility
random.seed(42)

# Target volumes for Sprint 1 (Testing phase)
NUM_USERS = 5000
NUM_SUBSCRIPTIONS = 5000
NUM_TICKETS = 500
OUTPUT_DIR = "..\data\mock_data_export"

# ==========================================
# GENERATOR FUNCTIONS
# ==========================================

def generate_users(n):
    """Generates the dimensional user data."""
    print(f"Generating {n} Users...")
    users = []
    for user_id in range(1, n + 1):
        users.append({
            "user_id": user_id,
            "country": fake.country(),
            "acquisition_channel": random.choice(["Organic", "Paid Ads", "Referral", "Social Media"]),
            "signup_date": fake.date_between(start_date='-3y', end_date='today')
        })
    return pd.DataFrame(users)

def generate_products_and_plans():
    """Generates static product and pricing plan dimensions."""
    print("Generating Products and Plans...")
    products = [
        {"product_id": 1, "name": "StreamMax", "category": "Streaming"},
        {"product_id": 2, "name": "LearnPro", "category": "E-Learning"},
        {"product_id": 3, "name": "CloudSync", "category": "Cloud Tools"}
    ]
    
    plans = [
        {"plan_id": 1, "product_id": 1, "tier": "Basic", "billing_cycle": "Monthly", "price": 9.99},
        {"plan_id": 2, "product_id": 1, "tier": "Premium", "billing_cycle": "Annual", "price": 99.99},
        {"plan_id": 3, "product_id": 2, "tier": "Basic", "billing_cycle": "Monthly", "price": 14.99},
        {"plan_id": 4, "product_id": 3, "tier": "Enterprise", "billing_cycle": "Annual", "price": 499.99}
    ]
    return pd.DataFrame(products), pd.DataFrame(plans)

def generate_support_tickets(n, subs_df):
    """Generates support tickets with sentiment perfectly correlated to churn."""
    print(f"Generating {n} Support Tickets with Sentiment Correlation...")
    tickets = []
    
    # Categorize text for Azure NLP Sentiment Analysis
    negative_texts = [
        "I was overcharged on my last billing cycle.",
        "The app keeps crashing when I try to log in.",
        "Terrible service, I want a refund immediately!",
        "I want to cancel my subscription, this is too hard to use."
    ]
    positive_neutral_texts = [
        "How do I upgrade to the Enterprise tier?",
        "Great platform, just having a minor issue with my profile picture.",
        "Can I add more seats to my license?",
        "Where can I find the billing history?"
    ]

    # Sample subscriptions to assign tickets to
    sampled_subs = subs_df.sample(n=min(n, len(subs_df)), replace=True).to_dict('records')
    
    for ticket_id, sub in enumerate(sampled_subs, 1):
        user_id = sub['user_id']
        status = sub['status']
        start_date = sub['start_date']
        end_date = sub['end_date'] if pd.notnull(sub['end_date']) else date.today()
        
        # --- ML Sentiment Pattern ---
        if status == 'cancelled':
            text = random.choice(negative_texts)
            category = random.choice(["billing", "technical", "cancellation"])
            # The angry ticket happens 1 to 15 days before they cancel
            ticket_date = end_date - timedelta(days=random.randint(1, 15))
            # Ensure ticket_date isn't before start_date
            ticket_date = max(start_date, ticket_date) 
        else:
            text = random.choice(positive_neutral_texts)
            category = random.choice(["general", "feedback", "technical"])
            # Random date during their active period
            days_active = (end_date - start_date).days
            ticket_date = start_date + timedelta(days=random.randint(0, max(0, days_active)))

        tickets.append({
            "ticket_id": ticket_id,
            "user_id": user_id,
            "category": category,
            "description": text,
            "status": random.choice(["Open", "Closed"]),
            "created_date": ticket_date
        })
        
    return pd.DataFrame(tickets)

def generate_subs_and_payments(num_subs, users_df, plans_df):
    """Generates highly correlated subscriptions and their resulting payments."""
    print(f"Generating {num_subs} Subscriptions and mapping Payments...")
    
    users_list = users_df['user_id'].tolist()
    plan_list = plans_df['plan_id'].tolist()
    
    user_signup_dict = dict(zip(users_df['user_id'], pd.to_datetime(users_df['signup_date']).dt.date))
    plan_dict = plans_df.set_index('plan_id').to_dict('index')
    
    subscriptions = []
    payments = []
    payment_id_counter = 1
    today = date.today()
    
    for sub_id in range(1, num_subs + 1):
        user_id = random.choice(users_list)
        plan_id = random.choice(plan_list)
        plan_details = plan_dict[plan_id]
        
        user_signup = user_signup_dict[user_id]
        start_date = fake.date_between_dates(date_start=user_signup, date_end=today)
        
        status = random.choices(
            ['active', 'cancelled', 'expired', 'trial'], 
            weights=[0.60, 0.25, 0.10, 0.05], k=1)[0]
        
        if status in ['cancelled', 'expired']:
            end_date = fake.date_between_dates(date_start=start_date, date_end=today)
        elif status == 'trial':
            end_date = start_date + relativedelta(days=14)
        else:
            end_date = None 
            
        subscriptions.append({
            "subscription_id": sub_id,
            "user_id": user_id,
            "plan_id": plan_id,
            "status": status,
            "start_date": start_date,
            "end_date": end_date
        })
        
        if status == 'trial':
            continue 
            
        current_payment_date = start_date
        billing_cycle = plan_details['billing_cycle']
        price = plan_details['price']
        cutoff_date = end_date if end_date else today
        
        while current_payment_date <= cutoff_date:
            payment_status = "successful"
            
            # ML Feature: Make the last payment before cancellation fail
            is_last_payment_before_cancel = (status == 'cancelled') and \
                ((billing_cycle == 'Monthly' and current_payment_date + relativedelta(months=1) > cutoff_date) or \
                 (billing_cycle == 'Annual' and current_payment_date + relativedelta(years=1) > cutoff_date))
            
            if is_last_payment_before_cancel or random.random() < 0.02:
                payment_status = "failed"
            
            payments.append({
                "payment_id": payment_id_counter,
                "subscription_id": sub_id,
                "user_id": user_id,
                "amount": price,
                "currency": "USD", 
                "status": payment_status,
                "payment_date": current_payment_date
            })
            
            payment_id_counter += 1
            if billing_cycle == 'Monthly':
                current_payment_date += relativedelta(months=1)
            elif billing_cycle == 'Annual':
                current_payment_date += relativedelta(years=1)

    return pd.DataFrame(subscriptions), pd.DataFrame(payments)

def generate_usage_events(subs_df, products_df):
    """Generates usage events with a built-in churn correlation pattern for ML."""
    print("Generating Usage Events (simulating behavioral churn patterns)...")
    
    events = []
    event_id_counter = 1
    today = date.today()
    
    products_list = products_df['product_id'].tolist()
    event_types = ["Login", "content_view", "feature_used", "session_end"]
    
    # We iterate through the generated subscriptions to ensure events match the user's timeline
    for _, sub in subs_df.iterrows():
        user_id = sub['user_id']
        status = sub['status']
        start_date = sub['start_date']
        
        # Determine the active window
        if pd.notnull(sub['end_date']):
            end_date = sub['end_date']
        else:
            end_date = today
            
        days_active = (end_date - start_date).days
        if days_active <= 0:
            continue
            
        # Simulate 1 to 3 events per day active (scaled down for local testing)
        num_user_events = days_active * random.randint(1, 3)
        
        # Cap events per user so the script doesn't take 10 minutes to run
        if num_user_events > 300:
            num_user_events = 300

        for _ in range(num_user_events):
            # --- THE AZURE ML CHURN PATTERN ---
            if status == 'cancelled':
                # For churning users: 85% of their activity happens in the first 70% of their subscription time
                # This creates a steep "activity drop-off" feature right before they cancel.
                if random.random() < 0.85:
                    active_days = random.randint(0, int(days_active * 0.70))
                else:
                    active_days = random.randint(int(days_active * 0.70), days_active)
            else:
                # For active/trial users: Uniform random activity across their whole timeline
                active_days = random.randint(0, days_active)
                
            event_date = start_date + timedelta(days=active_days)
            
            # Add a random time of day to the date
            event_time = datetime.combine(event_date, datetime.min.time()) + \
                         timedelta(hours=random.randint(0, 23), minutes=random.randint(0, 59))
            
            events.append({
                "event_id": event_id_counter,
                "user_id": user_id,
                "product_id": random.choice(products_list),
                # Weight the events: mostly viewing content, occasional logins/session ends
                "event_type": random.choices(event_types, weights=[0.15, 0.60, 0.20, 0.05])[0],
                "event_time": event_time
            })
            
            event_id_counter += 1

    events_df = pd.DataFrame(events)
    # Sort by time so the log file looks realistic!
    events_df = events_df.sort_values(by='event_time').reset_index(drop=True)
    return events_df

def generate_licenses_and_allocations(subs_df, users_df):
    """Generates B2B licenses ensuring allocations never exceed max_seats."""
    print("Generating B2B License Keys and Allocations...")
    
    # We simulate B2B by picking a subset of active subscriptions
    b2b_subs = subs_df[subs_df['status'] == 'active'].sample(frac=0.10, random_state=42)
    
    license_keys = []
    allocations = []
    license_id_counter = 1
    allocation_id_counter = 1
    
    all_users = users_df['user_id'].tolist()
    
    for _, sub in b2b_subs.iterrows():
        sub_id = sub['subscription_id']
        max_seats = random.choice([5, 10, 20, 50])
        
        license_keys.append({
            "license_id": license_id_counter,
            "subscription_id": sub_id,
            "key_string": fake.uuid4(),
            "max_seats": max_seats
        })
        
        # Data Quality Rule: Active seats must be <= max_seats
        num_allocated = random.randint(1, max_seats) 
        allocated_users = random.sample(all_users, num_allocated)
        
        for u_id in allocated_users:
            allocations.append({
                "allocation_id": allocation_id_counter,
                "license_id": license_id_counter,
                "user_id": u_id,
                "activation_date": sub['start_date'] + timedelta(days=random.randint(0, 5)),
                "deactivation_date": None, # Still active
                "status": "active"
            })
            allocation_id_counter += 1
            
        license_id_counter += 1
        
    return pd.DataFrame(license_keys), pd.DataFrame(allocations)

# ==========================================
# MAIN EXECUTION PIPELINE
# ==========================================
def main():
    print("Hajimemashou! (Let's begin!) Pipeline initialized.\n")
    
    # 1. Ensure output directory exists
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # 2. Generate Independent Dimensions
    users_df = generate_users(NUM_USERS)
    products_df, plans_df = generate_products_and_plans()

    # 3. Generate Dependent Facts (Pass dimensions directly)
    subs_df, payments_df = generate_subs_and_payments(NUM_SUBSCRIPTIONS, users_df, plans_df)
    tickets_df = generate_support_tickets(NUM_TICKETS, subs_df)
    
    # NEW: Generate usage events based on the subscriptions we just created
    events_df = generate_usage_events(subs_df, products_df)
    keys_df, allocs_df = generate_licenses_and_allocations(subs_df, users_df)

    # 4. Export all files
    print("\nExporting files to staging directory...")
    
    # -> To Azure SQL Staging
    products_df.to_csv(f"{OUTPUT_DIR}/products_seed.csv", index=False)
    plans_df.to_csv(f"{OUTPUT_DIR}/plans_seed.csv", index=False)
    keys_df.to_csv(f"{OUTPUT_DIR}/license_keys.csv", index=False)
    
    # -> To ADLS2 Staging (CSV)
    users_df.to_csv(f"{OUTPUT_DIR}/users.csv", index=False)
    tickets_df.to_csv(f"{OUTPUT_DIR}/support_tickets.csv", index=False)
    subs_df.to_csv(f"{OUTPUT_DIR}/subscriptions.csv", index=False)
    payments_df.to_csv(f"{OUTPUT_DIR}/payments.csv", index=False)
    allocs_df.to_csv(f"{OUTPUT_DIR}/license_allocations.csv", index=False)
    
    # -> To ADLS2 Staging (JSON format, as per your architecture diagram!)
    # Using 'records' orientation to make it a standard JSON array of objects
    events_df.to_json(f"{OUTPUT_DIR}/usage_events.json", orient='records', date_format='iso', indent=4)

    print(f"\nKanryou! (Finished!) Pipeline generated:")
    print(f"- {len(payments_df)} Payments")
    print(f"- {len(events_df)} Usage Events formatted as JSON")

if __name__ == "__main__":
    main()