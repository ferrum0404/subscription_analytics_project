import os
import json
import time
import random
from datetime import datetime, timezone

# --- Configuration ---
# Where the live JSONL files will be temporarily stored on the VM
STREAM_LANDING_DIR = "/home/huyndn3/subscription_analytics_project/data/streaming_landing"
os.makedirs(STREAM_LANDING_DIR, exist_ok=True)

# Simulation Parameters (Strictly matching 1_data_generator.py)
EVENT_TYPES = ["Login", "content_view", "feature_used", "session_end"]
EVENT_WEIGHTS = [0.15, 0.60, 0.20, 0.05] 
PRODUCT_IDS = [1, 2, 3] # Representing StreamMax, LearnPro, CloudSync
MAX_USERS = 5000 

def generate_telemetry_event():
    """Generates a single randomized JSON event matching the original schema."""
    return {
        # Using a large random integer to prevent ID collisions with the initial batch load
        "event_id": random.randint(10000000, 99999999),
        "user_id": random.randint(1, MAX_USERS),
        "product_id": random.choice(PRODUCT_IDS),
        "event_type": random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0],
        "event_time": datetime.now(timezone.utc).isoformat()
    }

def run_streaming_daemon():
    print(f"Hajimemashou! Starting Real-Time Telemetry Daemon (Original Schema)...")
    print(f"Landing Zone: {STREAM_LANDING_DIR}")
    print("Press Ctrl+C to stop the daemon.\n")
    
    batch_number = 1
    
    try:
        while True:
            # 1. Simulate a variable burst of traffic (10 to 50 events per batch)
            events_in_batch = random.randint(10, 50)
            events = [generate_telemetry_event() for _ in range(events_in_batch)]
            
            # 2. Define the micro-batch filename (using timestamp for unique ordering)
            timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"{STREAM_LANDING_DIR}/events_{timestamp_str}_{batch_number}.jsonl"
            
            # 3. Write as JSONL (One JSON object per line)
            with open(filename, 'w', encoding='utf-8') as f:
                for event in events:
                    f.write(json.dumps(event) + '\n')
                    
            print(f"[{datetime.now().strftime('%H:%M:%S')}] Emitted Batch {batch_number}: {events_in_batch} events -> {os.path.basename(filename)}")
            
            batch_number += 1
            
            # 4. Wait a few seconds before the next burst
            time.sleep(random.uniform(3.0, 7.0))
            
    except KeyboardInterrupt:
        print("\n\nDaemon gracefully shut down. (Otsukaresama deshita!)")

if __name__ == "__main__":
    run_streaming_daemon()