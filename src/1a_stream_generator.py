import os
import json
import time
import random
import uuid
from datetime import datetime, timezone

# --- Configuration ---
# Where the live JSONL files will be temporarily stored on the VM
STREAM_LANDING_DIR = "/home/huyndn3/subscription_analytics_project/data/streaming_landing"
os.makedirs(STREAM_LANDING_DIR, exist_ok=True)

# Simulation Parameters
EVENT_TYPES = ["Login", "content_view", "feature_used", "logout", "error"]
EVENT_WEIGHTS = [0.15, 0.50, 0.30, 0.04, 0.01] # Most events are content views and feature usage
DEVICE_TYPES = ["Desktop", "Mobile", "Tablet"]
MAX_USERS = 5000 # Adjust this to match the approximate number of users generated in Phase 1

def generate_telemetry_event():
    """Generates a single randomized JSON event representing a user action."""
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.randint(1, MAX_USERS),
        "event_type": random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0],
        "device_type": random.choice(DEVICE_TYPES),
        "event_time": datetime.now(timezone.utc).isoformat(),
        "session_id": str(uuid.uuid4())[:8] # Simplified session tracking
    }

def run_streaming_daemon():
    print(f"Hajimemashou! Starting Real-Time Telemetry Daemon...")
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