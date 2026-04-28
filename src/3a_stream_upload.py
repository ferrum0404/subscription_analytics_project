import os
import time
from dotenv import load_dotenv
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from azure.storage.filedatalake import DataLakeServiceClient

# --- Configuration & Authentication ---
load_dotenv()

# Local monitoring directory
STREAM_LANDING_DIR = "/home/huyndn3/subscription_analytics_project/data/streaming_landing"
os.makedirs(STREAM_LANDING_DIR, exist_ok=True)

# Azure Data Lake configuration
ADLS_CONNECTION_STRING = os.getenv("ADLS_CONNECTION_STRING")
CONTAINER_NAME = "staging"
CLOUD_STREAMING_PATH = "streaming/usage_events"

if not ADLS_CONNECTION_STRING:
    raise ValueError("Critical Error: ADLS_CONNECTION_STRING is missing from .env")

# Authenticate using the Connection String (Matches 3_adls_upload.py)
try:
    service_client = DataLakeServiceClient.from_connection_string(ADLS_CONNECTION_STRING)
    file_system_client = service_client.get_file_system_client(file_system=CONTAINER_NAME)
    print("ADLS2 Client connected successfully using Connection String.")
except Exception as e:
    raise ConnectionError(f"ADLS2 connection failed: {e}")

def wait_for_file_to_finish_writing(file_path):
    """Ensures the OS has finished writing to the file before we attempt to upload it."""
    historical_size = -1
    while True:
        try:
            current_size = os.path.getsize(file_path)
            if current_size == historical_size and current_size > 0:
                return True # File size is stable, safe to upload
            historical_size = current_size
            time.sleep(0.5)
        except FileNotFoundError:
            return False # File disappeared before we could upload it

def upload_to_adls(local_file_path):
    """Uploads the file to Azure and deletes the local copy."""
    filename = os.path.basename(local_file_path)
    cloud_path = f"{CLOUD_STREAMING_PATH}/{filename}"
    
    if not wait_for_file_to_finish_writing(local_file_path):
        return

    print(f"[{time.strftime('%H:%M:%S')}] Snapped: {filename}. Uploading to ADLS2...")
    
    try:
        # Create the file client and upload
        file_client = file_system_client.get_file_client(cloud_path)
        with open(local_file_path, "rb") as data:
            file_client.upload_data(data, overwrite=True)
            
        print(f"  -> Upload successful. Deleting local file: {filename}")
        os.remove(local_file_path)
        
    except Exception as e:
        print(f"  -> Critical Error uploading {filename}: {e}")

# --- Watchdog Event Handler ---
class StreamingEventHandler(FileSystemEventHandler):
    def on_created(self, event):
        # We only care about new .jsonl files, ignore directories
        if not event.is_directory and event.src_path.endswith('.jsonl'):
            upload_to_adls(event.src_path)

def run_watchdog():
    print("\nStarting ADLS2 Watchdog Daemon...")
    print(f"Monitoring: {STREAM_LANDING_DIR}")
    print(f"Target: staging container -> {CLOUD_STREAMING_PATH}")
    print("Press Ctrl+C to stop.\n")

    event_handler = StreamingEventHandler()
    observer = Observer()
    observer.schedule(event_handler, path=STREAM_LANDING_DIR, recursive=False)
    observer.start()

    try:
        while True:
            time.sleep(1) # Keep the main thread alive while observer runs in background
    except KeyboardInterrupt:
        print("\n\nWatchdog gracefully shut down. (Otsukaresama deshita!)")
        observer.stop()
    observer.join()

if __name__ == "__main__":
    run_watchdog()