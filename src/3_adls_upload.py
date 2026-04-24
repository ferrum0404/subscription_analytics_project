import os
from pathlib import Path
from azure.storage.filedatalake import DataLakeServiceClient # type: ignore
from dotenv import load_dotenv # pyright: ignore[reportMissingImports]

# ==========================================
# CONFIGURATION & SETUP
# ==========================================
load_dotenv()

# ADLS Config
ADLS_CONNECTION_STRING = os.getenv("ADLS_CONNECTION_STRING")
FILE_SYSTEM_NAME = "staging"
OUTPUT_DIR = "/home/huyndn3/subscription_analytics_project/data/mock_data_export"

# ==========================================
# ADLS INGESTION FUNCTIONS
# ==========================================
def get_adls_client() -> DataLakeServiceClient:
    if not ADLS_CONNECTION_STRING:
        raise ValueError("ADLS_CONNECTION_STRING missing. Cannot proceed with ADLS ingestion.")
    try:
        client = DataLakeServiceClient.from_connection_string(ADLS_CONNECTION_STRING)
        print("ADLS2 Client connected successfully.\n")
        return client
    except Exception as e:
        raise ConnectionError(f"ADLS2 connection failed: {e}")

def upload_to_adls(local_path: str, adls_path: str, service_client: DataLakeServiceClient):
    try:
        file_client = service_client.get_file_system_client(FILE_SYSTEM_NAME).get_file_client(adls_path)
        with open(local_path, "rb") as data:
            file_client.upload_data(data, overwrite=True)
        print(f"  -> Uploaded: {adls_path}")
    except Exception as e:
        print(f"  -> Failed ADLS upload for {local_path}: {e}")

def ingest_adls_data():
    print("--- ADLS2 Datalake Ingestion ---")
    client = get_adls_client()
    base_dir = Path(OUTPUT_DIR)
    
    if not base_dir.exists():
        print(f"Warning: Staging directory {OUTPUT_DIR} does not exist. Skipping ADLS upload.")
        return

    # Standard CSV Files
    for file in ["users.csv", "support_tickets.csv"]:
        local_path = base_dir / file
        if local_path.exists():
            upload_to_adls(str(local_path), f"csv_landing/{file}", client)

    # Partitioned CSV Files
    for folder in ["subscriptions_partitioned", "payments_partitioned"]:
        folder_path = base_dir / folder
        if folder_path.exists():
            base_name = folder.replace("_partitioned", "")
            for root, _, files in os.walk(folder_path):
                for file in files:
                    if file.endswith(".csv"):
                        local_file = Path(root) / file
                        relative_path = local_file.relative_to(folder_path)
                        adls_path = f"csv_landing/{base_name}/{relative_path.as_posix()}"
                        upload_to_adls(str(local_file), adls_path, client)

    # Usage Events (JSON)
    json_folder = base_dir / "usage_events"
    if json_folder.exists():
        for root, _, files in os.walk(json_folder):
            for file in files:
                if file.endswith(".json"):
                    local_file = Path(root) / file
                    relative_path = local_file.relative_to(json_folder)
                    adls_path = f"usage_events_landing/{relative_path.as_posix()}"
                    upload_to_adls(str(local_file), adls_path, client)

def main():
    print("Initiating ADLS2 Ingestion Pipeline...")
    try:
        ingest_adls_data()
        print("\nKanryou! [Finished!] ADLS2 ingestion complete.")
    except Exception as e:
        print(f"\nPipeline halted due to critical error: {e}")

if __name__ == "__main__":
    main()