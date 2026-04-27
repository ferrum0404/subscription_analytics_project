from flask import Flask, request, jsonify
import subprocess
import os

app = Flask(__name__)

# --- Configuration & Anzensei (Security) ---
# In a production environment, this token MUST be loaded from .env
AUTH_TOKEN = "kensho-mock-project-token-2026"
BASE_DIR = "/home/huyndn3/subscription_analytics_project/src"
VENV_PYTHON = "/home/huyndn3/mock_venv/bin/python"

def authenticate_request(req):
    """Validates the Bearer token from the incoming HTTP request."""
    auth_header = req.headers.get("Authorization")
    if not auth_header or not auth_header.startswith("Bearer "):
        return False
    token = auth_header.split(" ")[1]
    return token == AUTH_TOKEN

def execute_script(script_name):
    """
    Centralized function to authenticate and execute Python scripts securely.
    Captures standard output and standard error for Airflow logs.
    """
    if not authenticate_request(request):
        return jsonify({"status": "error", "message": "Unauthorized access denied."}), 401

    script_path = os.path.join(BASE_DIR, script_name)
    
    if not os.path.exists(script_path):
        return jsonify({"status": "error", "message": f"File not found: {script_name}"}), 404

    try:
        # Execute the script as a blocking subprocess
        result = subprocess.run(
            [VENV_PYTHON, script_path],
            cwd=BASE_DIR,
            capture_output=True,
            text=True,
            check=True
        )
        return jsonify({
            "status": "success",
            "message": f"{script_name} executed successfully.",
            "output": result.stdout
        }), 200
        
    except subprocess.CalledProcessError as e:
        # Capture the failure state exactly as it occurred for Gen'in Kyuumei (Root Cause Analysis)
        return jsonify({
            "status": "failed",
            "error": "Script execution halted.",
            "partial_output": e.stdout,
            "stderr": e.stderr
        }), 500

# --- Webhook Endpoints ---
@app.route('/run-generator', methods=['POST'])
def run_generator():
    """Endpoint for Utility DAG: Generates mock CSV and JSON files"""
    return execute_script("1_data_generator.py")

@app.route('/run-sql-execution', methods=['POST'])
def run_sql_execution():
    """Endpoint for Utility DAG: Seeds the raw Azure SQL Database"""
    return execute_script("2_sql_execution.py")

@app.route('/run-ingestion-adls2', methods=['POST'])
def run_ingestion_adls2():
    """Endpoint for Medallion Initial Load DAG (Executes ADLS and Staging DB ingestion)"""
    return execute_script("3_adls_upload.py")

@app.route('/run-ingestion-db', methods=['POST'])
def run_ingestion_db():
    """Endpoint for Medallion Initial Load DAG (Executes ADLS and Staging DB ingestion)"""
    return execute_script("4_database_upload.py")

if __name__ == '__main__':
    # Listen on all public IPs for the VM on port 8080
    app.run(host='0.0.0.0', port=8080)