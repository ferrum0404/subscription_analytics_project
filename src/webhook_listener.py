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

def execute_script(script_name, script_args=None):
    """
    Centralized function to authenticate and execute Python scripts securely.
    Now supports passing dynamic command-line arguments (script_args).
    """
    if not authenticate_request(request):
        return jsonify({"status": "error", "message": "Unauthorized access denied."}), 401

    script_path = os.path.join(BASE_DIR, script_name)
    
    if not os.path.exists(script_path):
        return jsonify({"status": "error", "message": f"File not found: {script_name}"}), 404

    # Build the command array. Example: ['/path/to/python', '/path/to/script.py', '--date', '2024-04-20']
    command = [VENV_PYTHON, script_path]
    if script_args:
        command.extend(script_args)

    try:
        # Execute the script
        result = subprocess.run(
            command,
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

@app.route('/run-test', methods=['POST'])
def run_generator():
    """Endpoint for Utility DAG: Generates mock CSV and JSON files"""
    return execute_script("helloworld.py")

# ==========================================
# PHASE 1: INITIAL LOAD ENDPOINTS
# ==========================================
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
    """Endpoint for Medallion Initial Load DAG (Executes ADLS ingestion)"""
    return execute_script("3_adls_upload.py")

@app.route('/run-ingestion-db', methods=['POST'])
def run_ingestion_db():
    """Endpoint for Medallion Initial Load DAG (Executes Staging DB ingestion)"""
    return execute_script("4_database_upload.py")


# ==========================================
# PHASE 2: DAILY INCREMENTAL ENDPOINTS
# ==========================================
@app.route('/run-daily-generation', methods=['POST'])
def run_daily_generation():
    """Endpoint for DAG 01: Generates daily incremental data based on target_date"""
    data = request.get_json() or {}
    target_date = data.get("target_date")
    
    if not target_date:
        return jsonify({"status": "error", "message": "Missing 'target_date' in JSON payload"}), 400
        
    return execute_script("1b_daily_generator.py", script_args=["--date", target_date])

@app.route('/run-daily-sql-execution', methods=['POST'])
def run_daily_sql_execution():
    """Endpoint for DAG 01: Executes daily SQL inserts into the Source Database"""
    data = request.get_json() or {}
    target_date = data.get("target_date")
    
    if not target_date:
        return jsonify({"status": "error", "message": "Missing 'target_date' in JSON payload"}), 400
        
    return execute_script("2b_daily_sql_execution.py", script_args=["--date", target_date])

@app.route('/run-daily-upload', methods=['POST'])
def run_daily_upload():
    """Endpoint for DAG 02: Ingests daily data to ADLS2 and Staging DB"""
    data = request.get_json() or {}
    target_date = data.get("target_date")
    
    if not target_date:
        return jsonify({"status": "error", "message": "Missing 'target_date' in JSON payload"}), 400
        
    return execute_script("3b_daily_upload.py", script_args=["--date", target_date])

if __name__ == '__main__':
    # Run Flask securely on port 8080
    app.run(host='0.0.0.0', port=8080)