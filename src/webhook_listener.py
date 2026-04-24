from flask import Flask, request, jsonify
import subprocess
import sys

app = Flask(__name__)
SECRET_TOKEN = "kensho-mock-project-token-2026"

@app.route('/run-ingestion', methods=['POST'])
def run_ingestion():
    auth_header = request.headers.get('Authorization')
    if auth_header != f"Bearer {SECRET_TOKEN}":
        return jsonify({"error": "Unauthorized"}), 401

    combined_output = ""

    try:
        # Suteppu 1: Execute ADLS Upload
        adls_result = subprocess.run(
            [sys.executable, '/home/huyndn3/subscriptions_analytics_project/src/3_adls_upload.py'], 
            capture_output=True, 
            text=True, 
            check=True # Raises CalledProcessError if return code is non-zero
        )
        combined_output += "=== ADLS Upload Phase ===\n" + adls_result.stdout + "\n"

        # Suteppu 2: Execute Database Upload
        db_result = subprocess.run(
            [sys.executable, '/home/huyndn3/subscriptions_analytics_project/src/4_database_upload.py'], 
            capture_output=True, 
            text=True, 
            check=True
        )
        combined_output += "=== Database Upload Phase ===\n" + db_result.stdout

        return jsonify({"status": "success", "output": combined_output}), 200

    except subprocess.CalledProcessError as e:
        # This catches errors from either script 3 or 4 failing.
        # e.cmd[1] will identify exactly which script caused the crash.
        failed_script = e.cmd[1]
        error_msg = f"Execution halted. Script {failed_script} failed.\nError: {e.stderr}"
        
        return jsonify({
            "status": "failed", 
            "error": error_msg, 
            "partial_output": combined_output + e.stdout # Include what succeeded before the crash
        }), 500
        
    except Exception as e:
        # Catch unexpected Flask/Python errors
        return jsonify({"status": "failed", "error": str(e)}), 500

if __name__ == '__main__':
    # Binding to 0.0.0.0 ensures it is reachable if running inside a Docker container
    app.run(host='0.0.0.0', port=8080)