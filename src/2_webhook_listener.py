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

    try:
        result = subprocess.run(
            [sys.executable, '2_data_ingester.py'], 
            capture_output=True, 
            text=True, 
            check=True
        )
        return jsonify({"status": "success", "output": result.stdout}), 200
    except subprocess.CalledProcessError as e:
        return jsonify({"status": "failed", "error": e.stderr}), 500
    except Exception as e:
        # Catch Flask/Python errors and return as JSON
        return jsonify({"status": "failed", "error": str(e)}), 500

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8080)
