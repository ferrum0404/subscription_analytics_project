from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from datetime import datetime, timedelta
import json

default_args = {
    'owner': 'huyndn3',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='02_daily_ingestion_and_medallion',
    default_args=default_args,
    start_date=datetime(2024, 4, 1),
    schedule_interval=None, # Triggered ONLY by the generation DAG
    catchup=False,
    tags=['production', 'daily_batch', 'pipeline'],
) as dag:

    # 1. Trigger VM to INGEST (upload) the generated data to ADLS2 and Azure SQL
    trigger_vm_ingestion = SimpleHttpOperator(
        task_id='trigger_azure_vm_daily_upload',
        http_conn_id='azure_vm_webhook',
        endpoint='run-daily-upload', # We will need a specific Flask endpoint for uploading
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026", "Content-Type": "application/json"},
        data=json.dumps({"target_date": "{{ dag_run.conf['target_date'] }}"}),
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # 2. Databricks Bronze Layer (Append mode)
    run_bronze = DatabricksSubmitRunOperator(
        task_id='ingest_bronze_layer_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0423-091517-fba0ezs4',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/daily_load/01a_Ingest_Bronze_Daily',
            'base_parameters': {'run_type': 'daily_incremental', 'target_date': '{{ dag_run.conf["target_date"] }}'}
        },
    )

    # 3. Databricks Silver Layer (MERGE INTO mode)
    run_silver = DatabricksSubmitRunOperator(
        task_id='transform_silver_layer_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0423-091517-fba0ezs4',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/daily_load/02a_Transform_Silver_Daily',
            'base_parameters': {'run_type': 'daily_incremental'}
        },
    )

    # 4. Databricks Gold Layer (Aggregation mode)
    run_gold = DatabricksSubmitRunOperator(
        task_id='aggregate_gold_layer_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0423-091517-fba0ezs4',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/daily_load/03a_Aggregate_Gold_Daily',
            'base_parameters': {'run_type': 'daily_incremental'}
        },
    )

    # Izon kankei (Dependencies)
    trigger_vm_ingestion >> run_bronze >> run_silver >> run_gold