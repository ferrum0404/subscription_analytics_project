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
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    dag_id='02_daily_ingestion_and_medallion',
    default_args=default_args,
    start_date=datetime(2026, 4, 8),
    schedule_interval='30 6 * * *',
    catchup=False,
    tags=['data', 'daily_batch', 'pipeline'],
) as dag:

    # 1. Trigger VM to INGEST (upload) the generated data to ADLS2 and Azure SQL
    trigger_vm_upload = SimpleHttpOperator(
        task_id='trigger_azure_vm_daily_upload',
        http_conn_id='azure_vm_webhook',
        endpoint='run-daily-upload',
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026", "Content-Type": "application/json"},
        data=json.dumps({"target_date": "{{ dag_run.conf.get('target_date', ds) }}"}),
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # 2A. Databricks Bronze Layer - BATCH (Append mode)
    run_bronze_batch = DatabricksSubmitRunOperator(
        task_id='ingest_bronze_layer_batch_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/incremental_load/01a_Ingest_Bronze_Daily',
            # Strictly passing target_date for Bekitousei
            'base_parameters': {'run_type': 'daily_incremental', 'target_date': '{{ dag_run.conf.get("target_date", ds) }}'}
        },
    )

    # 2B. Databricks Bronze Layer - STREAMING (AvailableNow mode)
    run_bronze_stream = DatabricksSubmitRunOperator(
        task_id='ingest_bronze_layer_stream_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/incremental_load/01b_Stream_Ingest_Usage',
            # Even if the stream notebook doesn't strictly filter by target_date, it's best practice to pass it for logging
            'base_parameters': {'run_type': 'daily_incremental', 'target_date': '{{ dag_run.conf.get("target_date", ds) }}'}
        },
    )

    # 3. Databricks Silver Layer (MERGE INTO mode)
    run_silver = DatabricksSubmitRunOperator(
        task_id='transform_silver_layer_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/incremental_load/02a_Transform_Silver_Daily',
            # Fixed: Now passing target_date!
            'base_parameters': {'run_type': 'daily_incremental', 'target_date': '{{ dag_run.conf.get("target_date", ds) }}'}
        },
    )

    # 4. Databricks Gold Layer (Aggregation mode)
    run_gold = DatabricksSubmitRunOperator(
        task_id='aggregate_gold_layer_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/incremental_load/03a_Aggregate_Gold_Daily',
            # Fixed: Now passing target_date!
            'base_parameters': {'run_type': 'daily_incremental', 'target_date': '{{ dag_run.conf.get("target_date", ds) }}'}
        },
    )

    # 5A. Databricks Gold Layer - Sentiment Inference
    run_sentiment_daily = DatabricksSubmitRunOperator(
        task_id='sentiment_inference_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/incremental_load/04_Sentiment_Analysis_Tickets',
            # Strictly passing target_date to ensure we only score today's tickets
            'base_parameters': {'run_type': 'daily_incremental', 'target_date': '{{ dag_run.conf.get("target_date", ds) }}'}
        },
    )

    # 5B. Databricks ML Inference - Churn
    run_churn_inference = DatabricksSubmitRunOperator(
        task_id='churn_inference_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/machine_learning/02a_Inference_Churn_Daily',
            'base_parameters': {'target_date': '{{ dag_run.conf.get("target_date", ds) }}'}
        },
    )

    # 5C. Databricks ML Inference - Segmentation
    run_segmentation_inference = DatabricksSubmitRunOperator(
        task_id='segmentation_inference_daily',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/machine_learning/02c_Inference_Segmentation_Daily',
            'base_parameters': {'target_date': '{{ dag_run.conf.get("target_date", ds) }}'}
        },
    )

    # Izon kankei (Dependencies): Parallel Bronze and Parallel Gold Execution
    trigger_vm_upload >> [run_bronze_batch, run_bronze_stream] >> run_silver >> [run_gold, run_sentiment_daily] >> run_churn_inference >> run_segmentation_inference