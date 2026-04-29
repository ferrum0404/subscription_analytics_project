from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from datetime import datetime, timedelta

# Default arguments for the DAG
default_args = {
    'owner': 'huyndn3',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0, # Set to 0 for initial load to prevent messy partial state retries
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='02_initial_ingestion_and_medallion',
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule_interval=None, # Strictly run once for initial load
    catchup=False,
    tags=['production', 'initial_load', 'medallion'],
) as dag:

    # 1. Trigger Data Ingestion on Azure VM
    trigger_vm_ingestion_adls2 = SimpleHttpOperator(
        task_id='trigger_azure_vm_ingestion_adls',
        http_conn_id='azure_vm_webhook',
        endpoint='run-ingestion-adls2',
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026"},
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    trigger_vm_ingestion_db = SimpleHttpOperator(
        task_id='trigger_azure_vm_ingestion_db',
        http_conn_id='azure_vm_webhook',
        endpoint='run-ingestion-db',
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026"},
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # 2. Bronze Layer: Raw Data to Delta
    run_bronze = DatabricksSubmitRunOperator(
        task_id='ingest_bronze_layer',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/initial_load/01_Ingest_Bronze',
            'base_parameters': {'run_type': 'initial_load'}
        },
    )

    # 3. Silver Layer: Cleansing, Deduplication, and Formatting
    run_silver = DatabricksSubmitRunOperator(
        task_id='transform_silver_layer',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/initial_load/02_Transform_Silver',
            'base_parameters': {'run_type': 'initial_load'}
        },
    )

    # 4. Gold Layer: Dimensional Modeling and Aggregations
    run_gold = DatabricksSubmitRunOperator(
        task_id='aggregate_gold_layer',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/initial_load/03_Aggregate_Gold',
            'base_parameters': {'run_type': 'initial_load'}
        },
    )

# 5. Databricks Gold Layer - Historical Sentiment Backfill
    run_sentiment_initial = DatabricksSubmitRunOperator(
        task_id='sentiment_inference_initial',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            # Make sure you save a copy of the notebook for initial load without the target_date filter
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/initial_load/04_Sentiment_Analysis_Tickets_Initial',
            'base_parameters': {'run_type': 'initial_load'}
        },
    )

    # Define strict Izon kankei (dependencies)
    trigger_vm_ingestion_adls2 >> trigger_vm_ingestion_db >> run_bronze >> run_silver >> [run_gold, run_sentiment_initial]