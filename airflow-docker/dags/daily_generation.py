from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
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
    dag_id='01_daily_data_generation',
    default_args=default_args,
    start_date=datetime(2024, 4, 1), 
    schedule_interval='@daily',
    catchup=False,
    tags=['production', 'daily_batch', 'generation'],
) as dag:

    # 1. GENERATE data locally as CSVs and .sql files
    trigger_vm_generation = SimpleHttpOperator(
        task_id='trigger_azure_vm_daily_generation',
        http_conn_id='azure_vm_webhook',
        endpoint='run-daily-generation',
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026", "Content-Type": "application/json"},
        data=json.dumps({"target_date": "{{ dag_run.conf.get('target_date', ds) }}"}), 
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # 2. EXECUTE .sql files into the Source Database (Simulating application backend)
    trigger_vm_sql_execution = SimpleHttpOperator(
        task_id='trigger_azure_vm_daily_sql_execution',
        http_conn_id='azure_vm_webhook',
        endpoint='run-daily-sql-execution',
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026", "Content-Type": "application/json"},
        data=json.dumps({"target_date": "{{ dag_run.conf.get('target_date', ds) }}"}), 
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # 3. Trigger the Medallion ingestion pipeline
    trigger_pipeline_dag = TriggerDagRunOperator(
        task_id='trigger_ingestion_and_medallion',
        trigger_dag_id='02_daily_ingestion_and_medallion',
        conf={"target_date": "{{ dag_run.conf.get('target_date', ds) }}"}, 
        wait_for_completion=False 
    )

    # Updated Izon kankei (Dependencies)
    trigger_vm_generation >> trigger_vm_sql_execution #>> trigger_pipeline_dag