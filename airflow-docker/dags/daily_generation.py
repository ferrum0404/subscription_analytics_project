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

    # 1. Trigger VM to GENERATE yesterday's data locally (1b_daily_generator.py)
    trigger_vm_generation = SimpleHttpOperator(
        task_id='trigger_azure_vm_daily_generation',
        http_conn_id='azure_vm_webhook',
        endpoint='run-daily-generation', # We will need a specific Flask endpoint for generation
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026", "Content-Type": "application/json"},
        data=json.dumps({"target_date": "{{ ds }}"}),
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # 2. Automatically trigger the Ingestion & Medallion DAG upon successful generation
    trigger_pipeline_dag = TriggerDagRunOperator(
        task_id='trigger_ingestion_and_medallion',
        trigger_dag_id='02_daily_ingestion_and_medallion',
        conf={"target_date": "{{ ds }}"}, 
        wait_for_completion=False 
    )

    # Izon kankei (Dependencies)
    trigger_vm_generation >> trigger_pipeline_dag