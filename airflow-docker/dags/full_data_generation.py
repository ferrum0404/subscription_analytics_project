from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime, timedelta

# Default arguments for the utility DAG
default_args = {
    'owner': 'huyndn3',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

# Define the DAG
with DAG(
    dag_id='01_initial_data_generation',
    default_args=default_args,
    start_date=datetime(2026, 4, 8),
    schedule_interval='@once',
    catchup=False,
    tags=['data', 'initial', 'generation'],
) as dag:

    # 1. Trigger Data Generator Script (1_data_generator.py)
    run_data_generator = SimpleHttpOperator(
        task_id='trigger_python_data_generator',
        http_conn_id='azure_vm_webhook',
        endpoint='run-generator', 
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026"},
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # 2. Trigger SQL Execution Script (2_sql_execution.py)
    run_sql_execution = SimpleHttpOperator(
        task_id='trigger_sql_db_seeding',
        http_conn_id='azure_vm_webhook',
        endpoint='run-sql-execution', 
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026"},
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    trigger_pipeline_dag = TriggerDagRunOperator(
        task_id='trigger_ingestion_and_medallion',
        trigger_dag_id='02_initial_ingestion_and_medallion',
        conf={"target_date": "{{ ds }}"}, 
        wait_for_completion=False 
    )

    # Define strict Junban (sequence)
    run_data_generator >> run_sql_execution >> trigger_pipeline_dag