from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'huyndn3',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=2),
}

with DAG(
    dag_id='00_local_connect_to_vm_and_databricks',
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['infrastructure', 'test'],
) as dag:

    # Task: Test Azure VM Connection
    trigger_vm_ingestion = SimpleHttpOperator(
        task_id='trigger_azure_vm_ingestion',
        http_conn_id='azure_vm_webhook',
        endpoint='run-sql-execution',
        method='POST',
        headers={"Authorization": "Bearer kensho-mock-project-token-2026"},
        response_check=lambda response: response.json().get("status") == "success",
        log_response=True
    )

    # Task: Test Databricks Connection using an Existing Cluster
    test_databricks = DatabricksSubmitRunOperator(
        task_id='test_databricks_connection',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0423-091517-fba0ezs4',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/Airflow_Test',
        },
    )

    # Define execution order
    trigger_vm_ingestion >> test_databricks