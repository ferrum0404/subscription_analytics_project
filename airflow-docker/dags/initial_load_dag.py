from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from datetime import datetime, timedelta

# 1. Define default arguments including your Retry / Bekitousei logic
default_args = {
    'owner': 'huyndn3',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# 2. Instantiate the DAG
with DAG(
    'initial_data_load_and_bronze',
    default_args=default_args,
    description='Initial batch load to ADLS2 and trigger Databricks Bronze layer',
    schedule_interval='@once', # This is a one-off initial load
    start_date=datetime(2026, 4, 22),
    catchup=False,
    tags=['ingestion', 'medallion_architecture'],
) as dag:

    # Task 1: Run your existing Python ingestion script on the VM
    # Note: You may need to map your project folder into the Airflow Docker container 
    # to execute it, or use SSHOperator to trigger it on the host VM.
    run_local_ingestion = BashOperator(
        task_id='execute_data_ingester',
        bash_command='python3 /opt/airflow/project/src/2_data_ingester.py', 
    )
    
    # Task 1.5: Run your existing Database ingestion script on the VM
    # Note: You may need to map your project folder into the Airflow Docker container 
    # to execute it, or use SSHOperator to trigger it on the host VM.
    run_local_transfer = BashOperator(
        task_id='execute_database_transfer',
        bash_command='python3 /opt/airflow/project/src/3_database_transfer.py', 
    )

    # Task 2: Trigger the Databricks Bronze Notebook
    # You must provide the exact path to your notebook in Databricks and the cluster ID
    run_databricks_bronze = DatabricksSubmitRunOperator(
    task_id='trigger_bronze_notebook',
    databricks_conn_id='databricks_default',
    existing_cluster_id='0417-030548-8xs7mkd0',
    notebook_task={
        'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/MockProject/01_Ingest_Bronze',
    }
)

    # 3. Define the Pipeline Dependencies (The physical DAG structure)
    run_local_ingestion >> run_local_transfer >> run_databricks_bronze