from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.sensors.external_task import ExternalTaskSensor
from datetime import datetime, timedelta

default_args = {
    'owner': 'huyndn3',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    dag_id='03_monthly_mrr_forecast',
    default_args=default_args,
    start_date=datetime(2026, 4, 8),
    schedule_interval='30 7 1 * *', # Executes at 07:30 on the 1st of every month
    catchup=False,
    tags=['machine_learning', 'monthly_batch', 'forecasting'],
) as dag:

    # 1. Wait for the daily Gold layer to finish processing the previous day's (end of month) data
    wait_for_daily_gold = ExternalTaskSensor(
        task_id='wait_for_end_of_month_gold',
        external_dag_id='02_daily_ingestion_and_medallion',
        external_task_id='aggregate_gold_layer_daily',
        # Adjust this delta based on the exact time difference between the daily and monthly DAG schedules
        execution_delta=timedelta(hours=1, minutes=30), 
        mode='reschedule',
        timeout=3600
    )

    # 2. Databricks ML Inference - MRR
    run_mrr_inference = DatabricksSubmitRunOperator(
        task_id='mrr_inference_monthly',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/machine_learning/02b_Inference_MRR_Monthly'
        },
    )

    # Izon kankei (Dependencies)
    wait_for_daily_gold >> run_mrr_inference