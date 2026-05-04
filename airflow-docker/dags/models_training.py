from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'huyndn3',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 0, # Do not auto-retry heavy ML training without manual inspection
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    dag_id='quarterly_model_training',
    default_args=default_args,
    start_date=datetime(2026, 4, 8),
    # Runs at 00:00 on the first day of every quarter (Jan, Apr, Jul, Oct)
    schedule_interval='0 0 1 */3 *', 
    catchup=False,
    tags=['machine_learning', 'training', 'quarterly'],
) as dag:

    # 1. Gakushu: Churn Prediction Model
    train_churn = DatabricksSubmitRunOperator(
        task_id='train_churn_model',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/machine_learning/01a_ML_Churn_Prediction'
        },
    )

    # 2. Gakushu: MRR Forecasting Model
    train_mrr = DatabricksSubmitRunOperator(
        task_id='train_mrr_model',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/machine_learning/01b_ML_MRR_Forecast'
        },
    )

    # 3. Gakushu: Subscriber Segmentation Model
    train_segmentation = DatabricksSubmitRunOperator(
        task_id='train_segmentation_model',
        databricks_conn_id='databricks_default',
        existing_cluster_id='0429-084440-g8hctqqs',
        notebook_task={
            'notebook_path': '/Workspace/Users/ferrum0404@gmail.com/mockproject/machine_learning/01c_ML_Subscriber_Segmentation'
        },
    )

    # Strict Sequential Execution to prevent cluster resource starvation
    train_churn >> train_mrr >> train_segmentation