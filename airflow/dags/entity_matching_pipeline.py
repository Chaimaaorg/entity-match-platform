from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'chaimaa',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    'matching_dag',
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    tags=['test_matching']
) as dag:

    data_processing = BashOperator(
        task_id='data_processing',
        bash_command='python3 /app/scripts/processing/data_preparation.py dev'
    )

    matching = BashOperator(
        task_id='matching',
        bash_command='python3 /app/scripts/processing/matcher.py dev'
    )

    data_processing >> matching