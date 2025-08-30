# airflow_project/dags/krx.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

from economy_function.krx_to_postgresql import run_krx_to_postgresql  

# DAG 기본 설정
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='economy_krx',
    default_args=default_args,
    description='Update KRX info daily at 5 AM KST',
    schedule='0 20 * * *',  # UTC 20:00 = KST 5:00
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['economy', 'krx', 'update'],
) as dag:
    
    task_fetch_and_upsert = PythonOperator(
        task_id='fetch_and_upsert_krx',
        python_callable=run_krx_to_postgresql
    )

    task_fetch_and_upsert
