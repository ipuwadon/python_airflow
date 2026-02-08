from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import logging

def hello_task():
    print("Hello Airflow, it works")
    logging.info("Hello Airflow, it works with logging!")


with DAG(
    dag_id="hello_airflow",
    start_date=datetime(2026, 2, 7),
    schedule_interval="@daily",
    catchup=False,
) as dag:
    task1 = PythonOperator(
        task_id="say_hello",
        python_callable=hello_task,
    )