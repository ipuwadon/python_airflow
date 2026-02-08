from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from datetime import datetime, timedelta
import requests
import logging
import os

def extract_gold_price(**context):
    current_date = context["ds"] #Airflow provides YYYY-MM-DD
    prev_date = (datetime.strptime(current_date, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")
    #current_date = "2026-02-06"
    #prev_date = "2026-02-05"
    base_url = "http://myservices:8000/gold/get_price"

    current_repo = requests.get(f"{base_url}?date={current_date}")
    prev_repo = requests.get(f"{base_url}?date={prev_date}")

    current_data = current_repo.json()
    prev_data = prev_repo.json()

    logging.info(f"Current: {current_data}")
    logging.info(f"Previous: {prev_data}")

    if not current_data.get("price"):
        logging.warning(f"No current price found for {current_date}")
    if not prev_data.get("price"):
        logging.warning(f"No previous price found for {prev_date}")

    return {
        "current": current_data or {"price": None}, 
        "previous": prev_data or {"price": None}
    }

def transform_gold_price(**context):
    data = context['ti'].xcom_pull(task_ids='extract')
    current_price = data["current"]["price"]
    prev_price = data["previous"]["price"]

    if current_price is None or prev_price is None:
        return {
            "status": "incompleted",
            "current_usd": current_price,
            "previous_usd": prev_price,
            "message": "Missing price data, cannot calculate change"
        }
    
    current_price = float(current_price)
    prev_price = float(prev_price)

    diff = current_price - prev_price
    pct_change = (diff / prev_price) * 100 if prev_price else 0

    rate = float(os.getenv("USD_TO_THB", "35"))
    current_thb = current_price * rate
    prev_thb = prev_price * rate
    diff_thb = diff * rate

    result = {
        "current_usd": current_price,
        "previous_usd": prev_price,
        "diff_usd": diff,
        "pct_change": pct_change,
        "current_thb": current_thb,
        "previous_thb": prev_thb,
        "diff_thb": diff_thb,
    }

    logging.info(f"Transformed result: {result}")
    return result

def load_gold_price(**context):
    result = context['ti'].xcom_pull(task_ids='transform')
    recipient = os.getenv("REPORT_EMAIL", "ipuwadon@gmail.com")

    subject = "Daily Gold Price Report"

    if result.get("status") == "incomplete":
        subject = "Daily Gold Price Report Incomplete"

        body = f"""
        Gold Price Report:
        Current: {result['current_usd']}
        Previous: {result['previous_usd']}
        Message: {result['message']}
        """
    else:
        subject = "Daily Gold Price Report"

        body = f"""
        Gold Price Report:
        Current (USD): {result['current_usd']}
        Previous (USD): {result['previous_usd']}
        Difference (USD): {result['diff_usd']}
        Percentage Change: {result['pct_change']:.2f}%

        Current (THB): {result['current_thb']}
        Previous (THB): {result['previous_thb']}
        Difference (THB): {result['diff_thb']}
        """

    logging.info(f"Sending email to {recipient}")
    send_email(to=recipient, subject=subject, html_content=body)

with DAG(
    dag_id="gold_price_etl",
    start_date=datetime(2026, 2, 8),
    schedule_interval="@daily",
    catchup=False,
) as dag:
    
    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_gold_price,
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_gold_price,
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_gold_price,
    )

    extract >> transform >> load