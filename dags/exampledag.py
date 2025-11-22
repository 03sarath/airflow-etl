from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import json

API_URL = "https://jsonplaceholder.typicode.com/users"

def extract():
    response = requests.get(API_URL)
    data = response.json()
    print("Extracted raw data:", data[:2])
    return data

def transform(ti):
    raw_data = ti.xcom_pull(task_ids="extract")

    transformed = [
        {
            "name": item["name"],
            "email": item["email"],
            "city": item["address"]["city"]
        }
        for item in raw_data
    ]

    print("Transformed:", transformed[:2])
    return transformed

def load(ti):
    final_data = ti.xcom_pull(task_ids="transform")

    output_path = "/usr/local/airflow/include/output.json"
    with open(output_path, "w") as f:
        json.dump(final_data, f, indent=2)

    print(f"Loaded data into {output_path}")

with DAG(
    dag_id="api_etl_demo",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
):
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load
    )

    extract_task >> transform_task >> load_task
