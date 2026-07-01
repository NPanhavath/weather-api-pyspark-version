from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta

from tasks.extract import extract_weather
from tasks.load import load_weather

default_args = {
    "owner": "ivath",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="weather_etl",
    description="Extract -> Transform (Spark) -> Load weather data for Phnom Penh",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    tags=["weather", "etl", "pyspark"],
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_weather,
    )

    transform = SparkSubmitOperator(
        task_id="transform",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/transform_weather.py",
        name="weather_etl_transform",
        application_args=[
            "/opt/airflow/data/weather_raw.json",
            "/opt/airflow/data/weather_clean.csv",
        ],
        verbose=True,
    )

    load = PythonOperator(
        task_id="load",
        python_callable=load_weather,
    )

    extract >> transform >> load
