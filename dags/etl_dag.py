from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.hooks.base import BaseHook
import os
import json
import io
import pandas as pd

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
}

def get_minio_env():
    """Helper to fetch MinIO credentials from Airflow connection."""
    conn = BaseHook.get_connection('minio_conn')
    return {
        'MINIO_ENDPOINT': conn.extra_dejson.get('host', 'minio:9000').replace('http://', ''),
        'MINIO_ACCESS_KEY': conn.login,
        'MINIO_SECRET_KEY': conn.password,
    }

def get_postgres_env():
    """Helper to fetch Postgres credentials from Airflow connection."""
    conn = BaseHook.get_connection('postgres_conn')
    return {
        'POSTGRES_HOST': conn.host,
        'POSTGRES_PORT': str(conn.port or 5432),
        'POSTGRES_DB': conn.schema,
        'POSTGRES_USER': conn.login,
        'POSTGRES_PASSWORD': conn.password,
    }

with DAG(
    dag_id='etl_pipeline',
    default_args=default_args,
    description='ETL pipeline with secure credential management via Airflow Connections',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
) as dag:

    # 1. Generate synthetic data
    generate_data = BashOperator(
        task_id='generate_data',
        bash_command='python /opt/airflow/generate_data.py {{ ds }}',
        env=get_minio_env(),
    )

    # 2. Run Spark ETL job (Spark uses S3A and its own config, but we pass env for consistency)
    spark_etl = SparkSubmitOperator(
        task_id='spark_etl',
        application='/opt/airflow/spark_etl.py',
        conn_id='spark_default',
        application_args=['{{ ds }}'],
        total_executor_cores=2,
        executor_memory='2g',
        driver_memory='1g',
        env=get_minio_env(),
    )

    # 3. Data quality check between bronze and gold
    def check_counts(**context):
        s3_hook = S3Hook(aws_conn_id='minio_conn')
        execution_date = context["ds"]
        bronze_key = f'events_{execution_date}.json'
        
        # Get Bronze count using Hook
        file_obj = s3_hook.get_key(key=bronze_key, bucket_name='bronze')
        if not file_obj:
            raise ValueError(f"Bronze file {bronze_key} not found")
        
        # Read from S3 using Hook
        content = s3_hook.read_key(key=bronze_key, bucket_name='bronze')
        bronze_count = len(content.splitlines())
        print(f"Bronze count: {bronze_count}")
        
        # Check Gold existence
        gold_prefix = f'gold/{execution_date}/dau/'
        if not s3_hook.check_for_prefix(prefix=gold_prefix, bucket_name='gold', delimiter='/'):
            raise ValueError(f'Gold data (DAU) not found for date {execution_date}')
            
        print('Gold data exists. Quality checks passed.')

    quality_check = PythonOperator(
        task_id='quality_check',
        python_callable=check_counts,
    )

    # 4. Load gold data into PostgreSQL
    load_to_pg = BashOperator(
        task_id='load_to_postgres',
        bash_command='python /opt/airflow/load_to_postgres.py s3a://gold/{{ ds }}/ {{ ds }}',
        env={**get_minio_env(), **get_postgres_env()},
    )

    # 5. Trigger Streamlit refresh
    refresh_streamlit = BashOperator(
        task_id='refresh_streamlit',
        bash_command='curl -s http://streamlit:8501/_stcore/health || true',
    )

    generate_data >> spark_etl >> quality_check >> load_to_pg >> refresh_streamlit
