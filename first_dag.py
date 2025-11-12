from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# ----- Define simple Python functions -----
def extract():
    print("Extracting data...")

def transform():
    print("Transforming data...")

def load():
    print("Loading data into destination...")

# ----- Default DAG arguments -----
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['alerts@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# ----- DAG Definition -----
with DAG(
    'simple_etl_dag',
    default_args=default_args,
    description='A simple ETL workflow in Airflow',
    schedule_interval='@daily',  # runs once a day
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'etl'],
) as dag:

    # ----- Define Tasks -----
    extract_task = PythonOperator(
        task_id='extract_data',
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id='load_data',
        python_callable=load,
    )

    # ----- Define task order -----
    extract_task >> transform_task >> load_task
