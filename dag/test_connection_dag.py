from datetime import datetime
from _lib.tenant import student_dag
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


def check_pg():
    hook = PostgresHook(postgres_conn_id="aiacademy_pg_sovetbekuulu")
    rows = hook.get_records("SELECT 1")
    print(rows)


with student_dag(
    dag_id="sovetbekuulu_test_connection",
    caller_file=__file__,
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
) as dag:
    PythonOperator(
        task_id="first",
        python_callable=check_pg,
    )

