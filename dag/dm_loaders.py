from airflow.providers.postgres.hooks.postgres import PostgresHook

from stg_loaders import CONN_ID
from dds_loaders import _read


def create_datamart_tables(**context):
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    cur = conn.cursor()
    cur.execute(_read("sql/datamart/create_datamart.sql"))
    conn.commit()
    conn.close()