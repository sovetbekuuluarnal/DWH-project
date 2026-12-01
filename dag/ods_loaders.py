import os

from airflow.providers.postgres.hooks.postgres import PostgresHook

from stg_loaders import CONN_ID, ROOT


def _read(rel_path):
    with open(os.path.join(ROOT, rel_path), encoding="utf-8") as f:
        return f.read()


def create_ods_tables(**context):
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    cur = conn.cursor()
    cur.execute(_read("sql/ods/create_ods.sql"))
    conn.commit()
    conn.close()


def _run_load(context, task_name, table, sql_file):
    ds = context["ds"]
    dag_id = context["dag"].dag_id
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO sovetbekuulu_stg.etl_load_log (dag_id, task_name, target_table, ds, status) "
        "VALUES (%s,%s,%s,%s,'running') RETURNING id",
        (dag_id, task_name, table, ds),
    )
    log_id = cur.fetchone()[0]
    conn.commit()
    try:
        cur.execute(f"DELETE FROM sovetbekuulu_ods.{table} WHERE _ds = %s::date", (ds,))
        cur.execute(_read(sql_file), {"ds": ds})
        rows = cur.rowcount
        cur.execute(
            "UPDATE sovetbekuulu_stg.etl_load_log SET status='success', rows_loaded=%s, "
            "finished_at=clock_timestamp() WHERE id=%s",
            (rows, log_id),
        )
        conn.commit()
    except Exception as e:
        conn.rollback()
        cur.execute(
            "UPDATE sovetbekuulu_stg.etl_load_log SET status='failed', error_message=%s, "
            "finished_at=clock_timestamp() WHERE id=%s",
            (str(e)[:2000], log_id),
        )
        conn.commit()
        raise
    finally:
        conn.close()


def load_ods_filing(**context):
    _run_load(context, "load_ods_filing", "ods_filing", "sql/ods/load_ods_filing.sql")


def load_ods_fact(**context):
    _run_load(context, "load_ods_fact", "ods_fact", "sql/ods/load_ods_fact.sql")