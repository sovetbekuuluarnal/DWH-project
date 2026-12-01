import json
import time

import requests
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

from stg_loaders import CONN_ID

CH_CONN_ID = "aiacademy_ch_sovetbekuulu"

DDL = """
CREATE TABLE IF NOT EXISTS {db}.dm_industry_financials (
    sic             String,
    sic_description Nullable(String),
    year            Int32,
    metric_code     String,
    companies_cnt   Int32,
    total_value     Nullable(Float64),
    avg_value       Nullable(Float64)
) ENGINE = MergeTree ORDER BY (sic, year, metric_code)
"""


def _ch(conn, sql, data=None, retries=3):
    """Запрос к ClickHouse по HTTP: таймаут и 3 попытки."""
    port = conn.port or 8123
    db = conn.schema or "sovetbekuulu"
    url = f"http://{conn.host}:{port}/"
    last = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.post(url, params={"database": db, "query": sql}, data=data,
                              auth=(conn.login, conn.password), timeout=60)
            if r.status_code >= 400:
                raise RuntimeError(r.text[:500])
            return r.text
        except Exception as e:
            last = e
            time.sleep(2 * attempt)
    raise RuntimeError(f"ClickHouse недоступен после {retries} попыток: {last}")


def copy_dm_to_clickhouse(**context):
    ds = context["ds"]
    dag_id = context["dag"].dag_id
    table = "dm_industry_financials"

    pg = PostgresHook(postgres_conn_id=CONN_ID)
    pgc = pg.get_conn()
    cur = pgc.cursor()
    cur.execute(
        "INSERT INTO sovetbekuulu_stg.etl_load_log (dag_id, task_name, target_table, ds, status) "
        "VALUES (%s,%s,%s,%s,'running') RETURNING id",
        (dag_id, "copy_dm_industry_to_clickhouse", "clickhouse." + table, ds),
    )
    log_id = cur.fetchone()[0]
    pgc.commit()
    try:
        rows = pg.get_records(
            "SELECT sic, sic_description, year, metric_code, companies_cnt, total_value, avg_value "
            "FROM sovetbekuulu_datamart.dm_industry_financials ORDER BY 1, 3, 4"
        )
        conn = BaseHook.get_connection(CH_CONN_ID)
        db = conn.schema or "sovetbekuulu"

        _ch(conn, DDL.format(db=db))
        _ch(conn, f"TRUNCATE TABLE {db}.{table}")   # идемпотентность: полная замена
        lines = "\n".join(
            json.dumps({
                "sic": r[0], "sic_description": r[1], "year": r[2], "metric_code": r[3],
                "companies_cnt": r[4],
                "total_value": float(r[5]) if r[5] is not None else None,
                "avg_value": float(r[6]) if r[6] is not None else None,
            }, ensure_ascii=False)
            for r in rows
        )
        if lines:
            _ch(conn, f"INSERT INTO {db}.{table} FORMAT JSONEachRow", data=lines.encode("utf-8"))

        cur.execute(
            "UPDATE sovetbekuulu_stg.etl_load_log SET status='success', rows_loaded=%s, "
            "finished_at=clock_timestamp() WHERE id=%s", (len(rows), log_id))
        pgc.commit()
    except Exception as e:
        pgc.rollback()
        cur.execute(
            "UPDATE sovetbekuulu_stg.etl_load_log SET status='failed', error_message=%s, "
            "finished_at=clock_timestamp() WHERE id=%s", (str(e)[:2000], log_id))
        pgc.commit()
        raise
    finally:
        pgc.close()