import os
import sys

import pendulum
from airflow.operators.python import PythonOperator
from _lib.tenant import student_dag

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dds_loaders import run_dds_sql
from dm_loaders import create_datamart_tables
from ch_loaders import copy_dm_to_clickhouse

with student_dag(
    dag_id="final_sovetbekuulu_datamart",
    caller_file=__file__,
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Bishkek"),
    schedule=None,
    catchup=False,
    tags=["sovetbekuulu", "final"],
) as dag:

    t_create = PythonOperator(task_id="create_datamart_tables", python_callable=create_datamart_tables)

    def dm_task(task_id, table, sql_file):
        return PythonOperator(
            task_id=task_id,
            python_callable=run_dds_sql,
            op_kwargs={"task_name": task_id, "table": table, "sql_file": sql_file},
        )

    t_daily = dm_task("load_dm_filing_daily", "dm_filing_daily", "sql/datamart/load_dm_filing_daily.sql")
    t_industry = dm_task("load_dm_industry_financials", "dm_industry_financials",
                         "sql/datamart/load_dm_industry_financials.sql")
    t_comp_growth = dm_task("load_dm_company_growth", "dm_company_growth",
                            "sql/datamart/load_dm_company_growth.sql")
    t_ind_growth = dm_task("load_dm_industry_growth", "dm_industry_growth",
                           "sql/datamart/load_dm_industry_growth.sql")
    t_ch = PythonOperator(task_id="copy_dm_industry_to_clickhouse", python_callable=copy_dm_to_clickhouse)

    t_create >> [t_daily, t_industry, t_comp_growth]
    t_industry >> t_ch
    t_comp_growth >> t_ind_growth