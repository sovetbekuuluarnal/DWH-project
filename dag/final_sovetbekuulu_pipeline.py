import os
import sys

import pendulum
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from _lib.tenant import student_dag

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from stg_loaders import create_tables, load_filings, load_facts
from ods_loaders import create_ods_tables, load_ods_filing, load_ods_fact
from dds_loaders import create_dds_tables, run_dds_sql
from quality_checks import run_quality_checks

with student_dag(
    dag_id="final_sovetbekuulu_pipeline",
    caller_file=__file__,
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Bishkek"),
    schedule=None,
    catchup=False,
    tags=["sovetbekuulu", "final"],
) as dag:

    # --- STG ---
    t_create_stg = PythonOperator(task_id="create_stg_tables", python_callable=create_tables)
    t_filings = PythonOperator(task_id="load_stg_filing", python_callable=load_filings)
    t_facts = PythonOperator(task_id="load_stg_fact", python_callable=load_facts)

    # --- ODS ---
    t_create_ods = PythonOperator(task_id="create_ods_tables", python_callable=create_ods_tables)
    t_ods_filing = PythonOperator(task_id="load_ods_filing", python_callable=load_ods_filing)
    t_ods_fact = PythonOperator(task_id="load_ods_fact", python_callable=load_ods_fact)

    # --- DDS ---
    t_create_dds = PythonOperator(task_id="create_dds_tables", python_callable=create_dds_tables)

    def dds_task(task_id, table, sql_file):
        return PythonOperator(
            task_id=task_id,
            python_callable=run_dds_sql,
            op_kwargs={"task_name": task_id, "table": table, "sql_file": sql_file},
        )

    t_dim_metric = dds_task("load_dim_metric", "dds_dim_metric", "sql/dds/load_dim_metric.sql")
    t_ref_tag = dds_task("load_ref_metric_tag", "dds_ref_metric_tag", "sql/dds/load_ref_metric_tag.sql")
    t_dim_date = dds_task("load_dim_date", "dds_dim_date", "sql/dds/load_dim_date.sql")
    t_dim_form = dds_task("load_dim_form", "dds_dim_form", "sql/dds/load_dim_form.sql")
    t_dim_industry = dds_task("load_dim_industry", "dds_dim_industry", "sql/dds/load_dim_industry.sql")
    t_dim_company = dds_task("load_dim_company", "dds_dim_company", "sql/dds/load_dim_company.sql")
    t_fact_filing = dds_task("load_fact_filing", "dds_fact_filing", "sql/dds/load_fact_filing.sql")
    t_fact_fin = dds_task("load_fact_financial", "dds_fact_financial", "sql/dds/load_fact_financial.sql")
    t_fact_latest = dds_task("update_fact_latest", "dds_fact_financial", "sql/dds/update_fact_latest.sql")

    # --- проверки качества ---
    t_quality = PythonOperator(task_id="check_quality", python_callable=run_quality_checks)

    # --- запуск DAG витрин с той же логической датой ---
    t_trigger_dm = TriggerDagRunOperator(
        task_id="trigger_datamart_dag",
        trigger_dag_id="sovetbekuulu.final_sovetbekuulu_datamart",
        logical_date="{{ logical_date }}",
        reset_dag_run=True,
        wait_for_completion=False,
    )

    # --- порядок ---
    t_create_stg >> t_filings >> t_facts >> t_create_ods >> t_ods_filing >> t_ods_fact >> t_create_dds
    t_create_dds >> t_dim_metric >> t_ref_tag >> t_fact_fin >> t_fact_latest
    t_create_dds >> [t_dim_date, t_dim_form, t_dim_industry, t_dim_company]
    t_dim_form >> t_fact_filing
    [t_fact_latest, t_dim_company, t_fact_filing] >> t_quality >> t_trigger_dm