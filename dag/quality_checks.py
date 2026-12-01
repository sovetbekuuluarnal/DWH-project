from airflow.providers.postgres.hooks.postgres import PostgresHook

from stg_loaders import CONN_ID

STG = "sovetbekuulu_stg"
ODS = "sovetbekuulu_ods"
DDS = "sovetbekuulu_dds"

# (имя проверки, SQL, который возвращает число нарушений; 0 = всё хорошо)
CHECKS = [
    ("stg_filing_not_empty",
     f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {STG}.stg_filing WHERE _ds = %(ds)s::date"),
    ("stg_fact_not_empty",
     f"SELECT CASE WHEN count(*) = 0 THEN 1 ELSE 0 END FROM {STG}.stg_fact WHERE _ds = %(ds)s::date"),
    ("ods_filing_no_duplicates",
     f"SELECT count(*) - count(DISTINCT accession_number) FROM {ODS}.ods_filing WHERE _ds = %(ds)s::date"),
    ("ods_fact_no_duplicates",
     f"""SELECT (SELECT count(*) FROM {ODS}.ods_fact WHERE _ds = %(ds)s::date)
              - (SELECT count(*) FROM (SELECT DISTINCT cik, concept, period_start, period_end, accn
                                       FROM {ODS}.ods_fact WHERE _ds = %(ds)s::date) x)"""),
    ("dds_one_current_version_per_company",
     f"SELECT count(*) FROM (SELECT cik FROM {DDS}.dds_dim_company WHERE is_current GROUP BY cik HAVING count(*) > 1) x"),
    ("dds_one_latest_value_per_period",
     f"""SELECT count(*) FROM (SELECT 1 FROM {DDS}.dds_fact_financial
                              GROUP BY cik, metric_code, period_start, period_end
                              HAVING sum(is_latest::int) <> 1) x"""),
    ("dds_filing_form_exists_in_dim",
     f"SELECT count(*) FROM {DDS}.dds_fact_filing f LEFT JOIN {DDS}.dds_dim_form d ON d.form = f.form WHERE d.form IS NULL"),
    ("dds_filing_company_exists_in_dim",
     f"""SELECT count(*) FROM {DDS}.dds_fact_filing f
         WHERE NOT EXISTS (SELECT 1 FROM {DDS}.dds_dim_company c WHERE c.cik = f.cik)"""),
    ("dds_fact_period_order",
     f"SELECT count(*) FROM {DDS}.dds_fact_financial WHERE period_end < period_start"),
    ("ods_to_dds_filing_reconcile",
     f"""SELECT abs(
            (SELECT count(*) FROM {ODS}.ods_filing WHERE _ds = %(ds)s::date)
          - (SELECT count(*) FROM {DDS}.dds_fact_filing
             WHERE accession_number IN (SELECT accession_number FROM {ODS}.ods_filing WHERE _ds = %(ds)s::date)))"""),
]


def run_quality_checks(**context):
    ds = context["ds"]
    dag_id = context["dag"].dag_id
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    cur = conn.cursor()
    failed = []
    try:
        for name, sql in CHECKS:
            cur.execute(sql, {"ds": ds})
            violations = int(cur.fetchone()[0])
            status = "success" if violations == 0 else "failed"
            cur.execute(
                "INSERT INTO sovetbekuulu_stg.etl_load_log "
                "(dag_id, task_name, target_table, ds, status, rows_loaded, finished_at, error_message) "
                "VALUES (%s, 'quality_check', %s, %s, %s, %s, clock_timestamp(), %s)",
                (dag_id, "dq:" + name, ds, status, violations,
                 None if violations == 0 else f"нарушений: {violations}"),
            )
            conn.commit()
            print(f"{'OK  ' if violations == 0 else 'FAIL'} {name}: {violations}")
            if violations:
                failed.append(f"{name} ({violations})")
    finally:
        conn.close()
    if failed:
        raise ValueError("Не пройдены проверки качества: " + ", ".join(failed))