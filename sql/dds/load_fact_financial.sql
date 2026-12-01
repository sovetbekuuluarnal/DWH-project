INSERT INTO sovetbekuulu_dds.dds_fact_financial
    (cik, metric_code, period_start, period_end, accn, value, fy, fp, form, filed, is_latest)
SELECT DISTINCT ON (f.cik, t.metric_code, COALESCE(f.period_start, f.period_end), f.period_end, f.accn)
       f.cik, t.metric_code, COALESCE(f.period_start, f.period_end), f.period_end, f.accn,
       f.val, f.fy, f.fp, f.form, f.filed, FALSE
FROM sovetbekuulu_ods.ods_fact f
JOIN sovetbekuulu_dds.dds_ref_metric_tag t ON t.concept = f.concept
WHERE f._ds = %(ds)s::date
  AND f.accn IS NOT NULL
ORDER BY f.cik, t.metric_code, COALESCE(f.period_start, f.period_end), f.period_end, f.accn,
         t.priority, f.filed DESC NULLS LAST
ON CONFLICT (cik, metric_code, period_start, period_end, accn) DO NOTHING