UPDATE sovetbekuulu_dds.dds_fact_financial t
SET is_latest = (r.rn = 1)
FROM (
    SELECT cik, metric_code, period_start, period_end, accn,
           row_number() OVER (
               PARTITION BY cik, metric_code, period_start, period_end
               ORDER BY filed DESC NULLS LAST, accn DESC
           ) AS rn
    FROM sovetbekuulu_dds.dds_fact_financial
) r
WHERE t.cik = r.cik AND t.metric_code = r.metric_code
  AND t.period_start = r.period_start AND t.period_end = r.period_end
  AND t.accn = r.accn
  AND t.is_latest IS DISTINCT FROM (r.rn = 1)