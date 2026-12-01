DELETE FROM sovetbekuulu_datamart.dm_industry_financials;

WITH base AS (
    SELECT DISTINCT ON (f.cik, f.metric_code, extract(year FROM f.period_end))
           f.cik, f.metric_code,
           extract(year FROM f.period_end)::int AS yr,
           f.value
    FROM sovetbekuulu_dds.dds_fact_financial f
    JOIN sovetbekuulu_dds.dds_dim_metric m ON m.metric_code = f.metric_code
    WHERE f.is_latest
      AND (m.period_kind = 'instant' OR f.period_end - f.period_start BETWEEN 350 AND 380)
    ORDER BY f.cik, f.metric_code, extract(year FROM f.period_end), f.period_end DESC
)
INSERT INTO sovetbekuulu_datamart.dm_industry_financials
    (sic, sic_description, year, metric_code, companies_cnt, total_value, avg_value)
SELECT c.sic, i.sic_description, b.yr, b.metric_code,
       count(*), sum(b.value), round(avg(b.value), 2)
FROM base b
JOIN sovetbekuulu_dds.dds_dim_company c ON c.cik = b.cik AND c.is_current
LEFT JOIN sovetbekuulu_dds.dds_dim_industry i ON i.sic = c.sic
WHERE c.sic IS NOT NULL
GROUP BY c.sic, i.sic_description, b.yr, b.metric_code