DELETE FROM sovetbekuulu_datamart.dm_filing_daily;

INSERT INTO sovetbekuulu_datamart.dm_filing_daily (day, form_group, filings_cnt, companies_cnt)
SELECT f.filing_date, d.form_group, count(*), count(DISTINCT f.cik)
FROM sovetbekuulu_dds.dds_fact_filing f
JOIN sovetbekuulu_dds.dds_dim_form d ON d.form = f.form
WHERE f.filing_date IS NOT NULL
GROUP BY f.filing_date, d.form_group