INSERT INTO sovetbekuulu_dds.dds_fact_filing
    (accession_number, cik, form, filing_date, report_date)
SELECT accession_number, cik, form, filing_date, report_date
FROM sovetbekuulu_ods.ods_filing
WHERE _ds = %(ds)s::date
ON CONFLICT (accession_number) DO UPDATE
   SET cik = EXCLUDED.cik, form = EXCLUDED.form,
       filing_date = EXCLUDED.filing_date, report_date = EXCLUDED.report_date