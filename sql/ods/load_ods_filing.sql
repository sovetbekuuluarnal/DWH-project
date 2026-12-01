INSERT INTO sovetbekuulu_ods.ods_filing
    (accession_number, cik, form, filing_date, report_date, _ds)
SELECT DISTINCT ON (accession_number)
       accession_number, cik, form, filing_date, report_date, %(ds)s::date
FROM sovetbekuulu_stg.stg_filing
WHERE _ds = %(ds)s::date
  AND is_active AND NOT is_deleted
  AND accession_number IS NOT NULL
  AND form IN ('10-K', '10-K/A', '10-Q', '10-Q/A', '8-K')
ORDER BY accession_number, _loaded_at DESC