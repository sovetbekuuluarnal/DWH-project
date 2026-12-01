INSERT INTO sovetbekuulu_ods.ods_fact
    (cik, concept, period_start, period_end, val, accn, fy, fp, form, filed, is_latest, _ds)
SELECT cik, concept, period_start, period_end, val, accn, fy, fp, form, filed,
       row_number() OVER (
           PARTITION BY cik, concept, period_start, period_end
           ORDER BY filed DESC NULLS LAST, accn DESC NULLS LAST
       ) = 1 AS is_latest,
       %(ds)s::date
FROM (
    SELECT DISTINCT ON (cik, concept, period_start, period_end, accn) *
    FROM sovetbekuulu_stg.stg_fact
    WHERE _ds = %(ds)s::date
      AND is_active AND NOT is_deleted
      AND val IS NOT NULL
    ORDER BY cik, concept, period_start, period_end, accn, filed DESC NULLS LAST
) d