INSERT INTO sovetbekuulu_dds.dds_dim_form (form, form_group, is_amendment)
SELECT DISTINCT form,
       CASE WHEN form IN ('10-K', '10-K/A') THEN 'annual'
            WHEN form IN ('10-Q', '10-Q/A') THEN 'quarterly'
            ELSE 'current' END,
       right(form, 2) = '/A'
FROM sovetbekuulu_ods.ods_filing
WHERE _ds = %(ds)s::date
ON CONFLICT (form) DO UPDATE
   SET form_group = EXCLUDED.form_group, is_amendment = EXCLUDED.is_amendment