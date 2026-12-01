INSERT INTO sovetbekuulu_dds.dds_dim_industry (sic, sic_description)
SELECT DISTINCT ON (sic) sic, sic_description
FROM sovetbekuulu_ods.ods_company
WHERE sic IS NOT NULL
ORDER BY sic, updated_at DESC NULLS LAST
ON CONFLICT (sic) DO UPDATE
   SET sic_description = EXCLUDED.sic_description