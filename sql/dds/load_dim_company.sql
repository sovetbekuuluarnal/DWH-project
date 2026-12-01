UPDATE sovetbekuulu_dds.dds_dim_company d
SET valid_to = %(ds)s::date, is_current = FALSE
WHERE d.is_current
  AND NOT EXISTS (
      SELECT 1 FROM sovetbekuulu_ods.ods_company o
      WHERE o.cik = d.cik
        AND (o.ticker, o.name, o.exchange, o.sic, o.state_of_inc)
            IS NOT DISTINCT FROM (d.ticker, d.name, d.exchange, d.sic, d.state_of_inc)
  );

INSERT INTO sovetbekuulu_dds.dds_dim_company
    (cik, ticker, name, exchange, sic, state_of_inc, valid_from, valid_to, is_current)
SELECT o.cik, o.ticker, o.name, o.exchange, o.sic, o.state_of_inc,
       %(ds)s::date, NULL, TRUE
FROM sovetbekuulu_ods.ods_company o
WHERE NOT EXISTS (
    SELECT 1 FROM sovetbekuulu_dds.dds_dim_company d
    WHERE d.cik = o.cik AND d.is_current
)