DELETE FROM sovetbekuulu_datamart.dm_industry_growth;

INSERT INTO sovetbekuulu_datamart.dm_industry_growth
    (sic, sic_description, year, companies_cnt, revenue_total, revenue_growth_pct,
     net_income_total, loss_companies_cnt)
SELECT sic,
       max(sic_description),
       year,
       count(*),
       sum(revenue),
       round((sum(revenue)      FILTER (WHERE revenue IS NOT NULL AND revenue_prev > 0)
            / nullif(sum(revenue_prev) FILTER (WHERE revenue IS NOT NULL AND revenue_prev > 0), 0)
            - 1) * 100, 2),
       sum(net_income),
       count(*) FILTER (WHERE is_loss)
FROM sovetbekuulu_datamart.dm_company_growth
WHERE sic IS NOT NULL
GROUP BY sic, year