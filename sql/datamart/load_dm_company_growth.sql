DELETE FROM sovetbekuulu_datamart.dm_company_growth;

WITH annual AS (
    SELECT DISTINCT ON (f.cik, f.metric_code, extract(year FROM f.period_end))
           f.cik, f.metric_code, extract(year FROM f.period_end)::int AS yr, f.value
    FROM sovetbekuulu_dds.dds_fact_financial f
    WHERE f.is_latest
      AND f.metric_code IN ('REVENUE', 'NET_INCOME')
      AND f.period_end - f.period_start BETWEEN 350 AND 380
    ORDER BY f.cik, f.metric_code, extract(year FROM f.period_end), f.period_end DESC
),
pivot AS (
    SELECT cik, yr,
           max(value) FILTER (WHERE metric_code = 'REVENUE')    AS revenue,
           max(value) FILTER (WHERE metric_code = 'NET_INCOME') AS net_income
    FROM annual
    GROUP BY cik, yr
),
lagged AS (
    SELECT p.*,
           lag(yr)         OVER w AS prev_yr,
           lag(revenue)    OVER w AS revenue_prev,
           lag(net_income) OVER w AS net_income_prev
    FROM pivot p
    WINDOW w AS (PARTITION BY cik ORDER BY yr)
)
INSERT INTO sovetbekuulu_datamart.dm_company_growth
    (cik, ticker, name, sic, sic_description, year, revenue, revenue_prev, revenue_growth_pct,
     net_income, net_income_prev, net_income_change, is_loss)
SELECT l.cik, c.ticker, c.name, c.sic, i.sic_description, l.yr,
       l.revenue,
       CASE WHEN l.prev_yr = l.yr - 1 THEN l.revenue_prev END,
       CASE WHEN l.prev_yr = l.yr - 1 AND l.revenue_prev > 0
            THEN round((l.revenue - l.revenue_prev) / l.revenue_prev * 100, 2) END,
       l.net_income,
       CASE WHEN l.prev_yr = l.yr - 1 THEN l.net_income_prev END,
       CASE WHEN l.prev_yr = l.yr - 1 THEN l.net_income - l.net_income_prev END,
       l.net_income < 0
FROM lagged l
JOIN sovetbekuulu_dds.dds_dim_company c ON c.cik = l.cik AND c.is_current
LEFT JOIN sovetbekuulu_dds.dds_dim_industry i ON i.sic = c.sic