
  
    

  create  table "aiacademy"."sovetbekuulu_datamart"."dm_company_summary__dbt_tmp"
  
  
    as
  
  (
    

with  __dbt__cte__company_current as (


select cik, ticker, name, sic
from "aiacademy"."sovetbekuulu_dds"."dds_dim_company"
where is_current
), c as (
    select * from __dbt__cte__company_current
),

filings as (
    select
        cik,
        count(*) as filings_cnt,
        count(*) filter (where form like '10-K%') as annual_reports_cnt,
        count(*) filter (where form like '10-Q%') as quarterly_reports_cnt,
        max(filing_date) as last_filing_date
    from "aiacademy"."sovetbekuulu_dds"."dds_fact_filing"
    group by cik
),

latest as (
    select distinct on (cik, metric_code)
        cik, metric_code, value, period_end
    from "aiacademy"."sovetbekuulu_dds"."dds_fact_financial"
    where is_latest
      and (metric_code in ('TOTAL_ASSETS', 'EQUITY', 'CASH')
           or period_end - period_start between 350 and 380)
    order by cik, metric_code, period_end desc
),

fin as (
    select
        cik,
        max(value) filter (where metric_code = 'REVENUE')      as revenue_latest_year,
        max(value) filter (where metric_code = 'NET_INCOME')   as net_income_latest_year,
        max(value) filter (where metric_code = 'TOTAL_ASSETS') as total_assets_latest,
        max(value) filter (where metric_code = 'EQUITY')       as equity_latest,
        max(value) filter (where metric_code = 'CASH')         as cash_latest
    from latest
    group by cik
)

select
    c.cik,
    c.ticker,
    c.name,
    c.sic,
    coalesce(f.filings_cnt, 0)            as filings_cnt,
    coalesce(f.annual_reports_cnt, 0)     as annual_reports_cnt,
    coalesce(f.quarterly_reports_cnt, 0)  as quarterly_reports_cnt,
    f.last_filing_date,
    x.revenue_latest_year,
    x.net_income_latest_year,
    x.total_assets_latest,
    x.equity_latest,
    x.cash_latest
from c
left join filings f on f.cik = c.cik
left join fin x on x.cik = c.cik
  );
  