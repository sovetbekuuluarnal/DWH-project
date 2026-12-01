CREATE SCHEMA IF NOT EXISTS sovetbekuulu_datamart;

CREATE TABLE IF NOT EXISTS sovetbekuulu_datamart.dm_filing_daily (
    day           DATE NOT NULL,
    form_group    TEXT NOT NULL,
    filings_cnt   INTEGER NOT NULL,
    companies_cnt INTEGER NOT NULL,
    PRIMARY KEY (day, form_group)
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_datamart.dm_industry_financials (
    sic             TEXT NOT NULL,
    sic_description TEXT,
    year            INTEGER NOT NULL,
    metric_code     TEXT NOT NULL,
    companies_cnt   INTEGER NOT NULL,
    total_value     NUMERIC,
    avg_value       NUMERIC,
    PRIMARY KEY (sic, year, metric_code)
);
CREATE TABLE IF NOT EXISTS sovetbekuulu_datamart.dm_company_growth (
    cik                BIGINT  NOT NULL,
    ticker             TEXT,
    name               TEXT,
    sic                TEXT,
    sic_description    TEXT,
    year               INTEGER NOT NULL,
    revenue            NUMERIC,
    revenue_prev       NUMERIC,
    revenue_growth_pct NUMERIC,
    net_income         NUMERIC,
    net_income_prev    NUMERIC,
    net_income_change  NUMERIC,
    is_loss            BOOLEAN,
    PRIMARY KEY (cik, year)
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_datamart.dm_industry_growth (
    sic                    TEXT    NOT NULL,
    sic_description        TEXT,
    year                   INTEGER NOT NULL,
    companies_cnt          INTEGER NOT NULL,
    revenue_total          NUMERIC,
    revenue_growth_pct     NUMERIC,
    net_income_total       NUMERIC,
    loss_companies_cnt     INTEGER,
    PRIMARY KEY (sic, year)
);