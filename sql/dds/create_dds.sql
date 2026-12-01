CREATE SCHEMA IF NOT EXISTS sovetbekuulu_dds;

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_dim_industry (
    sic             TEXT PRIMARY KEY,
    sic_description TEXT,
    _loaded_at      TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_dim_form (
    form         TEXT PRIMARY KEY,
    form_group   TEXT,
    is_amendment BOOLEAN NOT NULL,
    _loaded_at   TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_dim_metric (
    metric_code TEXT PRIMARY KEY,
    metric_name TEXT NOT NULL,
    period_kind TEXT NOT NULL,
    _loaded_at  TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_ref_metric_tag (
    concept     TEXT PRIMARY KEY,
    metric_code TEXT NOT NULL REFERENCES sovetbekuulu_dds.dds_dim_metric (metric_code),
    priority    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_dim_date (
    date_key DATE PRIMARY KEY,
    year     INTEGER NOT NULL,
    quarter  INTEGER NOT NULL,
    month    INTEGER NOT NULL,
    day      INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_dim_company (
    company_sk      BIGSERIAL PRIMARY KEY,
    cik             BIGINT NOT NULL,
    ticker          TEXT,
    name            TEXT,
    exchange        TEXT,
    sic             TEXT,
    state_of_inc    TEXT,
    valid_from      DATE NOT NULL,
    valid_to        DATE,
    is_current      BOOLEAN NOT NULL,
    _loaded_at      TIMESTAMP NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dds_dim_company_current
    ON sovetbekuulu_dds.dds_dim_company (cik) WHERE is_current;

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_fact_filing (
    accession_number TEXT PRIMARY KEY,
    cik              BIGINT NOT NULL,
    form             TEXT NOT NULL,
    filing_date      DATE,
    report_date      DATE,
    _loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_dds.dds_fact_financial (
    cik          BIGINT  NOT NULL,
    metric_code  TEXT    NOT NULL REFERENCES sovetbekuulu_dds.dds_dim_metric (metric_code),
    period_start DATE    NOT NULL,
    period_end   DATE    NOT NULL,
    accn         TEXT    NOT NULL,
    value        NUMERIC NOT NULL,
    fy           INTEGER,
    fp           TEXT,
    form         TEXT,
    filed        DATE,
    is_latest    BOOLEAN NOT NULL,
    _loaded_at   TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (cik, metric_code, period_start, period_end, accn)
);