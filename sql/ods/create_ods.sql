CREATE SCHEMA IF NOT EXISTS sovetbekuulu_ods;

CREATE TABLE IF NOT EXISTS sovetbekuulu_ods.ods_filing (
    accession_number TEXT   NOT NULL,
    cik              BIGINT NOT NULL,
    form             TEXT   NOT NULL,
    filing_date      DATE,
    report_date      DATE,
    _ds              DATE   NOT NULL,
    _loaded_at       TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_ods_filing_ds ON sovetbekuulu_ods.ods_filing (_ds);

CREATE TABLE IF NOT EXISTS sovetbekuulu_ods.ods_fact (
    cik          BIGINT  NOT NULL,
    concept      TEXT    NOT NULL,
    period_start DATE,
    period_end   DATE    NOT NULL,
    val          NUMERIC NOT NULL,
    accn         TEXT,
    fy           INTEGER,
    fp           TEXT,
    form         TEXT,
    filed        DATE,
    is_latest    BOOLEAN NOT NULL,
    _ds          DATE    NOT NULL,
    _loaded_at   TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_ods_fact_ds ON sovetbekuulu_ods.ods_fact (_ds);

CREATE TABLE IF NOT EXISTS sovetbekuulu_ods.ods_company (
    cik             BIGINT PRIMARY KEY,
    ticker          TEXT,
    name            TEXT,
    exchange        TEXT,
    sic             TEXT,
    sic_description TEXT,
    state_of_inc    TEXT,
    updated_at      TIMESTAMP
);