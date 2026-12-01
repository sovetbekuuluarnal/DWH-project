CREATE TABLE IF NOT EXISTS sovetbekuulu_stg.etl_load_log (
    id            BIGSERIAL PRIMARY KEY,
    dag_id        TEXT NOT NULL,
    task_name     TEXT NOT NULL,
    target_table  TEXT NOT NULL,
    ds            DATE NOT NULL,
    status        TEXT NOT NULL,
    rows_loaded   INTEGER,
    started_at    TIMESTAMP NOT NULL DEFAULT clock_timestamp(),
    finished_at   TIMESTAMP,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_stg.stg_filing (
    accession_number TEXT NOT NULL,
    cik              BIGINT NOT NULL,
    form             TEXT,
    filing_date      DATE,
    report_date      DATE,
    _ds              DATE NOT NULL,
    _source          TEXT,
    _loaded_at       TIMESTAMP NOT NULL DEFAULT now(),
    is_active        BOOLEAN NOT NULL DEFAULT TRUE,
    is_deleted       BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS sovetbekuulu_stg.stg_fact (
    cik          BIGINT NOT NULL,
    concept      TEXT NOT NULL,
    period_start DATE,
    period_end   DATE NOT NULL,
    val          NUMERIC,
    accn         TEXT,
    fy           INTEGER,
    fp           TEXT,
    form         TEXT,
    filed        DATE,
    frame        TEXT,
    _ds          DATE NOT NULL,
    _source      TEXT,
    _loaded_at   TIMESTAMP NOT NULL DEFAULT now(),
    is_active    BOOLEAN NOT NULL DEFAULT TRUE,
    is_deleted   BOOLEAN NOT NULL DEFAULT FALSE
);