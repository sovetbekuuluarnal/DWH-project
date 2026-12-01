import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

CONN_ID = "aiacademy_pg_sovetbekuulu"
HEADERS = {"User-Agent": "Arnal sovetbek.arnal52@gmail.com"}

BASE_TICKERS = [
]

EXTRA_TICKERS = [
    # технологии
    "AAPL", "MSFT", "NVDA", "GOOGL", "META", "AMZN", "ORCL", "CRM", "ADBE", "INTC", "AMD",
    "QCOM", "TXN", "AVGO", "CSCO", "IBM", "NOW", "INTU", "MU", "AMAT", "LRCX", "KLAC",
    "ADI", "PANW", "SNPS", "CDNS", "DELL", "HPQ", "HPE",
    # связь и медиа
    "NFLX", "DIS", "CMCSA", "T", "VZ", "TMUS", "CHTR", "EA",
    # потребительский сектор
    "WMT", "COST", "HD", "LOW", "TGT", "NKE", "SBUX", "MCD", "KO", "PEP", "PG", "CL",
    "KMB", "EL", "MDLZ", "GIS", "KHC", "HSY", "TJX", "ROST", "BKNG", "MAR", "YUM",
    "CMG", "DG", "DLTR", "KR",
    # авто
    "TSLA", "F", "GM",
    # здравоохранение
    "JNJ", "PFE", "MRK", "ABBV", "LLY", "BMY", "AMGN", "GILD", "UNH", "CVS", "CI",
    "ELV", "HUM", "TMO", "ABT", "DHR", "MDT", "SYK", "ISRG", "VRTX", "REGN", "ZTS", "BSX",
    # финансы
    "JPM", "BAC", "WFC", "C", "GS", "MS", "AXP", "BLK", "SCHW", "SPGI", "MCO", "V",
    "MA", "PYPL", "USB", "PNC", "COF", "MET", "PRU", "AIG", "CB",
    # энергетика
    "XOM", "CVX", "COP", "EOG", "SLB", "OXY", "PSX", "MPC", "VLO", "KMI",
    # промышленность
    "BA", "CAT", "DE", "HON", "GE", "MMM", "UPS", "FDX", "LMT", "RTX", "GD", "NOC",
    "UNP", "CSX", "NSC", "WM", "EMR", "ITW",
    # сырьё и материалы
    "LIN", "APD", "SHW", "DOW", "NEM", "FCX", "NUE",
    # коммунальные услуги
    "NEE", "DUK", "SO", "D", "AEP", "EXC",
    # недвижимость
    "AMT", "PLD", "SPG", "O", "CCI", "EQIX",
]

MY_TICKERS = list(dict.fromkeys(BASE_TICKERS + EXTRA_TICKERS)) 

FACT_CONCEPTS = [
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "Revenues",
    "NetIncomeLoss",
    "Assets",
    "StockholdersEquity",
    "CashAndCashEquivalentsAtCarryingValue",
]

WORKERS = 4            
MIN_INTERVAL = 0.2     

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SQL_PATH = os.path.join(ROOT, "sql", "stg", "create_stg.sql")

_rate_lock = threading.Lock()
_last_call = [0.0]


def _throttle():
    """Общий ограничитель скорости для всех потоков."""
    with _rate_lock:
        wait = _last_call[0] + MIN_INTERVAL - time.time()
        if wait > 0:
            time.sleep(wait)
        _last_call[0] = time.time()


def get_json(url, retries=3, timeout=60):
    """GET с таймаутом и тремя попытками. После третьей неудачи бросает ошибку."""
    last = None
    for attempt in range(1, retries + 1):
        try:
            _throttle()
            r = requests.get(url, headers=HEADERS, timeout=timeout)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            last = e
            time.sleep(2 * attempt)
    raise RuntimeError(f"API недоступен после {retries} попыток: {url}: {last}")


def clean(v):
    if v is None:
        return None
    if isinstance(v, float) and v != v:
        return None
    if isinstance(v, str) and v == "":
        return None
    if hasattr(v, "item"):
        return v.item()
    return v


def get_ciks():
    data = get_json("https://www.sec.gov/files/company_tickers.json")
    by_ticker = {x["ticker"]: int(x["cik_str"]) for x in data.values()}
    result, missing, seen = {}, [], set()
    for t in MY_TICKERS:
        cik = by_ticker.get(t)
        if cik is None:
            missing.append(t)
            continue
        if cik in seen:
            continue
        seen.add(cik)
        result[t] = cik
    if missing:
        print("Не найдены в справочнике SEC и пропущены:", missing)
    print("Компаний к загрузке:", len(result))
    return result


def _load(dag_id, task_name, table, columns, ds, rows):
    """Журнал + удалить строки за ds + вставить, одной транзакцией."""
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    cur = conn.cursor()
    cur.execute(
        "INSERT INTO sovetbekuulu_stg.etl_load_log (dag_id, task_name, target_table, ds, status) "
        "VALUES (%s,%s,%s,%s,'running') RETURNING id",
        (dag_id, task_name, table, ds),
    )
    log_id = cur.fetchone()[0]
    conn.commit()
    try:
        cur.execute(f"DELETE FROM sovetbekuulu_stg.{table} WHERE _ds = %s", (ds,))
        execute_values(
            cur,
            f"INSERT INTO sovetbekuulu_stg.{table} ({', '.join(columns)}) VALUES %s",
            rows,
            page_size=10000,
        )
        cur.execute(
            "UPDATE sovetbekuulu_stg.etl_load_log SET status='success', rows_loaded=%s, "
            "finished_at=clock_timestamp() WHERE id=%s",
            (len(rows), log_id),
        )
        conn.commit()
    except Exception as e:
        conn.rollback()
        cur.execute(
            "UPDATE sovetbekuulu_stg.etl_load_log SET status='failed', error_message=%s, "
            "finished_at=clock_timestamp() WHERE id=%s",
            (str(e)[:2000], log_id),
        )
        conn.commit()
        raise
    finally:
        conn.close()


def _upsert_companies(companies):
    """Обновляет таблицу-источник CDC. Меняет строку только если атрибуты реально изменились."""
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    cur = conn.cursor()
    execute_values(
        cur,
        """
        INSERT INTO sovetbekuulu.company
            (cik, ticker, name, exchange, sic, sic_description, state_of_inc)
        VALUES %s
        ON CONFLICT (cik) DO UPDATE SET
            ticker = EXCLUDED.ticker, name = EXCLUDED.name, exchange = EXCLUDED.exchange,
            sic = EXCLUDED.sic, sic_description = EXCLUDED.sic_description,
            state_of_inc = EXCLUDED.state_of_inc, updated_at = now()
        WHERE (company.ticker, company.name, company.exchange, company.sic,
               company.sic_description, company.state_of_inc)
              IS DISTINCT FROM
              (EXCLUDED.ticker, EXCLUDED.name, EXCLUDED.exchange, EXCLUDED.sic,
               EXCLUDED.sic_description, EXCLUDED.state_of_inc)
        """,
        companies,
    )
    conn.commit()
    conn.close()
    print("Справочник компаний (источник CDC) обновлён:", len(companies))


def create_tables(**context):
    with open(SQL_PATH, encoding="utf-8") as f:
        sql = f.read()
    conn = PostgresHook(postgres_conn_id=CONN_ID).get_conn()
    cur = conn.cursor()
    cur.execute(sql)
    conn.commit()
    conn.close()


def _fetch_filings(item, ds):
    ticker, cik = item
    j = get_json(f"https://data.sec.gov/submissions/CIK{cik:010d}.json", timeout=30)
    df = pd.DataFrame(j["filings"]["recent"])[["accessionNumber", "form", "filingDate", "reportDate"]]
    rows = [(clean(a), cik, clean(f), clean(fd), clean(rd), ds, "sec_submissions")
            for a, f, fd, rd in df.itertuples(index=False, name=None)]
    company = (
        cik,
        (j.get("tickers") or [ticker])[0],
        j.get("name"),
        (j.get("exchanges") or [None])[0],
        clean(j.get("sic")),
        clean(j.get("sicDescription")),
        clean(j.get("stateOfIncorporation")),
    )
    return rows, company


def load_filings(**context):
    ds = context["ds"]
    items = list(get_ciks().items())
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        results = list(pool.map(lambda it: _fetch_filings(it, ds), items))
    rows = [r for rs, _ in results for r in rs]
    companies = [c for _, c in results]
    _load(context["dag"].dag_id, "load_filings", "stg_filing",
          ["accession_number", "cik", "form", "filing_date", "report_date", "_ds", "_source"], ds, rows)
    _upsert_companies(companies)


def _fetch_facts(item, ds):
    ticker, cik = item
    j = get_json(f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json")
    gaap = j.get("facts", {}).get("us-gaap", {})
    rows = []
    for tag in FACT_CONCEPTS:
        for it in gaap.get(tag, {}).get("units", {}).get("USD", []):
            rows.append((
                cik, tag, clean(it.get("start")), it["end"], clean(it.get("val")),
                clean(it.get("accn")), clean(it.get("fy")), clean(it.get("fp")),
                clean(it.get("form")), clean(it.get("filed")), clean(it.get("frame")),
                ds, "sec_companyfacts",
            ))
    return rows


def load_facts(**context):
    ds = context["ds"]
    items = list(get_ciks().items())
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        results = list(pool.map(lambda it: _fetch_facts(it, ds), items))
    rows = [r for rs in results for r in rs]
    _load(context["dag"].dag_id, "load_facts", "stg_fact",
          ["cik", "concept", "period_start", "period_end", "val", "accn", "fy", "fp", "form",
           "filed", "frame", "_ds", "_source"], ds, rows)