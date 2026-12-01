# Хранилище данных SEC EDGAR

Финальный проект курса Data Engineering (AI Academy).

Автоматическое хранилище данных об отчётности публичных компаний США. Данные забираются из открытого API регулятора SEC, проходят через слои **STG → ODS → DDS → Datamart**, проверяются и превращаются в готовые витрины и дашборд.

**Вопрос, на который отвечает проект:** какие отрасли и компании растут быстрее всех, а какие теряют деньги — без часов ручного разбора тысяч JSON-файлов.

---

## Ключевые цифры

| Показатель | Значение |
|---|---|
| Компаний | 157 из 76 отраслей |
| Строк за один запуск | ≈ 391 тыс. (239 228 подач + 151 776 показателей в STG) |
| Фактов в DDS | ≈ 150 тыс. |
| Задач в Airflow | 25 (19 в DAG 1 + 6 в DAG 2) |
| Весь путь от API до витрин | ≈ 2,5 мин (лимит — 10 мин) |
| Задержка CDC до ODS | ≈ 1 сек (норма — 30 сек) |
| Проверки качества | 10 в Airflow + 8 тестов dbt |
| Витрин | 5 (4 в DAG + 1 в dbt) |

---

## Стек

| Инструмент | Для чего |
|---|---|
| **Apache Airflow 2.10** | Оркестрация: 2 DAG, запуск второго через `TriggerDagRunOperator` |
| **PostgreSQL** | Основное хранилище (все слои) |
| **Debezium + Kafka + JDBC sink** | CDC: поток изменений справочника компаний |
| **dbt 1.8** | Пятая витрина и 8 тестов |
| **ClickHouse** | Копия витрины для быстрой аналитики |
| **Superset** | Дашборд |
| **Python** (`requests`, `psycopg2`) | Загрузка из API SEC |

---

## Архитектура

```mermaid
flowchart LR
    API["SEC API<br/>submissions · companyfacts"]

    subgraph DAG1["DAG 1 · final_sovetbekuulu_pipeline"]
        STG["STG<br/>сырьё"] --> ODS["ODS<br/>очищено"] --> DDS["DDS / Core<br/>модель"] --> QC{"10 проверок<br/>качества"}
    end

    subgraph DAG2["DAG 2 · final_sovetbekuulu_datamart"]
        DM["Datamart<br/>4 витрины"]
    end

    API --> STG
    QC -- "trigger" --> DM
    DM --> CH["ClickHouse<br/>копия витрины"]
    DM --> SS["Superset<br/>дашборд"]
    DDS --> DBT["dbt<br/>5-я витрина + 8 тестов"]

    PG["PostgreSQL<br/>справочник company"] --> DBZ["Debezium<br/>читает WAL"] --> K["Kafka<br/>топик"] --> SINK["JDBC sink"] --> ODS
    STG -. "наполнение справочника" .-> PG
```

**Основной поток (пакетный).** DAG 1 загружает данные из API SEC в STG, очищает их в ODS, строит модель в DDS и запускает проверки качества. Если все проверки прошли, DAG 1 сам запускает DAG 2, который строит витрины и копирует одну из них в ClickHouse.

**Поток изменений (CDC).** Справочник компаний меняется в любой момент. Debezium читает журнал изменений PostgreSQL (WAL), отправляет события в Kafka, а JDBC sink делает upsert в `ods_company` примерно за 1 секунду. В DDS (с историей SCD2) изменение попадает при следующем запуске DAG 1.

Подход — **ELT**: данные сначала загружаются как есть, а все преобразования выполняются SQL внутри базы.

---

## Источник данных

API [data.sec.gov](https://www.sec.gov/search-filings/edgar-application-programming-interfaces) — бесплатный, официальный.

| Адрес | Что даёт |
|---|---|
| `/submissions/CIK##########.json` | Список всех документов компании |
| `/api/xbrl/companyfacts/CIK##########.json` | Все финансовые показатели (XBRL) |

**Правила SEC соблюдаются:** не больше 10 запросов в секунду и `User-Agent` с контактом. Загрузчик работает в 4 потока с общим ограничителем ≤ 5 запросов/сек, делает 3 повтора и использует таймауты.

**Берём 6 тегов XBRL → 5 метрик:**

| Тег | Метрика |
|---|---|
| `RevenueFromContractWithCustomerExcludingAssessedTax`, `Revenues` | Выручка |
| `NetIncomeLoss` | Чистая прибыль / убыток |
| `Assets` | Активы |
| `StockholdersEquity` | Собственный капитал |
| `CashAndCashEquivalentsAtCarryingValue` | Деньги и эквиваленты |

---

## Слои хранилища

| Слой | Схема | Таблицы | Что происходит |
|---|---|---|---|
| **STG** | `sovetbekuulu_stg` | `stg_filing`, `stg_fact`, `etl_load_log` | Данные как пришли, все формы документов. Технические поля `_ds`, `_source`, `_loaded_at` |
| **ODS** | `sovetbekuulu_ods` | `ods_filing`, `ods_fact`, `ods_company` | Дедупликация, отбор ключевых форм: 10-K, 10-K/A, 10-Q, 10-Q/A, 8-K |
| **DDS** | `sovetbekuulu_dds` | `dds_dim_*`, `dds_fact_*`, `dds_ref_metric_tag` | Модель: измерения и факты, история изменений |
| **Datamart** | `sovetbekuulu_datamart` | `dm_*` | Денормализованные таблицы для аналитики |

### Модель DDS

Тип модели — **созвездие (galaxy schema)** с элементами снежинки.

```mermaid
erDiagram
    dds_dim_industry ||--o{ dds_dim_company : "sic"
    dds_dim_company ||--o{ dds_fact_filing : "cik"
    dds_dim_company ||--o{ dds_fact_financial : "cik"
    dds_dim_form ||--o{ dds_fact_filing : "form"
    dds_dim_metric ||--o{ dds_fact_financial : "metric_code"
    dds_dim_metric ||--o{ dds_ref_metric_tag : "metric_code"
    dds_dim_date ||--o{ dds_fact_filing : "дата подачи"
    dds_dim_date ||--o{ dds_fact_financial : "дата периода"
```

- **Факты:** `fact_filing` (строка = один отчёт), `fact_financial` (строка = одна цифра компании по метрике за период).
- **Общие измерения:** `dim_company`, `dim_date`.
- **Снежинка:** отрасль вынесена из компании (`dim_industry`), теги XBRL — из метрики (`ref_metric_tag`).

### История изменений

| Таблица | Подход |
|---|---|
| `dim_company` | **SCD2**: `valid_from`, `valid_to`, `is_current`; уникальный частичный индекс на текущую версию |
| `dim_industry`, `dim_form`, `dim_metric`, `ref_metric_tag` | **SCD1**: перезапись |
| Факты | Только добавление; актуальная версия цифры (с учётом исправленных отчётов 10-K/A, 10-Q/A) помечена `is_latest` |

Подробное описание модели: [`docs/data_model.md`](docs/data_model.md).

---

## Витрины

| Витрина | Что показывает | Где строится |
|---|---|---|
| `dm_filing_daily` | Количество подач по дням и формам | DAG 2 |
| `dm_industry_financials` | Показатели по отраслям и годам (копия в ClickHouse) | DAG 2 |
| `dm_company_growth` | Рост выручки и прибыль компаний год к году, флаг убытка | DAG 2 |
| `dm_industry_growth` | Рост выручки по отраслям год к году | DAG 2 |
| `dm_company_summary` | Сводка по компаниям | dbt |

---

## Оркестрация

**DAG 1 — `sovetbekuulu.final_sovetbekuulu_pipeline`** (19 задач):

```
create_stg_tables → load_stg_filing → load_stg_fact
→ create_ods_tables → load_ods_filing → load_ods_fact
→ create_dds_tables → [dim_metric → ref_metric_tag → fact_financial → update_fact_latest,
                       dim_date, dim_form → fact_filing, dim_industry, dim_company]
→ check_quality → trigger_datamart_dag
```

**DAG 2 — `sovetbekuulu.final_sovetbekuulu_datamart`** (6 задач):

```
create_datamart_tables → [dm_filing_daily,
                          dm_industry_financials → copy_dm_industry_to_clickhouse,
                          dm_company_growth → dm_industry_growth]
```

DAG 2 запускается из DAG 1 через `TriggerDagRunOperator` только после успешных проверок качества.

---

## Качество данных

**10 проверок** в `dag/quality_checks.py`, задача `check_quality`. Если хотя бы одна не прошла, задача падает, и витрины не строятся. Каждая проверка пишет результат в `etl_load_log`.

| Слой | Проверка | Что ловит |
|---|---|---|
| STG | Подачи не пустые | API ничего не вернул |
| STG | Показатели не пустые | Пустой ответ по показателям |
| ODS | Нет дублей подач | Один отчёт загрузился дважды |
| ODS | Нет дублей показателей | Одна цифра попала дважды |
| DDS | Одна текущая версия компании | Ошибка SCD2 |
| DDS | Одно актуальное значение на период | Две цифры с `is_latest` |
| DDS | Тип формы есть в `dim_form` | Неизвестная форма |
| DDS | Компания есть в `dim_company` | Отчёты без компании |
| DDS | Начало периода ≤ конца | Некорректные даты |
| ODS → DDS | Число подач совпадает | Потеря строк между слоями |

**8 тестов dbt** (`not_null`, `unique` и др.) проверяют витрину `dm_company_summary`.

### Реальный случай

После простоя PostgreSQL удалил старую часть WAL, и слот репликации Debezium перешёл в статус `lost`. CDC остановился, новые компании не дошли до справочника. Проверка «Компания есть в справочнике» нашла **19 935 отчётов без компании** и остановила построение витрин. Решение: сброс offset коннектора, пересоздание слота и `snapshot.mode = when_needed`, чтобы коннектор сам перечитывал таблицу при потере позиции.

---

## Идемпотентность

Повторный запуск не создаёт дублей:

| Слой | Подход |
|---|---|
| STG, ODS | `DELETE` за дату загрузки `_ds` + `INSERT` в одной транзакции |
| DDS | `INSERT ... ON CONFLICT` |
| Витрины | Полная пересборка |
| ClickHouse | `TRUNCATE` + `INSERT` |

Каждая задача записывает старт, окончание, статус и число строк в журнал `sovetbekuulu_stg.etl_load_log`.

---

## Структура репозитория

```
.
├── README.md
├── docs/
│   └── data_model.md            # описание модели данных
├── dag/
│   ├── final_sovetbekuulu_pipeline.py   # DAG 1
│   ├── final_sovetbekuulu_datamart.py   # DAG 2
│   ├── stg_loaders.py           # загрузка из API SEC
│   ├── ods_loaders.py
│   ├── dds_loaders.py
│   ├── dm_loaders.py
│   ├── ch_loaders.py            # копия в ClickHouse
│   └── quality_checks.py        # 10 проверок
├── sql/
│   ├── stg/                     # DDL слоя STG
│   ├── ods/                     # DDL и загрузка ODS
│   ├── dds/                     # DDL, измерения, факты, SCD2
│   └── datamart/                # витрины
├── cdc/
│   ├── company-source.json      # Debezium (source)
│   ├── company-sink.json        # JDBC sink
│   └── register.py              # регистрация коннекторов
└── dbt/
    ├── dbt_project.yml
    ├── profiles.yml
    └── models/
        ├── company_current.sql
        ├── dm_company_summary.sql
        └── schema.yml           # sources и 8 тестов
```

---

## Как запустить

Проект рассчитан на стенд AI Academy (JupyterLab, общий Airflow, PostgreSQL, Kafka Connect, ClickHouse, Superset).

**1. Подключения в Airflow** (Admin → Connections):
- `aiacademy_pg_sovetbekuulu` — PostgreSQL;
- `aiacademy_ch_sovetbekuulu` — ClickHouse (HTTP).

**2. Код** положить в папку DAG на стенде. Airflow подхватит оба DAG с префиксом `sovetbekuulu.`.

**3. CDC.** Пароль передаётся через переменную окружения и не хранится в файлах:

```bash
export PG_PASSWORD='***'
python cdc/register.py
```

Скрипт подставляет пароль из окружения в конфиги и регистрирует коннекторы `company-source-sovetbekuulu` и `company-sink-sovetbekuulu` через REST API Kafka Connect.

**4. Запуск конвейера.** В Airflow запустить `sovetbekuulu.final_sovetbekuulu_pipeline`. DAG 2 запустится автоматически.

**5. dbt:**

```bash
cd dbt
export PG_PASSWORD='***'
dbt run
dbt test
```

---

## Безопасность

- Пароли и ключи не хранятся в коде и в репозитории: только в Airflow Connections и переменных окружения.
- `profiles.yml` dbt и `register.py` читают пароль через `env_var` и `os.environ`.
- `register.py` не выводит ответ API, где может оказаться конфиг с паролем.

---

## Результаты (2025 финансовый год)

| Вывод | Данные |
|---|---|
| Быстрее всех растут отрасли | Полупроводники +40%, брокеры +20%, IT-сервисы +17% |
| Лидеры роста выручки | NVIDIA +114%, Micron +49%, Eli Lilly +45% |
| Крупнейшие убытки | Kraft Heinz −5,8 млрд $, Dollar Tree −3,0 млрд $, Estée Lauder −1,1 млрд $ |

---

## Ограничения и планы

**Известные ограничения:**
- Факты связаны с компанией по `cik`, а не по суррогатному ключу версии SCD2.
- dbt запускается вручную, вне Airflow.
- Нет алертов и расписания.
- Снимки STG накапливаются без очистки; витрины пересобираются целиком.

**Планы развития:**
- Ночные архивы SEC (`companyfacts.zip`, `submissions.zip`) и инкрементальная загрузка — для масштаба до всех ~10 000 компаний.
- Секционирование STG по `_ds` и политика хранения.
- Запуск dbt из Airflow, перенос всех витрин в dbt, инкрементальные модели.
- Алерты в Telegram при падении DAG и отставании слота репликации CDC.
- ИИ-ассистент Text-to-SQL по витринам и анализ текстов отчётов.

---

## Автор

**Советбек уулу Арнал** — Data Engineer, Бишкек.
