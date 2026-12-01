{{ config(materialized='ephemeral') }}

select cik, ticker, name, sic
from {{ source('dds', 'dds_dim_company') }}
where is_current