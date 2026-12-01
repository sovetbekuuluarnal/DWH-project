INSERT INTO sovetbekuulu_dds.dds_dim_metric (metric_code, metric_name, period_kind)
VALUES ('REVENUE', 'Revenue', 'duration'),
       ('NET_INCOME', 'Net income', 'duration'),
       ('TOTAL_ASSETS', 'Total assets', 'instant'),
       ('EQUITY', 'Stockholders equity', 'instant'),
       ('CASH', 'Cash and cash equivalents', 'instant')
ON CONFLICT (metric_code) DO UPDATE
   SET metric_name = EXCLUDED.metric_name, period_kind = EXCLUDED.period_kind