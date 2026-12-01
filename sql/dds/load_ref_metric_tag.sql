INSERT INTO sovetbekuulu_dds.dds_ref_metric_tag (concept, metric_code, priority)
VALUES ('RevenueFromContractWithCustomerExcludingAssessedTax', 'REVENUE', 1),
       ('Revenues', 'REVENUE', 2),
       ('NetIncomeLoss', 'NET_INCOME', 1),
       ('Assets', 'TOTAL_ASSETS', 1),
       ('StockholdersEquity', 'EQUITY', 1),
       ('CashAndCashEquivalentsAtCarryingValue', 'CASH', 1)
ON CONFLICT (concept) DO UPDATE
   SET metric_code = EXCLUDED.metric_code, priority = EXCLUDED.priority