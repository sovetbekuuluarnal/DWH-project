INSERT INTO sovetbekuulu_dds.dds_dim_date (date_key, year, quarter, month, day)
SELECT d::date,
       extract(year FROM d)::int,
       extract(quarter FROM d)::int,
       extract(month FROM d)::int,
       extract(day FROM d)::int
FROM generate_series('2000-01-01'::date, '2030-12-31'::date, interval '1 day') AS d
ON CONFLICT (date_key) DO NOTHING