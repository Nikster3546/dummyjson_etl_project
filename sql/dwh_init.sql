CREATE SCHEMA IF NOT EXISTS etl;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS buf;     -- буферные таблицы текущего прогона

CREATE TABLE etl.watermark (
    source text NOT NULL, load_date date NOT NULL,
    watermark timestamptz NOT NULL, saved_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, load_date));

CREATE TABLE dds.dim_date (
    date_key int PRIMARY KEY, date date NOT NULL UNIQUE, day_of_week smallint NOT NULL,
    month smallint NOT NULL, quarter smallint NOT NULL, year smallint NOT NULL);
INSERT INTO dds.dim_date
SELECT to_char(d, 'YYYYMMDD')::int, d, EXTRACT(isodow FROM d), EXTRACT(month FROM d),
       EXTRACT(quarter FROM d), EXTRACT(year FROM d)
FROM (SELECT generate_series('2020-01-01'::date, '2035-12-31'::date, interval '1 day')::date AS d) g;

CREATE TABLE dds.dim_customer (
    customer_key serial PRIMARY KEY, customer_id int NOT NULL UNIQUE, gender text,
    age_group text, city text, country text);

CREATE TABLE dds.dim_product (                       -- SCD тип 2
    product_key serial PRIMARY KEY, product_id int NOT NULL, title text NOT NULL,
    brand text NOT NULL, category text NOT NULL, price_usd numeric(12,2) NOT NULL,
    stock int NOT NULL, rating numeric(3,2),
    valid_from date NOT NULL, valid_to date NOT NULL DEFAULT '9999-12-31',
    UNIQUE (product_id, valid_from));

CREATE TABLE dds.fact_currency_rate (
    date_key int NOT NULL REFERENCES dds.dim_date, char_code text NOT NULL,
    rate_rub numeric(14,4) NOT NULL, PRIMARY KEY (date_key, char_code));

CREATE TABLE dds.fact_sales (
    order_id bigint NOT NULL, line_no int NOT NULL,
    date_key int NOT NULL REFERENCES dds.dim_date,
    product_key int NOT NULL REFERENCES dds.dim_product,
    customer_key int NOT NULL REFERENCES dds.dim_customer,
    quantity int NOT NULL CHECK (quantity > 0),
    price_usd numeric(12,2) NOT NULL, discount_pct numeric(5,2) NOT NULL,
    revenue_usd numeric(14,2) NOT NULL, revenue_rub numeric(16,2) NOT NULL,
    order_status text NOT NULL,
    PRIMARY KEY (order_id, line_no, date_key)
) PARTITION BY RANGE (date_key);

CREATE FUNCTION dds.ensure_fact_partition(p_date date)
RETURNS void LANGUAGE plpgsql AS $$
DECLARE m date := date_trunc('month', p_date)::date;
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS dds.%I PARTITION OF dds.fact_sales '
        'FOR VALUES FROM (%s) TO (%s)',
        'fact_sales_' || to_char(m, 'YYYYMM'), to_char(m, 'YYYYMMDD'),
        to_char((m + interval '1 month')::date, 'YYYYMMDD'));
END $$;

CREATE TABLE mart.mart_sales_daily (
    date_key int PRIMARY KEY, orders_cnt int, revenue_usd numeric(16,2),
    revenue_rub numeric(18,2), aov_rub numeric(14,2));
CREATE TABLE mart.mart_category_month (
    month date, category text, brand text, units int, revenue_usd numeric(16,2),
    revenue_rub numeric(18,2), avg_discount_pct numeric(6,2), PRIMARY KEY (month, category, brand));
CREATE TABLE mart.mart_product_abc (
    month date, product_id int, revenue_rub numeric(18,2), share_pct numeric(8,4),
    cum_share_pct numeric(8,4), abc_class char(1), PRIMARY KEY (month, product_id));
CREATE TABLE mart.mart_stock_risk (
    as_of_date date, product_id int, title text, stock int, units_7d int, at_risk boolean,
    PRIMARY KEY (as_of_date, product_id));
