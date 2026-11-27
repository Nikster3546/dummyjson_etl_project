-- Витрины пересоздаются целиком в одной транзакции (объём хранилища мал, NFR-3)
-- @@
TRUNCATE mart.mart_sales_daily
-- @@
INSERT INTO mart.mart_sales_daily
SELECT date_key, COUNT(DISTINCT order_id), SUM(revenue_usd), SUM(revenue_rub),
       ROUND(SUM(revenue_rub) / NULLIF(COUNT(DISTINCT order_id), 0), 2)
FROM dds.fact_sales WHERE order_status <> ALL (:excluded) GROUP BY date_key
-- @@
TRUNCATE mart.mart_category_month
-- @@
INSERT INTO mart.mart_category_month
SELECT date_trunc('month', d.date)::date, p.category, p.brand, SUM(f.quantity),
       SUM(f.revenue_usd), SUM(f.revenue_rub), ROUND(AVG(f.discount_pct), 2)
FROM dds.fact_sales f
JOIN dds.dim_product p ON p.product_key = f.product_key
JOIN dds.dim_date d ON d.date_key = f.date_key
WHERE f.order_status <> ALL (:excluded) GROUP BY 1, 2, 3
-- @@
TRUNCATE mart.mart_product_abc
-- @@
INSERT INTO mart.mart_product_abc
WITH m AS (
    SELECT date_trunc('month', d.date)::date AS month, p.product_id,
           SUM(f.revenue_rub) AS revenue_rub
    FROM dds.fact_sales f
    JOIN dds.dim_product p ON p.product_key = f.product_key
    JOIN dds.dim_date d ON d.date_key = f.date_key
    WHERE f.order_status <> ALL (:excluded) GROUP BY 1, 2),
r AS (
    SELECT *, revenue_rub * 100.0
              / SUM(revenue_rub) OVER (PARTITION BY month) AS share_pct
    FROM m),
c AS (
    SELECT *, SUM(share_pct) OVER (
               PARTITION BY month ORDER BY revenue_rub DESC, product_id
               ROWS UNBOUNDED PRECEDING) AS cum_share_pct
    FROM r)
SELECT month, product_id, revenue_rub, share_pct, cum_share_pct,
       CASE WHEN cum_share_pct - share_pct < 80 THEN 'A'
            WHEN cum_share_pct - share_pct < 95 THEN 'B' ELSE 'C' END
FROM c
-- @@
DELETE FROM mart.mart_stock_risk WHERE as_of_date = CAST(:as_of AS date)
-- @@
INSERT INTO mart.mart_stock_risk
SELECT CAST(:as_of AS date), p.product_id, p.title, p.stock, COALESCE(s.units, 0),
       p.stock < COALESCE(s.units, 0)
FROM dds.dim_product p
LEFT JOIN (
    SELECT p2.product_id, SUM(f.quantity) AS units
    FROM dds.fact_sales f
    JOIN dds.dim_product p2 ON p2.product_key = f.product_key
    JOIN dds.dim_date d ON d.date_key = f.date_key
    WHERE d.date > CAST(:as_of AS date) - 7 AND d.date <= CAST(:as_of AS date)
      AND f.order_status <> ALL (:excluded)
    GROUP BY p2.product_id) s ON s.product_id = p.product_id
WHERE p.valid_to = DATE '9999-12-31'
