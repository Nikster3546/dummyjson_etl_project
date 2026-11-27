"""Загрузка слоя staging в детальный слой DWH (upsert, SCD2, секционирование)."""
from datetime import date

import pandas as pd
from sqlalchemy import create_engine, text

from etl.config import env, get_config
from etl.logging_setup import get_logger
from etl.storage import read_parquet

log = get_logger(__name__)


class LoadError(RuntimeError):
    pass


VERSION_COLS = ["product_id", "title", "brand", "category", "price_usd",
                "stock", "rating", "valid_from"]
INSERT_VERSION = """
    INSERT INTO dds.dim_product (product_id, title, brand, category,
        price_usd, stock, rating, valid_from)
    VALUES (:product_id, :title, :brand, :category,
        :price_usd, :stock, :rating, :valid_from)"""
UPDATE_ATTRS = """
    UPDATE dds.dim_product d SET title = b.title, brand = b.brand,
        rating = b.rating FROM buf.products b
    WHERE d.product_id = b.product_id AND d.valid_to = :o"""
FACT_UPSERT = """
    INSERT INTO dds.fact_sales (order_id, line_no, date_key, product_key,
        customer_key, quantity, price_usd, discount_pct, revenue_usd,
        revenue_rub, order_status)
    SELECT s.order_id, s.line_no, to_char(s.order_date, 'YYYYMMDD')::int,
           p.product_key, c.customer_key, s.quantity, s.price_usd,
           s.discount_pct, s.revenue_usd, s.revenue_rub, s.status
    FROM buf.sales s
    JOIN dds.dim_product p ON p.product_id = s.product_id
         AND s.order_date >= p.valid_from AND s.order_date < p.valid_to
    JOIN dds.dim_customer c ON c.customer_id = s.customer_id
    ON CONFLICT (order_id, line_no, date_key) DO UPDATE SET
        quantity = EXCLUDED.quantity, price_usd = EXCLUDED.price_usd,
        discount_pct = EXCLUDED.discount_pct,
        revenue_usd = EXCLUDED.revenue_usd,
        revenue_rub = EXCLUDED.revenue_rub,
        order_status = EXCLUDED.order_status"""


def engine():
    return create_engine(env("DWH_URL"), pool_pre_ping=True)


def _buffer(conn, df: pd.DataFrame, name: str) -> None:
    # Pass the owning SQLAlchemy Engine: pandas 2.2 may treat a SQLAlchemy
    # Connection from SQLAlchemy 1.4 as a generic DBAPI connection and then
    # fail trying to call .cursor() on it. The buffer is disposable staging;
    # use a separate engine connection for its replace/insert operation.
    df.to_sql(name, conn.engine, schema="buf", if_exists="replace", index=False,
              method="multi", chunksize=5000)


def load_dim_customer(conn, users: pd.DataFrame) -> None:
    _buffer(conn, users[["customer_id", "gender", "age_group", "city", "country"]], "customers")
    conn.execute(text("""
        INSERT INTO dds.dim_customer (customer_id, gender, age_group, city, country)
        SELECT customer_id, gender, age_group, city, country FROM buf.customers
        ON CONFLICT (customer_id) DO UPDATE SET gender = EXCLUDED.gender,
            age_group = EXCLUDED.age_group, city = EXCLUDED.city, country = EXCLUDED.country"""))


def load_dim_product_scd2(conn, products: pd.DataFrame,
                          load_date: date) -> dict:
    """SCD2: при изменении цены, категории или остатка версия закрывается."""
    cfg = get_config()["scd2"]
    tracked = cfg["tracked_columns"]
    opened = date.fromisoformat(cfg["open_valid_to"])
    first = date.fromisoformat(cfg["first_valid_from"])

    current = pd.read_sql(text(
        "SELECT product_key, product_id, price_usd, category, stock "
        "FROM dds.dim_product WHERE valid_to = :o"), conn, params={"o": opened})
    current["price_usd"] = current["price_usd"].astype("float64")
    m = products.merge(current, on="product_id", how="left",
                       suffixes=("", "_cur"), indicator=True)
    is_new = m["_merge"] == "left_only"
    diff = pd.concat([m[c] != m[f"{c}_cur"] for c in tracked], axis=1)
    changed = ~is_new & diff.any(axis=1)

    if changed.any():                                # закрываем версии
        keys = m.loc[changed, "product_key"].astype(int).tolist()
        conn.execute(text("UPDATE dds.dim_product SET valid_to = :d "
                          "WHERE product_key = ANY(:k)"),
                     {"d": load_date, "k": keys})
    new = m[is_new | changed].copy()                 # добавляем версии
    new["valid_from"] = [first if n else load_date
                         for n in is_new[is_new | changed]]
    if len(new):
        rows = new[VERSION_COLS].to_dict("records")
        conn.execute(text(INSERT_VERSION), rows)
    _buffer(conn, products[["product_id", "title", "brand", "rating"]], "products")
    conn.execute(text(UPDATE_ATTRS), {"o": opened})
    return {"new": int(is_new.sum()), "changed": int(changed.sum())}


def load_currency(conn, rates: pd.DataFrame) -> None:
    rates = rates.assign(date_key=pd.to_datetime(rates["rate_date"]).dt.strftime("%Y%m%d").astype(int))
    _buffer(conn, rates[["date_key", "char_code", "rate_rub"]], "rates")
    conn.execute(text("""
        INSERT INTO dds.fact_currency_rate SELECT date_key, char_code, rate_rub FROM buf.rates
        ON CONFLICT (date_key, char_code) DO UPDATE SET rate_rub = EXCLUDED.rate_rub"""))


def load_fact_sales(conn, lines: pd.DataFrame) -> int:
    if lines.empty:
        return 0
    for month in pd.to_datetime(lines["order_date"]).dt.to_period("M").unique():
        conn.execute(text("SELECT dds.ensure_fact_partition(:d)"), {"d": month.start_time.date()})
    _buffer(conn, lines.drop(columns=["updated_at", "load_date"]), "sales")
    result = conn.execute(text(FACT_UPSERT))
    if result.rowcount != len(lines):
        raise LoadError(f"В факты попало {result.rowcount} из {len(lines)} "
                        "строк: нет товара или покупателя в измерениях")
    return result.rowcount


def run_load_dds(load_date: str) -> dict:
    """Все таблицы слоя dds обновляются в одной транзакции: либо все, либо ни одной."""
    ld = date.fromisoformat(load_date)
    with engine().begin() as conn:
        load_dim_customer(conn, read_parquet("users", load_date))
        scd = load_dim_product_scd2(conn, read_parquet("products", load_date), ld)
        load_currency(conn, read_parquet("currency_rates", load_date))
        rows = load_fact_sales(conn, read_parquet("sales_lines", load_date))
    log.info("dds: SCD2 %s, строк фактов %s", scd, rows)
    return {"scd2": scd, "fact_rows": rows}
