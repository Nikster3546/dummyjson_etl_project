"""Задача transform: читает слой raw, пишет слой staging в формате Parquet."""
import json

from etl.config import get_config
from etl.logging_setup import get_logger
from etl.storage import get_bytes, get_json, put_parquet, raw_key, read_all_parquet
from etl.transform import clean

log = get_logger(__name__)


def _jsonl(raw_bucket: str, key: str) -> list[dict]:
    text = get_bytes(raw_bucket, key).decode("utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def run_transform(load_date: str) -> dict[str, int]:
    cfg = get_config()
    rb = cfg["storage"]["raw_bucket"]
    out = {}

    prod = clean.transform_products(get_json(rb, raw_key("dummyjson", "products", load_date, "products.json")), load_date)
    out["products"], out["reviews"] = prod["products"], prod["reviews"]
    out["categories"] = clean.transform_categories(
        get_json(rb, raw_key("dummyjson", "categories", load_date, "categories.json")), load_date)
    out["users"] = clean.transform_users(
        get_json(rb, raw_key("dummyjson", "users", load_date, "users.json")), load_date)
    out.update(clean.transform_carts(
        get_json(rb, raw_key("dummyjson", "carts", load_date, "carts.json")), load_date))

    rates = clean.transform_rates(
        get_bytes(rb, raw_key("cbr", "xml_daily", load_date, "xml_daily.xml")), cfg["cbr"]["currencies"])
    out["currency_rates"] = rates.assign(load_date=load_date)
    put_parquet(out["currency_rates"], "currency_rates", load_date)
    history = read_all_parquet("currency_rates")        # курсы за все загруженные даты
    history["rate_date"] = history["rate_date"].astype("datetime64[ns]")

    orders = clean.transform_orders(
        _jsonl(rb, raw_key("shop_oltp", "orders", load_date, "orders.jsonl")),
        _jsonl(rb, raw_key("shop_oltp", "order_items", load_date, "order_items.jsonl")),
        history, load_date)
    out.update(orders)

    for name, df in out.items():
        if name != "currency_rates":
            put_parquet(df, name, load_date)
        log.info("staging/%s: %s строк", name, len(df))
    return {k: len(v) for k, v in out.items()}
