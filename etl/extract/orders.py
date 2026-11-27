"""Инкрементальное извлечение заказов из OLTP PostgreSQL по полю updated_at."""
import json

import psycopg2
from psycopg2.extras import RealDictCursor

from etl.config import env, get_config
from etl.logging_setup import get_logger
from etl.storage import put_bytes, raw_key

log = get_logger(__name__)
EPOCH = "1970-01-01 00:00:00+00"

ORDERS_SQL = """
    SELECT order_id, customer_id, order_date, status, total_amount, created_at, updated_at
    FROM orders
    WHERE updated_at > %(lo)s AND updated_at <= %(hi)s
    ORDER BY updated_at, order_id"""

ITEMS_SQL = """
    SELECT i.order_id, i.line_no, i.product_id, i.quantity, i.price_usd, i.discount_pct,
           i.updated_at, o.customer_id, o.order_date, o.status
    FROM order_items i JOIN orders o USING (order_id)
    WHERE i.updated_at > %(lo)s AND i.updated_at <= %(hi)s
    ORDER BY i.updated_at, i.order_id, i.line_no"""


QUERIES = {"orders": ORDERS_SQL, "order_items": ITEMS_SQL}


def _previous_watermark(dwh, source: str, load_date: str) -> str:
    with dwh.cursor() as cur:
        cur.execute("SELECT max(watermark) FROM etl.watermark WHERE source=%s AND load_date<%s",
                    (source, load_date))
        value = cur.fetchone()[0]
    return value.isoformat() if value else EPOCH


def _save_watermark(dwh, source: str, load_date: str, value: str) -> None:
    with dwh.cursor() as cur:
        cur.execute("""INSERT INTO etl.watermark (source, load_date, watermark) VALUES (%s,%s,%s)
                       ON CONFLICT (source, load_date)
                       DO UPDATE SET watermark = EXCLUDED.watermark, saved_at = now()""",
                    (source, load_date, value))


def _to_jsonl(rows: list[dict]) -> bytes:
    lines = (json.dumps(r, default=str, ensure_ascii=False) for r in rows)
    return "\n".join(lines).encode("utf-8")


def extract_orders(load_date: str, window_end: str) -> dict:
    """Выбирает строки с updated_at в интервале (предыдущая метка; window_end].

    Верхняя граница фиксирована временем окончания интервала запуска, поэтому
    повторный запуск за ту же дату выбирает те же строки (NFR-3)."""
    bucket = get_config()["storage"]["raw_bucket"]
    stats = {}
    with psycopg2.connect(env("OLTP_DSN")) as oltp, \
            psycopg2.connect(env("DWH_DSN")) as dwh:
        for source, sql in QUERIES.items():
            lo = _previous_watermark(dwh, source, load_date)
            with oltp.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(sql, {"lo": lo, "hi": window_end})
                rows = cur.fetchall()
            key = raw_key("shop_oltp", source, load_date, f"{source}.jsonl")
            put_bytes(bucket, key, _to_jsonl(rows))
            mark = max((r["updated_at"] for r in rows), default=None)
            _save_watermark(dwh, source, load_date,
                            mark.isoformat() if mark else lo)
            stats[source] = len(rows)
            log.info("raw/shop_oltp/%s: строк %s, окно (%s; %s]",
                     source, len(rows), lo, window_end)
    return stats
