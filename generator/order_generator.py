"""Генератор заказов для рабочей базы shop-db.

Использует реальные идентификаторы товаров, покупателей и цены из API DummyJSON.
Создаёт заказы за указанную дату и меняет статус части прежних заказов, чтобы
сработало поле updated_at (проверка инкрементальной выборки)."""
import argparse
import random
from datetime import date

import psycopg2
import requests

from etl.config import env

API = "https://dummyjson.com"
STATUSES = ["new", "paid", "shipped", "delivered", "cancelled"]


def load_catalog():
    products = requests.get(f"{API}/products", params={"limit": 0, "select": "id,price,discountPercentage"},
                            timeout=30).json()["products"]
    users = requests.get(f"{API}/users", params={"limit": 0, "select": "id"}, timeout=30).json()["users"]
    return products, [u["id"] for u in users]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--orders", type=int, default=300)
    ap.add_argument("--date", default=date.today().isoformat())
    ap.add_argument("--dup-rate", type=float, default=0.01, help="доля дублей строк заказа")
    ap.add_argument("--ts", default=None,
                    help="время created_at/updated_at, например '2026-11-27 04:00:00+04'; "
                         "по умолчанию текущее (нужно, чтобы строки попали в окно прогона)")
    args = ap.parse_args()
    products, user_ids = load_catalog()
    with psycopg2.connect(env("OLTP_DSN")) as conn, conn.cursor() as cur:
        for _ in range(args.orders):
            items = [(n + 1, p["id"], random.randint(1, 5), p["price"], p["discountPercentage"])
                     for n, p in enumerate(random.sample(products, random.randint(1, 4)))]
            total = sum(q * pr * (1 - d / 100) for _, _, q, pr, d in items)
            cur.execute("""INSERT INTO orders (customer_id, order_date, status, total_amount,
                           created_at, updated_at)
                           VALUES (%s,%s,%s,%s, COALESCE(%s::timestamptz, now()),
                                   COALESCE(%s::timestamptz, now())) RETURNING order_id""",
                        (random.choice(user_ids), args.date,
                         random.choices(STATUSES, [10, 40, 20, 25, 5])[0], round(total, 2),
                         args.ts, args.ts))
            order_id = cur.fetchone()[0]
            for line in items:
                sql = """INSERT INTO order_items (order_id, line_no, product_id, quantity,
                         price_usd, discount_pct, updated_at)
                         VALUES (%s,%s,%s,%s,%s,%s, COALESCE(%s::timestamptz, now()))"""
                cur.execute(sql, (order_id, *line, args.ts))
                if random.random() < args.dup_rate:       # имитация повторной вставки
                    cur.execute(sql, (order_id, *line, args.ts))
        # смена статуса у 5 % прежних заказов
        cur.execute("""UPDATE orders SET status = 'delivered' WHERE order_id IN
                       (SELECT order_id FROM orders
                        WHERE status IN ('paid','shipped') AND order_date < %s
                        ORDER BY random() LIMIT GREATEST(1, (SELECT count(*) FROM orders) / 20))""",
                    (args.date,))
        cur.execute("""UPDATE order_items SET quantity = quantity WHERE order_id IN
                       (SELECT order_id FROM orders WHERE status = 'delivered' AND updated_at > now() - interval '1 minute')""")
    print(f"Создано заказов: {args.orders} за {args.date}")


if __name__ == "__main__":
    main()
