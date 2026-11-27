"""Чистые функции трансформации: на входе данные raw, на выходе таблицы staging."""
from datetime import date
from decimal import Decimal

import pandas as pd
from lxml import etree

AGE_BINS = [0, 18, 25, 35, 45, 55, 65, 200]
AGE_LABELS = ["<18", "18-24", "25-34", "35-44", "45-54", "55-64", "65+"]


def _col(df: pd.DataFrame, name: str) -> pd.Series:
    return df[name] if name in df.columns else pd.Series([None] * len(df), index=df.index)


def clean_text(s: pd.Series) -> pd.Series:
    """Убирает лишние пробелы по краям и внутри строки."""
    return s.astype("string").str.strip().str.replace(r"\s+", " ", regex=True)


def transform_products(payload: dict, load_date: str) -> dict[str, pd.DataFrame]:
    df = pd.json_normalize(payload["products"], sep="_")
    ld = date.fromisoformat(load_date)

    products = pd.DataFrame({
        "product_id": df["id"].astype("int64"),
        "title": clean_text(df["title"]),
        "category": clean_text(df["category"]).str.lower(),
        "brand": clean_text(_col(df, "brand")).fillna("Unknown"),
        "price_usd": df["price"].astype("float64").round(2),
        "discount_pct": df["discountPercentage"].astype("float64"),
        "rating": df["rating"].astype("float64"),
        "stock": df["stock"].astype("int64"),
        "sku": clean_text(_col(df, "sku")),
        "availability_status": clean_text(_col(df, "availabilityStatus")),
        "updated_at": pd.to_datetime(_col(df, "meta_updatedAt"), utc=True),
    })
    products["load_date"] = ld
    products = (products.drop_duplicates("product_id", keep="last")
                .reset_index(drop=True))

    # Отзывы вложены в товар: разворачиваем в отдельную таблицу (FR-2.1)
    rv = df[["id", "reviews"]].explode("reviews").dropna(subset=["reviews"])
    if rv.empty:
        reviews = pd.DataFrame(columns=[
            "product_id", "review_no", "rating", "comment",
            "review_date", "reviewer_name", "load_date"])
    else:
        flat = pd.json_normalize(rv["reviews"].tolist())
        reviews = pd.DataFrame({
            "product_id": rv["id"].astype("int64").to_numpy(),
            "rating": flat["rating"].astype("int64"),
            "comment": clean_text(flat["comment"]),
            "review_date": pd.to_datetime(flat["date"], utc=True),
            "reviewer_name": clean_text(flat["reviewerName"]),  # без e-mail
        })
        reviews["review_no"] = reviews.groupby("product_id").cumcount() + 1
        reviews["load_date"] = ld
    return {"products": products, "reviews": reviews}


def transform_categories(raw: list, load_date: str) -> pd.DataFrame:
    df = pd.DataFrame(raw)
    if "slug" not in df.columns:                      # старый формат: список строк
        df = pd.DataFrame({"slug": raw, "name": raw})
    out = pd.DataFrame({"slug": clean_text(df["slug"]), "name": clean_text(df["name"])})
    out["load_date"] = date.fromisoformat(load_date)
    return out.drop_duplicates("slug").reset_index(drop=True)


def transform_users(payload: dict, load_date: str) -> pd.DataFrame:
    """Оставляет только нужные поля; пароли, паспортные и банковские данные не переносятся."""
    df = pd.json_normalize(payload["users"], sep="_")
    age = df["age"].astype("int64")
    out = pd.DataFrame({
        "customer_id": df["id"].astype("int64"),
        "gender": clean_text(df["gender"]).str.lower(),
        "age": age,
        "age_group": pd.cut(age, bins=AGE_BINS, labels=AGE_LABELS, right=False).astype("string"),
        "city": clean_text(df["address_city"]),
        "country": clean_text(df["address_country"]),
    })
    out["load_date"] = date.fromisoformat(load_date)
    return out.drop_duplicates("customer_id", keep="last").reset_index(drop=True)


def transform_carts(payload: dict, load_date: str) -> dict[str, pd.DataFrame]:
    ld = date.fromisoformat(load_date)
    carts = pd.DataFrame(payload["carts"])
    head = pd.DataFrame({
        "cart_id": carts["id"].astype("int64"), "customer_id": carts["userId"].astype("int64"),
        "total_products": carts["totalProducts"].astype("int64"),
        "total_quantity": carts["totalQuantity"].astype("int64"),
        "total_usd": carts["total"].astype("float64"),
        "discounted_total_usd": carts["discountedTotal"].astype("float64"),
        "load_date": ld})
    it = pd.json_normalize(payload["carts"], record_path="products", meta=["id"], meta_prefix="cart_")
    items = pd.DataFrame({
        "cart_id": it["cart_id"].astype("int64"), "product_id": it["id"].astype("int64"),
        "quantity": it["quantity"].astype("int64"), "price_usd": it["price"].astype("float64"),
        "discount_pct": it["discountPercentage"].astype("float64"),
        "total_usd": it["total"].astype("float64"),
        "discounted_total_usd": it["discountedTotal"].astype("float64"), "load_date": ld})
    return {"carts": head, "cart_items": items}


def transform_rates(xml_bytes: bytes, currencies: list[str]) -> pd.DataFrame:
    """Разбирает XML Банка России: запятая в числе, номинал, дата курса."""
    root = etree.fromstring(xml_bytes)                # кодировку берёт из XML-декларации
    rate_date = pd.to_datetime(root.get("Date"), format="%d.%m.%Y")
    rows = []
    for v in root.findall("Valute"):
        code = v.findtext("CharCode")
        if code in currencies:
            value = Decimal(v.findtext("Value").replace(",", "."))
            nominal = int(v.findtext("Nominal"))
            rows.append({"rate_date": rate_date, "char_code": code,
                         "rate_rub": float(round(value / nominal, 4))})
    return pd.DataFrame(rows, columns=["rate_date", "char_code", "rate_rub"])


def transform_orders(order_rows: list[dict], item_rows: list[dict], rates: pd.DataFrame,
                     load_date: str) -> dict[str, pd.DataFrame]:
    ld = date.fromisoformat(load_date)
    cols = ["order_id", "line_no", "product_id", "customer_id", "order_date", "status", "quantity",
            "price_usd", "discount_pct", "revenue_usd", "rate_rub", "revenue_rub",
            "updated_at", "load_date"]
    orders = pd.DataFrame(order_rows)
    if not orders.empty:
        orders["order_id"] = orders["order_id"].astype("int64")
        orders["updated_at"] = pd.to_datetime(orders["updated_at"], utc=True)
        orders = (orders.sort_values("updated_at").drop_duplicates("order_id", keep="last")
                  .reset_index(drop=True))
        orders["order_date"] = pd.to_datetime(orders["order_date"]).dt.date
        orders["total_amount"] = orders["total_amount"].astype("float64")
        orders["load_date"] = ld
    items = pd.DataFrame(item_rows)
    if items.empty:
        return {"orders": orders, "sales_lines": pd.DataFrame(columns=cols)}

    items["updated_at"] = pd.to_datetime(items["updated_at"], utc=True)
    items["order_date"] = pd.to_datetime(items["order_date"]).astype("datetime64[ns]")
    for c, t in (("order_id", "int64"), ("line_no", "int64"), ("product_id", "int64"),
                 ("customer_id", "int64"), ("quantity", "int64"),
                 ("price_usd", "float64"), ("discount_pct", "float64")):
        items[c] = items[c].astype(t)
    items["status"] = clean_text(items["status"]).str.lower()

    # Дубли по ключу (order_id, line_no): самая свежая версия (FR-2.3)
    items = (items.sort_values("updated_at")
             .drop_duplicates(["order_id", "line_no"], keep="last"))

    # Выручка со скидкой в долларах (формула 2.2)
    items["revenue_usd"] = (items["quantity"] * items["price_usd"]
                            * (1 - items["discount_pct"] / 100)).round(2)

    # Курс на дату заказа; если его нет, последний известный (формула 2.3)
    usd = rates[rates["char_code"] == "USD"][["rate_date", "rate_rub"]].copy()
    usd["rate_date"] = usd["rate_date"].astype("datetime64[ns]")
    usd = usd.drop_duplicates("rate_date").sort_values("rate_date")
    items = pd.merge_asof(items.sort_values("order_date"), usd,
                          left_on="order_date", right_on="rate_date",
                          direction="backward")
    items["revenue_rub"] = (items["revenue_usd"] * items["rate_rub"]).round(2)
    items["order_date"] = items["order_date"].dt.date
    items["load_date"] = ld
    lines = items[cols].sort_values(["order_id", "line_no"]).reset_index(drop=True)
    return {"orders": orders, "sales_lines": lines}
