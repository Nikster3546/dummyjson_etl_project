import pandas as pd
from etl.transform import clean

def test_all():
    products = {"total": 3, "products": [
        {"id": 1, "title": "  Red  Lipstick ", "category": "Beauty", "price": 9.99, "discountPercentage": 7.17,
         "rating": 4.94, "stock": 5, "sku": "A1", "availabilityStatus": "Low Stock",
         "meta": {"updatedAt": "2025-04-30T09:41:02.053Z"},
         "reviews": [{"rating": 3, "comment": "ok", "date": "2025-04-30T09:41:02.053Z", "reviewerName": "A B", "reviewerEmail": "x@y"},
                     {"rating": 5, "comment": "top", "date": "2025-04-30T09:41:02.053Z", "reviewerName": "C", "reviewerEmail": "z@y"}]},
        {"id": 2, "title": "Chair", "category": "furniture", "brand": "Acme", "price": 100, "discountPercentage": 10,
         "rating": 3.1, "stock": 0, "reviews": []},
        {"id": 2, "title": "Chair", "category": "furniture", "brand": "Acme", "price": 100, "discountPercentage": 10,
         "rating": 3.1, "stock": 0, "reviews": []}]}
    r = clean.transform_products(products, "2026-11-02")
    assert len(r["products"]) == 2 and r["products"].loc[0, "brand"] == "Unknown"
    assert r["products"].loc[0, "title"] == "Red Lipstick"
    assert len(r["reviews"]) == 2 and list(r["reviews"]["review_no"]) == [1, 2]
    assert "reviewer_email" not in r["reviews"].columns

    users = {"users": [{"id": 1, "gender": "Female", "age": 29, "address": {"city": "Phoenix", "country": "United States"}, "password": "x", "ssn": "1"}]}
    u = clean.transform_users(users, "2026-11-02")
    assert u.loc[0, "age_group"] == "25-34" and "password" not in u.columns

    carts = {"carts": [{"id": 1, "userId": 5, "totalProducts": 1, "totalQuantity": 2, "total": 10.0, "discountedTotal": 9.0,
                        "products": [{"id": 3, "title": "t", "price": 5.0, "quantity": 2, "total": 10.0, "discountPercentage": 10.0, "discountedTotal": 9.0}]}]}
    c = clean.transform_carts(carts, "2026-11-02")
    assert len(c["cart_items"]) == 1 and c["cart_items"].loc[0, "cart_id"] == 1

    xml = '<?xml version="1.0" encoding="windows-1251"?><ValCurs Date="31.10.2026" name="x"><Valute ID="R01235"><NumCode>840</NumCode><CharCode>USD</CharCode><Nominal>1</Nominal><Name>Доллар</Name><Value>81,2500</Value></Valute><Valute ID="R01"><CharCode>KRW</CharCode><Nominal>10000</Nominal><Value>55,1</Value></Valute></ValCurs>'.encode("cp1251")
    rates = clean.transform_rates(xml, ["USD"])
    assert len(rates) == 1 and rates.loc[0, "rate_rub"] == 81.25

    items = [
        {"order_id": 1, "line_no": 1, "product_id": 1, "quantity": 2, "price_usd": "10.00", "discount_pct": "10.00",
         "updated_at": "2026-11-01 10:00:00+00:00", "customer_id": 5, "order_date": "2026-11-01", "status": "new"},
        {"order_id": 1, "line_no": 1, "product_id": 1, "quantity": 2, "price_usd": "10.00", "discount_pct": "10.00",
         "updated_at": "2026-11-02 10:00:00+00:00", "customer_id": 5, "order_date": "2026-11-01", "status": " Paid "},
        {"order_id": 2, "line_no": 1, "product_id": 2, "quantity": 1, "price_usd": "100.00", "discount_pct": "0",
         "updated_at": "2026-11-02 11:00:00+00:00", "customer_id": 6, "order_date": "2026-10-20", "status": "paid"}]
    rates_h = pd.DataFrame({"rate_date": pd.to_datetime(["2026-10-31"]), "char_code": ["USD"], "rate_rub": [81.25]})
    o = clean.transform_orders([], items, rates_h, "2026-11-02")["sales_lines"]
    print(o.to_string())
    assert len(o) == 2
    l1 = o[o.order_id == 1].iloc[0]
    assert l1.status == "paid" and l1.revenue_usd == 18.0 and l1.revenue_rub == round(18*81.25, 2)
    assert pd.isna(o[o.order_id == 2].iloc[0].rate_rub)   # дата раньше первого курса -> NaN, поймает проверка качества
    print("OK")

test_all()
