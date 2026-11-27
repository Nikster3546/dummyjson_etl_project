"""Задачи validate_staging и validate_marts."""
from sqlalchemy import text


def validate_staging(load_date: str) -> list[dict]:
    from etl.quality.checks import validate      # GE импортируется лениво,
    from etl.storage import read_parquet         # чтобы не замедлять разбор DAG
    frames = {n: read_parquet(n, load_date)
              for n in ("products", "users", "sales_lines")}
    return [validate("staging", n, df, refs=frames) for n, df in frames.items()]


def validate_marts(load_date: str) -> list[dict]:
    import pandas as pd

    from etl.load.dds import engine
    from etl.quality.checks import validate
    out = []
    with engine().connect() as conn:
        for name in ("mart_sales_daily", "mart_product_abc"):
            df = pd.read_sql(text(f"SELECT * FROM mart.{name}"), conn)
            out.append(validate("marts", name, df))
    return out
