"""Построение аналитических витрин слоя mart из SQL-скрипта."""
from pathlib import Path

from sqlalchemy import bindparam, text

from etl.config import get_config
from etl.load.dds import engine
from etl.logging_setup import get_logger

log = get_logger(__name__)
SQL_FILE = Path(__file__).resolve().parents[2] / "sql" / "marts.sql"


def run_build_marts(load_date: str) -> None:
    excluded = get_config()["marts"]["excluded_statuses"]
    parts = [s.strip() for s in SQL_FILE.read_text(encoding="utf-8").split("-- @@")]
    statements = [s for s in parts if s and not all(ln.startswith("--") for ln in s.splitlines())]
    with engine().begin() as conn:
        for sql in statements:
            stmt = text(sql)
            if ":excluded" in sql:
                stmt = stmt.bindparams(bindparam("excluded", value=excluded))
            if ":as_of" in sql:
                stmt = stmt.bindparams(as_of=load_date)
            conn.execute(stmt)
    log.info("Витрины построены за %s", load_date)
