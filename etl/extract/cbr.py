"""Извлечение XML с официальными курсами валют Банка России."""
from datetime import date

import requests

from etl.config import get_config
from etl.extract.http import request
from etl.logging_setup import get_logger
from etl.storage import put_bytes, raw_key

log = get_logger(__name__)


def extract_rates(load_date: str) -> None:
    cfg = get_config()
    day = date.fromisoformat(load_date).strftime("%d/%m/%Y")      # формат ДД/ММ/ГГГГ
    resp = request(requests.Session(), "GET", cfg["cbr"]["url"], params={"date_req": day})
    put_bytes(cfg["storage"]["raw_bucket"],
              raw_key("cbr", "xml_daily", load_date, "xml_daily.xml"), resp.content)
    log.info("raw/cbr/xml_daily: сохранено %s байт за %s", len(resp.content), day)
