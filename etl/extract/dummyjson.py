"""Извлечение данных REST API DummyJSON в слой raw."""
import requests

from etl.config import env, get_config
from etl.extract.http import request
from etl.logging_setup import get_logger
from etl.storage import put_json, raw_key

log = get_logger(__name__)
SOURCE = "dummyjson"


class ExtractError(RuntimeError):
    pass


def login(session: requests.Session) -> None:
    """Получает JWT-токен, проверяет его через /auth/me и сохраняет в заголовке сессии."""
    cfg = get_config()["dummyjson"]
    resp = request(session, "POST", f"{cfg['base_url']}/auth/login", json={
        "username": env("DUMMYJSON_USER"),
        "password": env("DUMMYJSON_PASSWORD"),
        "expiresInMins": cfg["token_ttl_min"],
    })
    session.headers["Authorization"] = f"Bearer {resp.json()['accessToken']}"
    request(session, "GET", f"{cfg['base_url']}/auth/me")


def fetch_all(session: requests.Session, endpoint: str, key: str) -> dict:
    """Обходит все страницы и сверяет число записей с полем total."""
    cfg = get_config()["dummyjson"]
    items, skip, total = [], 0, None
    while total is None or skip < total:
        url = f"{cfg['base_url']}/{endpoint}"
        params = {"limit": cfg["page_size"], "skip": skip}
        data = request(session, "GET", url, params=params).json()
        total = data["total"]
        page = data[key]
        if not page:
            break
        items.extend(page)
        skip += len(page)
    if len(items) != total:
        raise ExtractError(f"/{endpoint}: получено {len(items)} из {total}")
    return {"total": total, key: items}


def _save(entity: str, payload, load_date: str) -> int:
    bucket = get_config()["storage"]["raw_bucket"]
    put_json(bucket, raw_key(SOURCE, entity, load_date, f"{entity}.json"), payload)
    count = len(payload) if isinstance(payload, list) else payload["total"]
    log.info("raw/%s/%s: сохранено записей: %s", SOURCE, entity, count)
    return count


def extract_products(load_date: str) -> None:
    session = requests.Session()
    login(session)
    _save("products", fetch_all(session, "products", "products"), load_date)
    base = get_config()["dummyjson"]["base_url"]
    _save("categories", request(session, "GET", f"{base}/products/categories").json(), load_date)


def extract_users(load_date: str) -> None:
    session = requests.Session()
    login(session)
    _save("users", fetch_all(session, "users", "users"), load_date)


def extract_carts(load_date: str) -> None:
    session = requests.Session()
    login(session)
    _save("carts", fetch_all(session, "carts", "carts"), load_date)
