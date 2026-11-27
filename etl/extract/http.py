"""HTTP-клиент с повторами запросов: 3 повтора с паузами 30, 60 и 120 с (FR-1.4)."""
import logging

import requests
from tenacity import (Retrying, before_sleep_log, retry_if_exception,
                       stop_after_attempt, wait_chain, wait_fixed)

from etl.config import get_config
from etl.logging_setup import get_logger

log = get_logger(__name__)


def _is_retryable(exc: BaseException) -> bool:
    """Повторяем при сетевых сбоях, ответах 5xx и 429; ошибки 4xx не повторяем."""
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        return True
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return exc.response.status_code >= 500 or exc.response.status_code == 429
    return False


def request(session: requests.Session, method: str, url: str,
            **kwargs) -> requests.Response:
    cfg = get_config()["http"]
    waits = cfg["retry_waits"]
    retrying = Retrying(
        retry=retry_if_exception(_is_retryable),
        stop=stop_after_attempt(len(waits) + 1),
        wait=wait_chain(*[wait_fixed(w) for w in waits]),
        before_sleep=before_sleep_log(log, logging.WARNING),
        reraise=True,
    )
    for attempt in retrying:
        with attempt:
            response = session.request(method, url,
                                       timeout=cfg["timeout_sec"], **kwargs)
            response.raise_for_status()
    return response
