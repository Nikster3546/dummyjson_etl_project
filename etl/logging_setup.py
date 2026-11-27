"""Единая настройка журнала: уровни INFO, WARNING, ERROR (NFR-8)."""
import logging

FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"


def get_logger(name: str) -> logging.Logger:
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(level=logging.INFO, format=FORMAT)
    return logging.getLogger(name)
