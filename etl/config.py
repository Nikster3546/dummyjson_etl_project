"""Загрузка параметров конвейера из YAML и переменных окружения."""
import os
from functools import lru_cache
from pathlib import Path

import yaml

CONFIG_PATH = Path(os.getenv("PIPELINE_CONFIG", "/opt/airflow/config/pipeline.yaml"))


@lru_cache(maxsize=1)
def get_config() -> dict:
    with open(CONFIG_PATH, encoding="utf-8") as f:
        return yaml.safe_load(f)


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Не задана переменная окружения {name}")
    return value
