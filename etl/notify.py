"""Уведомление об итоге прогона в Telegram (FR-4.4)."""
import requests

from etl.config import env
from etl.logging_setup import get_logger

log = get_logger(__name__)


def send(text: str) -> None:
    token, chat = env("TELEGRAM_BOT_TOKEN", ""), env("TELEGRAM_CHAT_ID", "")
    if not token or not chat:
        log.warning("Telegram не настроен, сообщение только в журнал: %s", text)
        return
    resp = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                         json={"chat_id": chat, "text": text}, timeout=15)
    resp.raise_for_status()
