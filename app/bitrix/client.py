"""Клиент отправки уведомлений в Bitrix24 через входящий вебхук (scope im)."""

import re

import httpx

from app.config.settings import settings
from app.config.logger import get_logger

logger = get_logger(__name__)


def send_notification(message: str, cfg=None) -> None:
    """Отправляет системное уведомление пользователю или сообщение в групповой чат.

    - chat_id пустой или числовой → im.notify.system.add на USER_ID
      (по умолчанию — владельцу вебхука hook_user);
    - chat_id вида "chat123" → im.message.add в групповой чат.
    """
    cfg = cfg or settings.bitrix
    if not cfg.base_url or not cfg.token:
        return
    base = cfg.base_url.rstrip("/")
    token = cfg.token.strip("/")
    if "/" in token:
        hook_user, secret = token.split("/", 1)
    else:
        hook_user, secret = (
            cfg.user_id or (cfg.chat_id if cfg.chat_id.isdigit() else ""),
            token,
        )
    if not hook_user:
        raise ValueError("Не задан user_id владельца вебхука Bitrix24")
    url = f"{base}/rest/{hook_user}/{secret}"

    if cfg.chat_id.startswith("chat"):
        endpoint = f"{url}/im.message.add.json"
        payload = {"DIALOG_ID": cfg.chat_id, "MESSAGE": message}
    else:
        user_id = cfg.chat_id or hook_user
        endpoint = f"{url}/im.notify.system.add.json"
        payload = {"USER_ID": int(user_id), "MESSAGE": message, "MESSAGE_OUT": message}

    r = httpx.post(endpoint, json=payload, timeout=30)
    r.raise_for_status()
    body = r.json()
    if "error" in body or body.get("result") is False:
        raise RuntimeError(f"Bitrix24 error: {body}")
