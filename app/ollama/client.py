"""Клиент Ollama с глобальным rate limiter (задержка между вызовами LLM).

Если передана rate_limit_table (например, "zammad_ai.meta"), последнее время
вызова хранится в БД и блокируется FOR UPDATE — это работает между несколькими
uvicorn-воркерами и контейнерами. Иначе используется локальный lock.
"""

import json
import threading
import time

import httpx

from app.config.settings import settings
from app.config.logger import get_logger
from app.db.repository import get_repository

logger = get_logger(__name__)

_local_lock = threading.Lock()
_local_last_call = 0.0


class OllamaClient:
    def __init__(self, cfg=None, rate_limit_table: str | None = None) -> None:
        self.cfg = cfg or settings.ollama
        self.rate_limit_table = rate_limit_table
        self.base_url = self.cfg.base_url.rstrip("/")
        self.model = self.cfg.model
        self.client = httpx.Client(timeout=self.cfg.timeout)

    def _wait_turn(self) -> None:
        delay = max(0.0, float(self.cfg.delay or 0))
        if delay <= 0:
            return
        now = time.time()
        if self.rate_limit_table:
            repo = get_repository()
            conn = repo.get_raw_connection()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        f"INSERT INTO {self.rate_limit_table} (key, value) "
                        "VALUES ('ollama_last_call_at', '0') ON CONFLICT (key) DO NOTHING"
                    )
                    cur.execute(
                        f"SELECT value FROM {self.rate_limit_table} "
                        "WHERE key = 'ollama_last_call_at' FOR UPDATE"
                    )
                    last = float(cur.fetchone()["value"])
                    wait = max(0.0, last + delay - now)
                    if wait:
                        time.sleep(wait)
                        now = time.time()
                    cur.execute(
                        f"UPDATE {self.rate_limit_table} SET value = %s "
                        "WHERE key = 'ollama_last_call_at'",
                        (str(now),),
                    )
                repo.commit(conn)
                return
            except Exception as e:
                repo.rollback(conn)
                logger.warning(
                    "Rate limiter через БД недоступен (%s), используем локальный", e
                )

        global _local_last_call
        with _local_lock:
            wait = max(0.0, _local_last_call + delay - time.time())
            if wait:
                time.sleep(wait)
            _local_last_call = time.time()

    def chat(
        self, system: str, user: str, schema: dict | None = None, retries: int = 3
    ) -> dict | str:
        self._wait_turn()
        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "stream": False,
            "options": {
                "temperature": 0.1,
                "num_ctx": self.cfg.num_ctx,
                "num_predict": 8192,
            },
        }
        if schema is not None:
            payload["format"] = schema

        last_err: Exception | None = None
        for attempt in range(1, retries + 1):
            try:
                r = self.client.post(f"{self.base_url}/api/chat", json=payload)
                r.raise_for_status()
                content = r.json()["message"]["content"]
                if schema is None:
                    return content
                return json.loads(content)
            except Exception as e:
                last_err = e
                wait = 10 * attempt
                logger.warning("Ollama попытка %d/%d: %s", attempt, retries, e)
                time.sleep(wait)
        raise RuntimeError(f"Ollama недоступна: {last_err}")
