"""Распределённая блокировка стадий пайплайна через PostgreSQL advisory locks.

Защищает от одновременного запуска нескольких батчей (например, ежечасный DAG
и ручной вызов), чтобы не создавать параллельную нагрузку на Ollama и Zammad.
Сессионная блокировка снимается автоматически при обрыве соединения/падении.
"""

import hashlib
from contextlib import contextmanager

from fastapi import HTTPException

from app.db.repository import get_repository


def lock_key(name: str) -> int:
    digest = hashlib.sha256(f"zammad_ai:{name}".encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


@contextmanager
def pipeline_lock(name: str):
    repo = get_repository()
    conn = repo.get_raw_connection()
    key = lock_key(name)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s) AS acquired", (key,))
            row = cur.fetchone()
            acquired = row["acquired"] if isinstance(row, dict) else row[0]
        if not acquired:
            raise HTTPException(
                status_code=429,
                detail=f"Zammad AI stage '{name}' is already running",
            )
        yield
    finally:
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s)", (key,))
        except Exception:
            pass
        repo.rollback(conn)
