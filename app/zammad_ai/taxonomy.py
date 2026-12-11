"""Построение и пересмотр таксономии категорий с нуля через LLM."""

from psycopg2.extras import Json

from app.config.logger import get_logger
from app.config.settings import settings
from app.zammad_ai.db import bump_version, execute, q, set_meta, taxonomy_version
from app.ollama.client import OllamaClient
from app.zammad_ai.text_utils import build_conversation

logger = get_logger(__name__)

ISSUE_SCHEMA = {
    "type": "object",
    "properties": {
        "issues": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "ticket_id": {"type": "integer"},
                    "issue": {"type": "string"},
                },
                "required": ["ticket_id", "issue"],
            },
        }
    },
    "required": ["issues"],
}

TAXONOMY_SCHEMA = {
    "type": "object",
    "properties": {
        "categories": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "description": {"type": "string"},
                    "subcategories": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "name": {"type": "string"},
                                "description": {"type": "string"},
                            },
                            "required": ["name", "description"],
                        },
                    },
                },
                "required": ["name", "description", "subcategories"],
            },
        }
    },
    "required": ["categories"],
}


def build_draft_taxonomy(sample_size: int = 120) -> dict:
    existing = execute(f"SELECT count(*) AS c FROM {q('categories')}")[0]["c"]
    if existing:
        return {"skipped": True, "categories": existing}

    candidates = execute(
        f"""SELECT t.id FROM {q("tickets")} t
            WHERE t.articles_fetched AND NOT t.is_spam AND NOT t.is_tech
              AND t.created_at >= '2026-12-01'
            ORDER BY random() LIMIT %s""",
        (sample_size,),
    )
    conversations = []
    for row in candidates:
        arts = execute(
            f"SELECT sender, internal, body_text, created_at FROM {q('ticket_articles')} "
            "WHERE ticket_id = %s ORDER BY created_at",
            (row["id"],),
        )
        conv = build_conversation(arts, max_chars=2000)
        if conv:
            conversations.append((row["id"], conv))

    client = OllamaClient(rate_limit_table=q("meta"))
    issues: list[str] = []
    for i in range(0, len(conversations), 15):
        batch = conversations[i : i + 15]
        text = "\n\n".join(f"=== {tid} ===\n{c}" for tid, c in batch)
        resp = client.chat(
            system="Ты — аналитик поддержки. Сформулируй суть проблемы клиента в каждом "
            "обращении одной короткой фразой (до 12 слов).",
            user=text,
            schema=ISSUE_SCHEMA,
        )
        issues.extend(it["issue"] for it in resp.get("issues", []))
        logger.info(
            "Черновик таксономии: %d/%d",
            min(i + 15, len(conversations)),
            len(conversations),
        )

    resp = client.chat(
        system="Ты — аналитик службы поддержки медицинской клиники. По списку проблем "
        "построй таксономию: 10–20 верхнеуровневых категорий, у каждой 2–5 "
        "подкатегорий (по типу проблемы/функции). Названия и описания — на русском, "
        "конкретные и непересекающиеся.",
        user="Проблемы клиентов:\n" + "\n".join(f"- {s}" for s in issues[:250]),
        schema=TAXONOMY_SCHEMA,
    )

    version = bump_version()
    with get_conn_tx() as cur:
        for cat in resp["categories"]:
            cur.execute(
                f"INSERT INTO {q('categories')} (name, description, parent_id, created_version) "
                "VALUES (%s, %s, NULL, %s) RETURNING id",
                (cat["name"], cat["description"], version),
            )
            pid = cur.fetchone()["id"]
            for sub in cat.get("subcategories", []):
                cur.execute(
                    f"INSERT INTO {q('categories')} (name, description, parent_id, created_version) "
                    "VALUES (%s, %s, %s, %s)",
                    (sub["name"], sub["description"], pid, version),
                )
        cur.execute(
            f"INSERT INTO {q('taxonomy_log')} (version, action, details) VALUES (%s, %s, %s)",
            (
                version,
                "draft_created",
                Json(
                    {
                        "categories": len(resp["categories"]),
                        "sample": len(conversations),
                    }
                ),
            ),
        )
    return {
        "skipped": False,
        "categories": len(resp["categories"]),
        "sample": len(conversations),
    }


from contextlib import contextmanager

from app.db.repository import get_repository


@contextmanager
def get_conn_tx():
    repo = get_repository()
    conn = repo.get_raw_connection()
    try:
        with conn.cursor() as cur:
            yield cur
        repo.commit(conn)
    except Exception:
        repo.rollback(conn)
        raise
