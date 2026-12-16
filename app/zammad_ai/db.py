"""Схема и запросы для AI-контура Zammad (использует DBRepository DWH Helper)."""

from typing import Any

from app.config.settings import settings
from app.db.repository import get_repository

DDL = """
CREATE SCHEMA IF NOT EXISTS {schema};

CREATE TABLE IF NOT EXISTS {schema}.tickets (
    id BIGINT PRIMARY KEY,
    number TEXT,
    title TEXT,
    created_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ,
    state TEXT,
    priority TEXT,
    group_name TEXT,
    customer_name TEXT,
    app_version TEXT,
    patient_fio TEXT,
    emk TEXT,
    city TEXT,
    phone TEXT,
    email TEXT,
    is_spam BOOLEAN NOT NULL DEFAULT FALSE,
    is_tech BOOLEAN NOT NULL DEFAULT FALSE,
    is_digital_product BOOLEAN NOT NULL DEFAULT FALSE,
    is_duplicate BOOLEAN NOT NULL DEFAULT FALSE,
    duplicate_of BIGINT,
    articles_fetched BOOLEAN NOT NULL DEFAULT FALSE,
    zammad_synced_at TIMESTAMPTZ,
    closed_at TIMESTAMPTZ,
    first_agent_response_at TIMESTAMPTZ,
    first_question_at TIMESTAMPTZ,
    customer_reply_to_question_at TIMESTAMPTZ,
    first_contact_resolution BOOLEAN,
    raw JSONB,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE {schema}.tickets ADD COLUMN IF NOT EXISTS closed_at TIMESTAMPTZ;
UPDATE {schema}.tickets SET closed_at = (raw->>'close_at')::timestamptz
WHERE closed_at IS NULL AND raw->>'close_at' IS NOT NULL;

CREATE OR REPLACE VIEW {schema}.v_dashboard_tickets AS
SELECT t.id AS ticket_id,
       t.number,
       t.created_at,
       date_trunc('day', t.created_at)::date AS created_day,
       t.closed_at,
       t.state,
       t.priority,
       t.group_name,
       t.is_spam,
       t.is_tech,
       t.is_duplicate,
       COALESCE(t.is_digital_product, FALSE) AS is_digital_product,
       c.name AS category,
       sc.name AS subcategory,
       cl.exam_name,
       cl.problem,
       cl.resolved,
       t.first_contact_resolution,
       EXTRACT(EPOCH FROM (t.first_agent_response_at - t.created_at)) / 60.0 AS first_response_minutes,
       EXTRACT(EPOCH FROM (COALESCE(t.closed_at, CASE WHEN cl.resolved THEN cl.processed_at END) - t.created_at)) / 60.0 AS resolution_minutes
FROM {schema}.tickets t
LEFT JOIN {schema}.classifications cl ON cl.ticket_id = t.id AND cl.status = 'done'
LEFT JOIN {schema}.categories c ON c.id = cl.category_id
LEFT JOIN {schema}.categories sc ON sc.id = cl.subcategory_id
WHERE NOT t.is_spam AND NOT t.is_tech AND NOT t.is_duplicate;

CREATE TABLE IF NOT EXISTS {schema}.ticket_articles (
    id BIGINT PRIMARY KEY,
    ticket_id BIGINT NOT NULL REFERENCES {schema}.tickets(id) ON DELETE CASCADE,
    sender TEXT,
    internal BOOLEAN,
    content_type TEXT,
    body_text TEXT,
    created_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_zai_articles_ticket ON {schema}.ticket_articles(ticket_id);

CREATE TABLE IF NOT EXISTS {schema}.categories (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    description TEXT,
    parent_id INT REFERENCES {schema}.categories(id),
    zammad_type TEXT,
    zammad_root_cause TEXT,
    zammad_root_cause_subitem TEXT,
    is_digital_product BOOLEAN NOT NULL DEFAULT FALSE,
    status TEXT NOT NULL DEFAULT 'active',
    merged_into INT REFERENCES {schema}.categories(id),
    created_version INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS {schema}.classifications (
    ticket_id BIGINT PRIMARY KEY REFERENCES {schema}.tickets(id) ON DELETE CASCADE,
    category_id INT REFERENCES {schema}.categories(id),
    subcategory_id INT REFERENCES {schema}.categories(id),
    category_source TEXT NOT NULL DEFAULT 'ai',
    problem TEXT,
    issue_summary TEXT,
    exam_name TEXT,
    clarifying_questions JSONB,
    operator_answer_summary TEXT,
    resolved BOOLEAN,
    proposed_new JSONB,
    taxonomy_version INT,
    handled_by TEXT NOT NULL DEFAULT 'llm',
    status TEXT NOT NULL DEFAULT 'done',
    error TEXT,
    attempts INT NOT NULL DEFAULT 0,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS {schema}.taxonomy_log (
    id SERIAL PRIMARY KEY,
    version INT,
    action TEXT NOT NULL,
    details JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS {schema}.alerts_log (
    id SERIAL PRIMARY KEY,
    alert_key TEXT NOT NULL,
    message TEXT NOT NULL,
    sent_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS {schema}.meta (
    key TEXT PRIMARY KEY,
    value TEXT
);
"""


def q(table: str) -> str:
    return f"{settings.zammadai.schema_name}.{table}"


def init_schema() -> None:
    from app.knowledge_base.db import KB_DDL

    repo = get_repository()
    schema = settings.zammadai.schema_name
    repo.execute(DDL.format(schema=schema))
    repo.execute(KB_DDL.format(schema=schema))


def execute(sql: str, params: tuple | None = None) -> list[dict[str, Any]]:
    return get_repository().execute(sql, params)


def get_meta(key: str, default: str | None = None) -> str | None:
    rows = execute(f"SELECT value FROM {q('meta')} WHERE key = %s", (key,))
    return rows[0]["value"] if rows else default


def set_meta(key: str, value: str) -> None:
    execute(
        f"INSERT INTO {q('meta')} (key, value) VALUES (%s, %s) "
        "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        (key, value),
    )


def taxonomy_version() -> int:
    return int(get_meta("taxonomy_version", "0"))


def bump_version() -> int:
    v = taxonomy_version() + 1
    set_meta("taxonomy_version", str(v))
    return v
