"""DDL и запросы базы знаний (таблицы живут в схеме zammad_ai)."""

from app.zammad_ai.db import execute, q  # noqa: F401  (реэкспорт для сервиса/тестов)

KB_DDL = """
CREATE TABLE IF NOT EXISTS {schema}.kb_articles (
    id SERIAL PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL,
    question TEXT NOT NULL DEFAULT '',
    category_id INT REFERENCES {schema}.categories(id) ON DELETE SET NULL,
    subcategory_id INT REFERENCES {schema}.categories(id) ON DELETE SET NULL,
    client_phrasings JSONB NOT NULL DEFAULT '[]'::jsonb,
    operator_questions JSONB NOT NULL DEFAULT '[]'::jsonb,
    standard_answers JSONB NOT NULL DEFAULT '[]'::jsonb,
    instructions TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'draft' CHECK (status IN ('draft', 'validated', 'archived')),
    source TEXT NOT NULL DEFAULT 'manual' CHECK (source IN ('manual', 'ai')),
    standardness NUMERIC(4,3),
    standardness_basis INT NOT NULL DEFAULT 0,
    ai_coverage BOOLEAN NOT NULL DEFAULT FALSE,
    validated_by TEXT,
    validated_at TIMESTAMPTZ,
    version INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Одна активная статья на тему (подкатегорию или категорию без подкатегорий)
CREATE UNIQUE INDEX IF NOT EXISTS idx_kb_articles_active_topic
    ON {schema}.kb_articles (category_id, COALESCE(subcategory_id, 0))
    WHERE status <> 'archived';
"""
