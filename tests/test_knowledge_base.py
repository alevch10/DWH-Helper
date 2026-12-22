"""Unit-тесты базы знаний (без обращений к БД и LLM)."""

import io
import zipfile
from unittest.mock import Mock
from datetime import datetime, timezone

import pytest

from app.auth.schemas import User
from app.knowledge_base import markdown, service

NOW = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)

ARTICLE = {
    "id": 1,
    "slug": "kak-poluchit-rezultaty",
    "title": "Как получить результаты обследования на email",
    "question": "Клиент просит прислать результаты исследования на почту.",
    "category_id": 1,
    "subcategory_id": 2,
    "category_name": "Доставка результатов",
    "subcategory_name": "Отправка на email",
    "client_phrasings": ["Пришлите анализ на почту", "Где мой результат?"],
    "operator_questions": ["Уточните дату исследования"],
    "standard_answers": ["Здравствуйте! Направили результаты на почту."],
    "instructions": "## Шаги\n\n1. Проверить ЭМК.",
    "status": "draft",
    "source": "ai",
    "standardness": 0.852,
    "standardness_basis": 42,
    "ai_coverage": False,
    "validated_by": None,
    "validated_at": None,
    "version": 1,
    "created_at": NOW,
    "updated_at": NOW,
}


def test_markdown_round_trip():
    md = markdown.render_markdown(ARTICLE)
    parsed = markdown.parse_markdown(md)
    assert parsed["title"] == ARTICLE["title"]
    assert parsed["question"] == ARTICLE["question"]
    assert parsed["client_phrasings"] == ARTICLE["client_phrasings"]
    assert parsed["operator_questions"] == ARTICLE["operator_questions"]
    assert parsed["standard_answers"] == ARTICLE["standard_answers"]
    assert parsed["instructions"] == ARTICLE["instructions"].strip()


def test_markdown_front_matter_contains_meta():
    md = markdown.render_markdown(ARTICLE)
    assert "slug: kak-poluchit-rezultaty" in md
    assert "standardness: 0.852" in md
    assert "standardness_basis: 42" in md
    assert "ai_coverage: false" in md
    assert "category: Доставка результатов" in md
    assert "subcategory: Отправка на email" in md


def test_make_slug_unique():
    assert service.make_slug("Как получить результат?!") == "как-получить-результат"
    slug = service.make_slug(
        "Как получить результат",
        {"как-получить-результат", "как-получить-результат-2"},
    )
    assert slug == "как-получить-результат-3"


def test_refresh_standardness_sets_coverage(monkeypatch):
    monkeypatch.setattr(service.settings.zammadai, "kb_min_basis", 10)
    monkeypatch.setattr(service.settings.zammadai, "kb_coverage_threshold", 0.8)
    updates = []
    monkeypatch.setattr(service, "_topic_stats", lambda: [
        # std=0.85, basis=40, validated → покрытие ИИ
        {"category_id": 1, "subcategory_id": 2, "total": 40, "standard": 34,
         "article_id": 7, "article_status": "validated"},
        # std=1.0, но basis=4 < 10 → покрытия нет
        {"category_id": 1, "subcategory_id": None, "total": 4, "standard": 4,
         "article_id": 8, "article_status": "validated"},
    ])
    monkeypatch.setattr(service, "execute", lambda sql, p=None: updates.append(p))
    assert service.refresh_standardness() == 2
    assert updates[0] == (0.85, 40, True, 7)
    assert updates[1] == (1.0, 4, False, 8)


def _fake_update_docs_execute(inserts, updates, candidates):
    def fake_execute(sql, params=None):
        if "GROUP BY c.id, c.name, sc.id, sc.name" in sql:  # темы с тикетами
            return candidates
        if "SELECT id, slug, category_id, subcategory_id, status" in sql:  # существующие статьи
            return [{"id": 5, "slug": "sroki", "category_id": 1,
                     "subcategory_id": 11, "status": "draft"}]
        if "SELECT slug FROM" in sql:
            return [{"slug": "sroki"}]
        if "ORDER BY t.created_at DESC" in sql:  # выборка тикетов темы
            return [
                {"id": 101, "title": "Пришлите анализ", "problem": "запрос результатов",
                 "issue_summary": None, "resolved": True, "clarifying_questions": [],
                 "operator_answer_summary": "Отправлено", "first_message": "Пришлите анализ на почту"},
                {"id": 102, "title": "Где результат?", "problem": "поиск результата",
                 "issue_summary": None, "resolved": False,
                 "clarifying_questions": ["Уточните дату"],
                 "operator_answer_summary": "Ждите", "first_message": "Где мой результат?"},
            ]
        if "INSERT INTO" in sql:
            inserts.append(params)
            return [{"id": 42}]
        if sql.strip().startswith("UPDATE"):
            updates.append(params)
        return []

    return fake_execute


class _FakeOllama:
    def __init__(self, *a, **kw):
        self.client = Mock()

    def chat(self, **kw):
        return {
            "title": "Отправка результатов на email",
            "question": "Клиент просит результаты на почту.",
            "client_phrasings": ["Пришлите анализ", "Киньте результат"],
            "operator_questions": ["Уточните дату"],
            "standard_answers": ["Направили на почту"],
        }


_CANDIDATES = [
    {"category_id": 1, "category_name": "Результаты",
     "subcategory_id": 10, "subcategory_name": "Отправка на email", "tickets": 25},
    {"category_id": 1, "category_name": "Результаты",
     "subcategory_id": 11, "subcategory_name": "Сроки готовности", "tickets": 8},
]


def test_update_docs_creates_only_missing(monkeypatch):
    monkeypatch.setattr(service.settings.zammadai, "kb_update_limit", 5)
    inserts, updates = [], []
    monkeypatch.setattr(
        service, "execute", _fake_update_docs_execute(inserts, updates, _CANDIDATES)
    )
    monkeypatch.setattr(service, "OllamaClient", _FakeOllama)
    monkeypatch.setattr(service, "_topic_stats", lambda: [])

    res = service.update_docs(only_missing=True, dry_run=False, min_tickets=5)
    assert res["topics_total"] == 2
    assert res["candidates"] == 1  # у «Сроки готовности» уже есть draft-статья
    assert res["created"] == 1 and res["updated"] == 0 and res["errors"] == 0
    assert len(inserts) == 1
    assert inserts[0][0] == "отправка-результатов-на-email"  # slug из title LLM
    assert inserts[0][1] == "Отправка результатов на email"
    assert inserts[0][8] == 0.5  # std по выборке: 1 из 2 resolved
    assert inserts[0][9] == 2  # basis = размер выборки


def test_update_docs_regenerates_drafts_when_not_only_missing(monkeypatch):
    monkeypatch.setattr(service.settings.zammadai, "kb_update_limit", 5)
    inserts, updates = [], []
    monkeypatch.setattr(
        service, "execute", _fake_update_docs_execute(inserts, updates, _CANDIDATES)
    )
    monkeypatch.setattr(service, "OllamaClient", _FakeOllama)
    monkeypatch.setattr(service, "_topic_stats", lambda: [])

    res = service.update_docs(only_missing=False, dry_run=False, min_tickets=5)
    assert res["candidates"] == 2
    assert res["created"] == 1 and res["updated"] == 1
    assert updates and updates[0][-1] == 5  # UPDATE статьи draft id=5
    # validated-статьи не трогаем: draft с id=5 в списке существующих
    assert len(inserts) == 1


def test_update_docs_dry_run_does_not_write(monkeypatch):
    inserts, updates = [], []
    monkeypatch.setattr(
        service, "execute", _fake_update_docs_execute(inserts, updates, _CANDIDATES)
    )
    monkeypatch.setattr(service, "OllamaClient", _FakeOllama)

    res = service.update_docs(only_missing=True, dry_run=True, min_tickets=5)
    assert res["dry_run"] is True
    assert res["candidates"] == 1
    assert inserts == [] and updates == []


def test_validate_article_sets_and_resets(monkeypatch):
    monkeypatch.setattr(service.settings.zammadai, "kb_min_basis", 10)
    monkeypatch.setattr(service.settings.zammadai, "kb_coverage_threshold", 0.8)
    row = dict(ARTICLE, status="draft", standardness=0.9, standardness_basis=40)
    statements = []

    def fake_execute(sql, params=None):
        statements.append((sql, params))
        if "SELECT * FROM" in sql:
            return [dict(row)]
        if sql.strip().startswith("SELECT id, name"):
            return []
        return []

    monkeypatch.setattr(service, "execute", fake_execute)

    service.validate_article(1, True, "ivanov")
    validate_sql, validate_params = [s for s in statements if s[0].strip().startswith("UPDATE")][0]
    assert "ai_coverage = standardness IS NOT NULL" in validate_sql
    assert validate_params == ("ivanov", 10, 0.8, 1)

    service.validate_article(1, False, "ivanov")
    unvalidate_sql, unvalidate_params = [s for s in statements if s[0].strip().startswith("UPDATE")][-1]
    assert "ai_coverage = FALSE" in unvalidate_sql
    assert unvalidate_params == (1,)


def test_update_from_markdown_requires_title(monkeypatch):
    monkeypatch.setattr(service, "get_article", lambda aid: dict(ARTICLE))
    with pytest.raises(ValueError):
        service.update_from_markdown(1, "просто текст без заголовка", "ivanov")


def test_export_markdown_zip(monkeypatch):
    monkeypatch.setattr(service, "execute", lambda sql, p=None: [dict(ARTICLE)])
    monkeypatch.setattr(service, "_category_names", lambda ids: {})
    data = service.export_markdown_zip()
    zf = zipfile.ZipFile(io.BytesIO(data))
    assert "kak-poluchit-rezultaty.md" in zf.namelist()
    content = zf.read("kak-poluchit-rezultaty.md").decode()
    assert content.startswith("---")
    assert "# Как получить результаты обследования на email" in content
    assert "## Как спрашивают клиенты" in content


@pytest.mark.asyncio
async def test_kb_router_service_token_and_write_access(monkeypatch):
    from fastapi import HTTPException
    from fastapi.security import HTTPAuthorizationCredentials
    from app.knowledge_base import router

    monkeypatch.setattr(service.settings.zammadai, "service_token", "secret")

    creds = HTTPAuthorizationCredentials(scheme="Bearer", credentials="secret")
    user = await router.require_kb_write(None, creds)
    assert user.login == "airflow" and user.access == "write"

    async def fake_oauth(request, credentials):
        return User(login="ivanov", access="read")

    monkeypatch.setattr(router, "get_current_user", fake_oauth)
    bad = HTTPAuthorizationCredentials(scheme="Bearer", credentials="other")
    with pytest.raises(HTTPException) as exc:
        await router.require_kb_write(None, bad)
    assert exc.value.status_code == 403
    # read-доступ достаточен для чтения
    assert (await router.require_kb_read(None, bad)).login == "ivanov"

def test_kb_window_closed(monkeypatch):
    inserts = []
    monkeypatch.setattr(service, "execute", _fake_update_docs_execute(inserts, [], _CANDIDATES))
    monkeypatch.setattr(service, "_topic_stats", lambda: [])
    client = Mock()
    client.chat.side_effect = service.WindowClosed()
    monkeypatch.setattr(service, "OllamaClient", lambda *args, **kwargs: client)
    stats = service.update_docs(stop_at="07:30")
    assert stats["window_closed"] and not stats["errors"] and not inserts
    assert client.stop_at == "07:30"
    client.client.close.assert_called_once()
