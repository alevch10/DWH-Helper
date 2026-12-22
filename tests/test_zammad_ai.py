"""Unit-тесты модуля Zammad AI (без обращений к внешним API и БД)."""

from datetime import datetime, timezone

import pytest

from app.auth.schemas import User

from app.config.settings import OllamaSettings
from app.zammad_ai.rules import (
    TemplateMatcher,
    is_digital_product,
    is_ignored_subject,
    is_spam_message,
    is_tech_message,
    normalize_text,
)
from app.zammad_ai.text_utils import (
    build_conversation,
    compute_lifecycle,
    html_to_text,
    is_thanks_message,
    parse_header,
)


def _art(sender, body, minute, internal=False):
    return {
        "sender": sender,
        "internal": internal,
        "body_text": body,
        "created_at": datetime(2026, 12, 1, 10, minute, tzinfo=timezone.utc),
    }


def test_llm_delay_default_is_15_seconds():
    cfg = OllamaSettings(base_url="http://localhost:11434")
    assert cfg.delay == 15.0
    assert OllamaSettings(base_url="http://localhost:11434", delay="").delay == 15.0
    assert OllamaSettings(base_url="http://localhost:11434", delay=30).delay == 30.0


def test_parse_header_extracts_all_fields():
    body = (
        "ФИО: Бурдина Елена Юрьевна\n"
        "ЭМК: b5550be6-0e07-445f-bdb9-48c858440d1e\n"
        "Город: Санкт-Петербург\n"
        "Телефон: 89219310537\n"
        "Почта: lenburdina@yandex.ru\n"
        "Версия приложения: 2.44.0 (ANDROID)\n"
        "Комментарий: Здравствуйте!"
    )
    h = parse_header(body)
    assert h["patient_fio"] == "Бурдина Елена Юрьевна"
    assert h["emk"] == "b5550be6-0e07-445f-bdb9-48c858440d1e"
    assert h["city"] == "Санкт-Петербург"
    assert h["phone"] == "79219310537"
    assert h["email"] == "lenburdina@yandex.ru"
    assert h["app_version"] == "2.44.0 (ANDROID)"


def test_parse_header_web_and_email_alias():
    h = parse_header(
        "ФИО: Иванов Иван Иванович\nEmail: i.ivanov@mail.ru\nВерсия приложения: Веб"
    )
    assert h["email"] == "i.ivanov@mail.ru"
    assert h["app_version"] == "Веб"


def test_html_to_text_strips_tags_and_quotes():
    html = "<p>Добрый день</p><script>alert(1)</script><p>Не открывается анализ</p><p>От: support</p><p>цитата</p>"
    text = html_to_text(html)
    assert "alert" not in text
    assert "Не открывается анализ" in text
    assert "цитата" not in text


def test_lifecycle_without_questions_is_fcr():
    arts = [
        _art("Customer", "Пришлите результат анализа на почту", 0),
        _art("Agent", "Здравствуйте! Направляем результат во вложении.", 5),
    ]
    m = compute_lifecycle(arts)
    assert m["first_agent_response_at"] == datetime(
        2026, 12, 1, 10, 5, tzinfo=timezone.utc
    )
    assert m["first_question_at"] is None
    assert m["first_contact_resolution"] is True


def test_lifecycle_thanks_reply_does_not_reopen_fcr():
    arts = [
        _art("Customer", "Где мой результат?", 0),
        _art("Agent", "Уточните, пожалуйста, дату исследования?", 5),
        _art("Customer", "Спасибо! Всё нашёл, результат был в личном кабинете.", 8),
    ]
    m = compute_lifecycle(arts)
    assert m["first_question_at"] == datetime(2026, 12, 1, 10, 5, tzinfo=timezone.utc)
    assert m["customer_reply_to_question_at"] == datetime(
        2026, 12, 1, 10, 8, tzinfo=timezone.utc
    )
    assert m["first_contact_resolution"] is True
    assert is_thanks_message("Спасибо!")


def test_lifecycle_substantive_reply_is_not_fcr():
    arts = [
        _art("Customer", "Где мой результат?", 0),
        _art("Agent", "Уточните, пожалуйста, дату исследования?", 5),
        _art("Customer", "Сдала 14 ноября, направление 12345", 8),
    ]
    m = compute_lifecycle(arts)
    assert m["first_contact_resolution"] is False


def test_lifecycle_rhetorical_question_ignored():
    arts = [
        _art("Customer", "Как записаться?", 0),
        _art("Agent", "Запись доступна в приложении. Остались ли у вас вопросы?", 5),
    ]
    m = compute_lifecycle(arts)
    assert m["first_question_at"] is None
    assert m["first_contact_resolution"] is True


def test_rules_tech_spam_digital_products():
    assert not is_tech_message("Undelivered Mail Returned to Sender")
    assert is_spam_message("  UNDELIVERED Mail  Returned to Sender ")
    assert is_tech_message("Undelivered Mail Returned to Sender: another message")
    assert is_tech_message("Delivery Status Notification")
    assert is_tech_message("Недоставленное сообщение")
    assert is_spam_message(
        "Коммерческое предложение", "Предлагаем сотрудничество по SEO-продвижению"
    )
    assert not is_spam_message(
        "Вопрос по акции", "Подскажите, есть ли акция для пациентов?"
    )
    assert is_digital_product("Не могу войти в личный кабинет", "Ошибка при входе в ЛК")
    assert not is_digital_product(
        "ЭЛН не отображается на Госуслугах", "Больничный лист"
    )
    assert is_ignored_subject("Undelivered Mail Returned to Sender")


def test_template_matcher_threshold_70_percent():
    matcher = TemplateMatcher(threshold=0.70)
    matcher.add_template(
        "Здравствуйте! Прошу прислать результаты анализа лапино от пятого ноября на мою почту",
        "Доставка результатов",
    )
    hit = matcher.match(
        "ФИО: Сидорова Анна\nДата: 06.12.2026\nЗдравствуйте! Прошу прислать результаты анализа лапино от 05.11.2026 на мою почту"
    )
    assert hit is not None
    assert hit[0] == "Доставка результатов"
    assert hit[2] >= 0.70

    miss = matcher.match(
        "Прошу проверить списание денежных средств по полису ДМС за операцию"
    )
    assert miss is None
    assert "фио" not in normalize_text("ФИО: Иванов\nТекст")


def test_auto_reply_ignored_and_external_warning_stripped():
    from app.zammad_ai.text_utils import is_auto_reply, strip_external_warning

    auto = (
        "Здравствуйте!\nБлагодарим вас за обращение!\nЭто автоматический ответ, "
        "чтобы вы знали, что мы получили ваше письмо."
    )
    assert is_auto_reply(auto)
    arts = [
        _art("Customer", "Где результат?", 0),
        _art("Agent", auto, 2),
        _art("Agent", "Здравствуйте! Отправляем результат.", 10),
    ]
    m = compute_lifecycle(arts)
    assert m["first_agent_response_at"] == datetime(
        2026, 12, 1, 10, 10, tzinfo=timezone.utc
    )
    conv = build_conversation(arts, 4000)
    assert "автоматический ответ" not in conv

    warn = (
        "ВНИМАНИЕ! Письмо было отправлено внешним отправителем. Не переходите по "
        "ссылкам и не открывайте вложения, пока не убедитесь, что это безопасно.\n"
        "Подробное описание ситуации."
    )
    assert strip_external_warning(warn) == "Подробное описание ситуации."


def test_parse_exam_request_template_skips_llm():
    from app.zammad_ai.rules import parse_exam_request

    body = (
        "ФИО: Гордеева Екатерина Федоровна\n"
        "Дата рождения: 12/01/2001\n"
        "Email: vvgorzzvi@gmail.com\n"
        'Текст обращения: Прошу выслать обследование "Биопсия при эндоскопии" от "01/12/2026" '
        'выполненное для "Гордеева Екатерина Федоровна" (дата рождения "12/01/2001"), '
        'город "Санкт-Петербург", ID "34a07f83-139d-429f-8648-de36de2e84d1"'
    )
    res = parse_exam_request("Запрос отправки обследования по email", [body])
    assert res is not None
    assert res["exam"] == "Биопсия при эндоскопии"
    assert res["exam_date"] == "01/12/2026"
    assert res["emk"] == "34a07f83-139d-429f-8648-de36de2e84d1"

    # Если пациент дописал второе сообщение — уходит в LLM
    assert (
        parse_exam_request(
            "Запрос отправки обследования по email", [body, "А ещё вопрос"]
        )
        is None
    )
    # Если тема другая — не трогаем
    assert parse_exam_request("Проблема со входом", [body]) is None


def test_pipeline_lock_returns_429_when_busy(monkeypatch):
    from fastapi import HTTPException
    import pytest
    from app.zammad_ai import lock

    class FakeCursor:
        def __init__(self, acquired):
            self.acquired = acquired

        def __enter__(self):
            return self

        def __exit__(self, *a):
            pass

        def execute(self, *a):
            pass

        def fetchone(self):
            return {"acquired": self.acquired}

    class FakeConn:
        def __init__(self, acquired):
            self.acquired = acquired

        def cursor(self):
            return FakeCursor(self.acquired)

    class FakeRepo:
        def __init__(self, acquired):
            self.conn = FakeConn(acquired)

        def get_raw_connection(self):
            return self.conn

        def rollback(self, conn):
            pass

    monkeypatch.setattr(lock, "get_repository", lambda: FakeRepo(False))
    with pytest.raises(HTTPException) as exc:
        with lock.pipeline_lock("process"):
            pass
    assert exc.value.status_code == 429

    monkeypatch.setattr(lock, "get_repository", lambda: FakeRepo(True))
    with lock.pipeline_lock("process"):
        pass


@pytest.mark.asyncio
async def test_require_pipeline_access_service_token_and_oauth(monkeypatch):
    from fastapi import HTTPException
    from fastapi.security import HTTPAuthorizationCredentials
    from app.zammad_ai import router

    monkeypatch.setattr(router.settings.zammadai, "enabled", True)
    monkeypatch.setattr(router.settings.zammadai, "service_token", "secret")

    creds = HTTPAuthorizationCredentials(scheme="Bearer", credentials="secret")
    user = await router.require_pipeline_access(None, creds)
    assert user.login == "airflow" and user.access == "write"

    async def fake_oauth(request, credentials):
        return User(login="levchenko", access="read")

    monkeypatch.setattr(router, "get_current_user", fake_oauth)
    bad = HTTPAuthorizationCredentials(scheme="Bearer", credentials="other")
    with pytest.raises(HTTPException) as exc:
        await router.require_pipeline_access(None, bad)
    assert exc.value.status_code == 403


def test_process_batch_accepts_llm_delay_override(monkeypatch):
    from app.zammad_ai import service

    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Результаты", {1}, {}))
    monkeypatch.setattr(service, "execute", lambda *a, **kw: [])
    monkeypatch.setattr(service, "_build_matcher", lambda: None)
    monkeypatch.setattr(service, "taxonomy_version", lambda: 1)

    res = service.process_batch(limit=0, dry_run=True, llm_delay=0)
    assert res["dry_run"] is True
    assert res["processed"] == 0


def test_extract_bounce_host_and_incident_detection(monkeypatch):
    from app.zammad_ai import incidents

    body = ("This is the mail system at host severstal.com.\n"
            "I'm sorry to have to inform you that your message could not be delivered.")
    assert incidents.extract_bounce_host(body) == "severstal.com"
    assert incidents.is_bounce_text("Undelivered Mail Returned to Sender")

    fake_rows = [
        {"id": i, "title": "Undelivered Mail Returned to Sender",
         "body_text": body, "created_at": None}
        for i in range(25)
    ]
    monkeypatch.setattr(incidents, "execute", lambda *a, **kw: fake_rows)
    found = incidents.detect_tech_incidents(hours=24, min_count=20)
    assert len(found) == 1
    assert "severstal.com" in found[0][1]
    assert "25" in found[0][1]


def test_process_batch_end_to_end_with_mock_llm(monkeypatch):
    from datetime import datetime, timezone
    from app.zammad_ai import service

    fake_row = {
        "id": 100, "number": "22541000", "title": "Вопрос по ЛК",
        "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc),
        "emk": None,
    }
    fake_articles = [
        {"sender": "Customer", "internal": False, "body_text": "Не открывается личный кабинет, ошибка входа",
         "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc)},
        {"sender": "Agent", "internal": False, "body_text": "Восстановите пароль через кнопку на экране входа.",
         "created_at": datetime(2026, 12, 1, 1, tzinfo=timezone.utc)},
    ]
    llm_resp = {
        "category_id": 1, "subcategory_id": None, "new_category": None,
        "problem": "Не открывается ЛК", "issue_summary": "Ошибка входа в ЛК",
        "exam_name": None, "clarifying_questions": [],
        "operator_answer_summary": "Инструкция по сбросу пароля", "resolved": True,
        "is_digital_product": True,
    }

    class FakeOllama:
        def __init__(self, *a, **kw): pass
        def chat(self, **kw): return llm_resp

    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Приложение", {1}, {}))
    monkeypatch.setattr(service, "_build_matcher", lambda: service.TemplateMatcher())
    monkeypatch.setattr(service, "taxonomy_version", lambda: 1)
    monkeypatch.setattr(service, "get_meta", lambda k, d=None: "0")
    monkeypatch.setattr(service, "set_meta", lambda k, v: None)
    monkeypatch.setattr(service, "OllamaClient", FakeOllama)
    monkeypatch.setattr(service, "_get_articles", lambda tid: fake_articles)

    def fake_execute(sql, params=None):
        if "SELECT t.* FROM" in sql:
            return [fake_row]
        if "SELECT title FROM" in sql:
            return [{"title": "Вопрос по ЛК"}]
        return []

    saved = []
    monkeypatch.setattr(service, "execute", fake_execute)
    monkeypatch.setattr(service, "_save_classification", lambda *a, **kw: saved.append(a[0]))

    stats = service.process_batch(limit=5, dry_run=False, llm_delay=0, concurrency=2)
    assert stats["by_llm"] == 1
    assert stats["processed"] == 1
    assert saved == [100]


def test_extract_incremental_with_mock_zammad(monkeypatch):
    from datetime import datetime, timezone
    from app.zammad_ai import service

    now = datetime(2026, 12, 13, tzinfo=timezone.utc)
    ticket = {
        "id": 500, "number": "22550000", "title": "Вопрос",
        "created_at": now.isoformat(), "updated_at": now.isoformat(),
        "state": "open", "priority": "normal", "group": "Support",
        "customer": {"firstname": "Иван", "lastname": "Иванов"},
    }
    articles = [
        {"id": 1, "sender": "Customer", "internal": False, "content_type": "text/html",
         "body": "ФИО: Иванов Иван Иванович<br>ЭМК: 11111111-2222-3333-4444-555555555555<br>Вопрос по записи",
         "created_at": now.isoformat()},
    ]

    class FakeZammad:
        def __init__(self, *a, **kw): pass
        def search_tickets_range(self, *a, **kw): return [ticket]
        def articles_by_ticket(self, tid): return articles

    monkeypatch.setattr(service, "ZammadClient", FakeZammad)
    monkeypatch.setattr(service, "get_meta", lambda *a, **kw: "2026-12-01")
    monkeypatch.setattr(service, "set_meta", lambda *a, **kw: None)

    def fake_execute(sql, params=None):
        if "SELECT id FROM" in sql and "NOT articles_fetched" in sql:
            return [{"id": 500}]
        if "SELECT id FROM" in sql:
            return []
        return []

    monkeypatch.setattr(service, "execute", fake_execute)
    res = service.extract_incremental(articles_limit=10)
    assert res["new_tickets"] == 1
    assert res["articles_fetched"] == 1


def test_extract_multiple_articles_edge_cases(monkeypatch):
    from datetime import datetime, timezone
    from app.zammad_ai import service

    now = datetime(2026, 12, 13, tzinfo=timezone.utc)
    tickets = [
        {"id": 1, "number": "1", "title": "Нормальный", "created_at": now.isoformat(),
         "updated_at": now.isoformat(), "state": "open"},
        {"id": 2, "number": "2", "title": "Пустая переписка", "created_at": now.isoformat(),
         "updated_at": now.isoformat(), "state": "open"},
        {"id": 3, "number": "3", "title": "Внешнее письмо", "created_at": now.isoformat(),
         "updated_at": now.isoformat(), "state": "open"},
    ]
    bodies = {
        1: [{"id": 11, "sender": "Customer", "internal": False, "content_type": "text/html",
             "body": "<p>ФИО: Петров Пётр</p><p>Вопрос</p>", "created_at": now.isoformat()}],
        2: [{"id": 21, "sender": "System", "internal": False, "content_type": "text/html",
             "body": "Здравствуйте! Это автоматический ответ, чтобы вы знали.", "created_at": now.isoformat()}],
        3: [{"id": 31, "sender": "Customer", "internal": False, "content_type": "text/plain",
             "body": "ВНИМАНИЕ! Письмо было отправлено внешним отправителем. Не переходите по ссылкам и не открывайте вложения, пока не убедитесь, что это безопасно.\nПрошу прислать чек", "created_at": now.isoformat()}],
    }

    class FakeZammad:
        def __init__(self, *a, **kw): pass
        def search_tickets_range(self, *a, **kw): return tickets
        def articles_by_ticket(self, tid): return bodies[tid]

    monkeypatch.setattr(service, "ZammadClient", FakeZammad)
    monkeypatch.setattr(service, "get_meta", lambda *a, **kw: "2026-12-01")
    monkeypatch.setattr(service, "set_meta", lambda *a, **kw: None)
    saved_articles = []

    def fake_execute(sql, params=None):
        if "NOT articles_fetched" in sql:
            return [{"id": 1}, {"id": 2}, {"id": 3}]
        if "SELECT id FROM" in sql:
            return []
        if "INSERT INTO" in sql and "ticket_articles" in sql:
            saved_articles.append(params)
        return []

    monkeypatch.setattr(service, "execute", fake_execute)
    res = service.extract_incremental(articles_limit=10)
    assert res["new_tickets"] == 3
    assert res["articles_fetched"] == 3
    assert len(saved_articles) == 3
    # Внешнее предупреждение срезано при сохранении
    assert saved_articles[2][5] == "Прошу прислать чек"


def test_process_batch_honors_stop_flag(monkeypatch):
    from datetime import datetime, timezone
    from app.zammad_ai import service

    rows = [{"id": i, "number": str(i), "title": "t",
             "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc), "emk": None}
            for i in range(20)]
    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Кат", {1}, {}))
    monkeypatch.setattr(service, "_build_matcher", lambda: service.TemplateMatcher())
    monkeypatch.setattr(service, "taxonomy_version", lambda: 1)
    monkeypatch.setattr(service, "_get_articles", lambda tid: [
        {"sender": "Customer", "internal": False, "body_text": "вопрос", "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc)}
    ])
    flags = {"stop_requested": "1"}
    monkeypatch.setattr(service, "get_meta", lambda k, d=None: flags.get(k, d))
    monkeypatch.setattr(service, "set_meta", lambda k, v: flags.__setitem__(k, v))
    monkeypatch.setattr(service, "execute", lambda sql, p=None: rows if "SELECT t.* FROM" in sql else [])

    res = service.process_batch(limit=0, dry_run=True)
    assert res.get("stopped") is True


def test_exam_regex_branch_goes_to_email_subcategory(monkeypatch):
    from datetime import datetime, timezone
    from app.zammad_ai import service

    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    body = (
        'Текст обращения: Прошу выслать обследование "Биопсия при эндоскопии" от "01/12/2026" '
        'выполненное для "Гордеева Екатерина Федоровна", город "Санкт-Петербург", '
        'ID "34a07f83-139d-429f-8648-de36de2e84d1"'
    )
    rows = [
        {"id": 100, "number": "22541000", "title": "Запрос отправки обследования по email",
         "created_at": now, "updated_at": now,
         "emk": "34a07f83-139d-429f-8648-de36de2e84d1"},
        {"id": 101, "number": "22541001", "title": "Запрос отправки анализа по email",
         "created_at": now, "updated_at": now,
         "emk": "34a07f83-139d-429f-8648-de36de2e84d1"},
    ]
    bodies = {
        # тикет 100: клиент только отправил форму — оператор не отвечал
        100: [{"sender": "Customer", "internal": False, "body_text": body, "created_at": now}],
        # тикет 101: оператор ответил — resolved
        101: [
            {"sender": "Customer", "internal": False, "body_text": body, "created_at": now},
            {"sender": "Agent", "internal": False,
             "body_text": "Здравствуйте! Направили результаты на вашу почту.", "created_at": now},
        ],
    }

    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Результаты", {1}, {}))
    monkeypatch.setattr(service, "_build_matcher", lambda: service.TemplateMatcher())
    monkeypatch.setattr(service, "taxonomy_version", lambda: 1)
    monkeypatch.setattr(service, "get_meta", lambda k, d=None: "0")
    monkeypatch.setattr(service, "set_meta", lambda k, v: None)
    monkeypatch.setattr(service, "_get_articles", lambda tid: bodies[tid])
    monkeypatch.setattr(service, "_check_exam_duplicate", lambda *a: None)
    monkeypatch.setattr(service, "_resolve_exam_topic", lambda valid: (1, 7))
    monkeypatch.setattr(
        service, "execute", lambda sql, p=None: rows if "SELECT t.* FROM" in sql else []
    )

    saved = []
    monkeypatch.setattr(service, "_save_classification", lambda tid, res, *a: saved.append(res))

    stats = service.process_batch(limit=5, dry_run=False, llm_delay=0)
    assert stats["by_regex"] == 2
    assert saved[0]["category_id"] == 1
    assert saved[0]["subcategory_id"] == 7
    assert saved[0]["exam_name"] == "Биопсия при эндоскопии"
    assert saved[0]["resolved"] is False  # без ответа оператора
    assert saved[1]["resolved"] is True   # оператор ответил


def test_has_agent_reply_ignores_internal_and_auto():
    from app.zammad_ai.text_utils import has_agent_reply

    auto = (
        "Здравствуйте!\nБлагодарим вас за обращение!\nЭто автоматический ответ, "
        "чтобы вы знали, что мы получили ваше письмо."
    )
    arts = [
        _art("Agent", auto, 1),
        _art("Agent", "внутренняя заметка", 2, internal=True),
    ]
    assert has_agent_reply(arts) is False
    arts.append(_art("Agent", "Направили результаты на вашу почту.", 3))
    assert has_agent_reply(arts) is True


def test_resolve_exam_topic_creates_then_finds(monkeypatch):
    from app.zammad_ai import service

    calls = {"select": 0}
    inserts = []

    def fake_execute(sql, params=None):
        if "sc.parent_id IS NOT NULL" in sql:  # поиск подкатегории
            calls["select"] += 1
            return [{"id": 7}] if calls["select"] > 1 else []
        if "INSERT INTO" in sql:
            inserts.append(params)
            return [{"id": 9}]
        if sql.strip().startswith("SELECT parent_id"):
            return [{"parent_id": 1}]
        return []

    monkeypatch.setattr(service, "execute", fake_execute)
    monkeypatch.setattr(service, "_find_results_category_id", lambda: 1)
    monkeypatch.setattr(service, "taxonomy_version", lambda: 3)

    assert service._resolve_exam_topic({1}) == (1, 9)  # создали
    assert inserts[0][:4] == (
        service.EXAM_SUBCATEGORY_NAME,
        "Клиент просит направить результаты обследования или анализа на электронную почту",
        1,
        3,
    )
    assert service._resolve_exam_topic({1}) == (1, 7)  # нашли существующую

    # Без категории результатов нельзя подставлять произвольную тему
    monkeypatch.setattr(service, "_find_results_category_id", lambda: None)
    monkeypatch.setattr(service, "_find_exam_subcategory_id", lambda: None)
    assert service._resolve_exam_topic({1, 5}) == (None, None)
    assert service._ensure_exam_subcategory(None) is None  # без родителя не создаём


def test_backfill_exam_subcategory(monkeypatch):
    from app.zammad_ai import service

    articles_by_id = {
        11: [{"sender": "Agent", "internal": False,
              "body_text": "Здравствуйте! Направили результаты на вашу почту.", "created_at": None}],
        12: [{"sender": "Customer", "internal": False, "body_text": "только форма", "created_at": None}],
    }
    updates = []

    def fake_execute(sql, params=None):
        if "sc.parent_id IS NOT NULL" in sql:
            return [{"id": 7}]
        if sql.strip().startswith("SELECT parent_id"):
            return [{"parent_id": 1}]
        if sql.strip().startswith("SELECT cl.ticket_id, cl.subcategory_id, cl.resolved"):
            return [
                {"ticket_id": 11, "subcategory_id": None, "resolved": False},
                {"ticket_id": 12, "subcategory_id": None, "resolved": False},
            ]
        if sql.strip().startswith("UPDATE"):
            updates.append(params)
        return []

    monkeypatch.setattr(service, "execute", fake_execute)
    monkeypatch.setattr(service, "_get_articles", lambda tid: articles_by_id[tid])

    res = service.backfill_exam_subcategory()
    assert res["updated"] == 2
    assert res["resolved_updated"] == 1  # resolved только там, где оператор ответил
    assert res["subcategory_id"] == 7 and res["skipped"] is False and res["dry_run"] is False
    assert updates == [(1, 7, True, 11), (1, 7, False, 12)]

    dry = service.backfill_exam_subcategory(dry_run=True)
    assert dry["updated"] == 2 and dry["dry_run"] is True
    assert len(updates) == 2  # dry-run ничего не пишет


class _FakeReviewOllama:
    def __init__(self, *a, **kw):
        pass

    def chat(self, **kw):
        return {
            "decisions": [
                {"name": "Оплата ДМС онлайн", "action": "create",
                 "category_name": "Оплата через ДМС",
                 "description": "Оплата услуг по полису ДМС", "parent": "Результаты"},
                {"name": "Вопросы по ЭЛН", "action": "merge", "target_name": "ЭЛН"},
                {"name": "Спам-рассылки", "action": "reject"},
            ]
        }


def test_review_proposals_creates_merges_rejects(monkeypatch):
    from app.zammad_ai import service

    proposals = [
        {"name": "Оплата ДМС онлайн", "description": "оплата по ДМС", "tickets": 40,
         "samples": ["Не могу оплатить по ДМС"]},
        {"name": "Вопросы по ЭЛН", "description": "электронные больничные", "tickets": 12,
         "samples": []},
        {"name": "Спам-рассылки", "description": "мусор", "tickets": 8, "samples": []},
    ]
    counts = {"Оплата ДМС онлайн": 40, "Вопросы по ЭЛН": 12, "Спам-рассылки": 8}
    inserts, updates = [], []

    def fake_execute(sql, params=None):
        if "GROUP BY proposed_new->>'name'" in sql:  # группировка тикетов по темам
            return proposals
        if "count(*)::int AS c FROM" in sql:  # число тикетов предложения
            return [{"c": counts.get(params[0], 0)}]
        if sql.strip().startswith("SELECT id, name, parent_id FROM"):  # поиск категории по имени
            name = params[0].lower()
            if "результаты" in name:
                return [{"id": 1, "name": "Результаты", "parent_id": None}]
            if "элн" in name:
                return [{"id": 3, "name": "ЭЛН", "parent_id": None}]
            return []
        if "INSERT INTO" in sql:
            inserts.append(params)
            return [{"id": 8}]
        if sql.strip().startswith("UPDATE"):
            updates.append((sql, params))
        return []

    monkeypatch.setattr(service, "execute", fake_execute)
    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Результаты", {1}, {}))
    monkeypatch.setattr(service, "taxonomy_version", lambda: 3)
    monkeypatch.setattr(service, "bump_version", lambda: 4)

    res = service.review_proposals(min_count=1, client=_FakeReviewOllama())

    # 12k тикетов → 3 темы → 1 вызов LLM; тикеты переписаны пакетно
    assert res["reviewed"] == 3
    assert res["created"] == 1 and res["merged"] == 1 and res["rejected"] == 1
    assert res["tickets_updated"] == 60
    # create: узел создан под родителем «Результаты», тикеты направлены в (parent, sub)
    assert inserts[0][:4] == ("Оплата через ДМС", "Оплата услуг по полису ДМС", 1, 3)
    assert (1, 8, "Оплата ДМС онлайн") in [u[1] for u in updates]
    # merge: тикеты переписаны на существующую категорию ЭЛН без создания узла
    assert (3, None, "Вопросы по ЭЛН") in [u[1] for u in updates]
    # reject: предложение очищено
    clear = [u for u in updates if "proposed_new = NULL" in u[0] and u[1] == ("Спам-рассылки",)]
    assert len(clear) == 1


def test_review_proposals_dry_run_writes_nothing(monkeypatch):
    from app.zammad_ai import service

    monkeypatch.setattr(service, "_aggregate_proposals", lambda mc, lim=0: [
        {"name": "Новая тема", "description": "x", "tickets": 10, "samples": []}
    ])
    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Кат", {1}, {}))

    def fake_execute(sql, params=None):
        if "count(*)::int AS c FROM" in sql:
            return [{"c": 10}]
        if sql.strip().startswith("SELECT id, name, parent_id FROM"):
            return []
        if "INSERT INTO" in sql or sql.strip().startswith("UPDATE"):
            raise AssertionError("dry_run не должен ничего писать")
        return []

    class SingleDecisionOllama:
        def __init__(self, *a, **kw):
            pass

        def chat(self, **kw):
            return {"decisions": [
                {"name": "Новая тема", "action": "create", "category_name": "Новая тема"}
            ]}

    monkeypatch.setattr(service, "execute", fake_execute)
    res = service.review_proposals(min_count=1, dry_run=True, client=SingleDecisionOllama())
    assert res["dry_run"] is True and res["created"] == 1 and res["tickets_updated"] == 10


def test_process_batch_runs_auto_review_at_end(monkeypatch):
    from datetime import datetime, timezone
    from app.zammad_ai import service

    rows = [{"id": i, "number": str(i), "title": "t",
             "created_at": datetime(2026, 12, 1, tzinfo=timezone.utc), "emk": None}
            for i in range(3)]
    calls = []

    def fake_review(**kwargs):
        calls.append(kwargs)
        return {"reviewed": 4, "created": 1, "merged": 2, "rejected": 1,
                "skipped": 0, "tickets_updated": 10, "dry_run": False, "changes": []}

    monkeypatch.setattr(service, "review_proposals", fake_review)
    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Кат", {1}, {}))
    monkeypatch.setattr(service, "_build_matcher", lambda: service.TemplateMatcher())
    monkeypatch.setattr(service, "taxonomy_version", lambda: 1)
    monkeypatch.setattr(service, "get_meta", lambda k, d=None: "0")
    monkeypatch.setattr(service, "set_meta", lambda k, v: None)
    # пустые переписки — тикеты пропускаются, до LLM не доходит
    monkeypatch.setattr(service, "_get_articles", lambda tid: [])
    monkeypatch.setattr(service, "execute", lambda sql, p=None: rows if "SELECT t.* FROM" in sql else [])
    monkeypatch.setattr(service.settings.zammadai, "taxonomy_autogrow_min_count", 5)

    stats = service.process_batch(limit=5, dry_run=False, llm_delay=0)
    assert len(calls) == 1
    assert calls[0]["min_count"] == 5
    assert calls[0]["limit"] == service.AUTO_REVIEW_LIMIT
    assert calls[0]["cluster_sample"] == service.AUTO_CLUSTER_SAMPLE
    assert stats["taxonomy_growth"] == {"reviewed": 4, "created": 1, "merged": 2,
                                        "rejected": 1, "tickets_updated": 10}

    calls.clear()
    service.process_batch(limit=5, dry_run=True)
    assert calls == []  # в dry-run авторасширение не запускается


def test_review_proposals_clusters_uncategorized_tail(monkeypatch):
    from app.zammad_ai import service

    class ClusterOllama:
        def __init__(self, *a, **kw):
            pass

        def chat(self, system=None, user=None, schema=None, **kw):
            if schema is service.ISSUE_SCHEMA:  # извлечение фраз из выборки
                return {"issues": [
                    {"ticket_id": 1, "issue": "Не приходят пуш-уведомления"},
                    {"ticket_id": 2, "issue": "Не приходят пуш-уведомления"},
                    {"ticket_id": 3, "issue": "Не приходят пуш-уведомления"},
                    {"ticket_id": 4, "issue": "Разовый странный вопрос"},
                ]}
            return {"decisions": [  # обзор сгруппированных тем
                {"name": "Не приходят пуш-уведомления", "action": "create",
                 "category_name": "Push-уведомления приложения", "parent": None},
                {"name": "Разовый странный вопрос", "action": "create", "category_name": "Мусор"},
            ]}

    sampled = [
        {"ticket_id": 1, "issue_summary": "Нет пушей", "problem": None},
        {"ticket_id": 2, "issue_summary": "Нет пушей", "problem": None},
        {"ticket_id": 3, "issue_summary": "Нет пушей", "problem": None},
        {"ticket_id": 4, "issue_summary": "Странное", "problem": None},
    ]
    inserts, updates = [], []

    def fake_execute(sql, params=None):
        if "ORDER BY random()" in sql:  # выборка хвоста «Прочее»
            return sampled
        if sql.strip().startswith("SELECT id, name, parent_id FROM"):
            return []
        if "INSERT INTO" in sql:
            inserts.append(params)
            return [{"id": 9}]
        if sql.strip().startswith("UPDATE"):
            updates.append(params)
        return []

    monkeypatch.setattr(service, "execute", fake_execute)
    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Результаты", {1}, {}))
    monkeypatch.setattr(service, "taxonomy_version", lambda: 3)
    monkeypatch.setattr(service, "bump_version", lambda: 4)
    monkeypatch.setattr(service, "CLUSTER_MIN_TICKETS", 2)

    res = service.review_proposals(min_count=1, client=ClusterOllama(), cluster_sample=4)

    cluster = res["cluster"]
    # «Разовый странный вопрос» (1 вхождение < min 2) отсёкся до LLM-решений
    assert cluster["sampled"] == 4 and cluster["themes"] == 1
    assert cluster["created"] == 1 and cluster["tickets_updated"] == 3
    assert inserts[0][0] == "Push-уведомления приложения"
    assert updates and updates[0][:2] == (9, None)  # верхнеуровневая категория
    assert sorted(updates[0][2]) == [1, 2, 3]  # пакетный UPDATE по списку тикетов


def test_exam_subject_branch_classifies_non_template_form(monkeypatch):
    """Субъект формы «Запрос отправки … по email», но тело не по шаблону → детерминированно в тему."""
    from datetime import datetime, timezone
    from app.zammad_ai import service

    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    rows = [
        {"id": 200, "number": "2", "title": "Запрос отправки заключения врача по email",
         "created_at": now, "updated_at": now, "emk": None},
        {"id": 201, "number": "3", "title": "Запрос отправки анализа по email ",
         "created_at": now, "updated_at": now, "emk": None},
    ]
    bodies = {
        200: [{"sender": "Customer", "internal": False,
               "body_text": "Прошу прислать заключение терапевта", "created_at": now}],
        201: [
            {"sender": "Customer", "internal": False,
             "body_text": "Пришлите анализ", "created_at": now},
            {"sender": "Agent", "internal": False,
             "body_text": "Здравствуйте! Направили на почту.", "created_at": now},
        ],
    }

    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Результаты", {1}, {}))
    monkeypatch.setattr(service, "_build_matcher", lambda: service.TemplateMatcher())
    monkeypatch.setattr(service, "taxonomy_version", lambda: 1)
    monkeypatch.setattr(service, "get_meta", lambda k, d=None: "0")
    monkeypatch.setattr(service, "set_meta", lambda k, v: None)
    monkeypatch.setattr(service, "_get_articles", lambda tid: bodies[tid])
    monkeypatch.setattr(service, "_resolve_exam_topic", lambda valid: (1, 7))
    monkeypatch.setattr(
        service, "execute", lambda sql, p=None: rows if "SELECT t.* FROM" in sql else []
    )

    saved = []
    monkeypatch.setattr(service, "_save_classification", lambda tid, res, *a: saved.append(res))

    stats = service.process_batch(limit=5, dry_run=False, llm_delay=0)
    assert stats["by_regex"] == 2
    assert saved[0]["category_id"] == 1 and saved[0]["subcategory_id"] == 7
    assert saved[0]["exam_name"] is None
    assert saved[0]["resolved"] is False   # без ответа оператора
    assert saved[1]["resolved"] is True    # оператор ответил
    assert "Запрос отправки" in saved[0]["problem"]


def test_backfill_repoints_rule_exam_subjects(monkeypatch):
    from app.zammad_ai import service

    rule_rows = [
        {"ticket_id": 11, "title": "Запрос отправки анализа по email"},
        {"ticket_id": 12, "title": "Запрос отправки заключения врача по email"},
        {"ticket_id": 13, "title": "Обратная связь по функционалу FAQ"},
    ]
    updates = []

    def fake_execute(sql, params=None):
        if "sc.parent_id IS NOT NULL" in sql:
            return [{"id": 7}]
        if sql.strip().startswith("SELECT parent_id FROM"):
            return [{"parent_id": 1}]
        if "cl.handled_by = 'rule'" in sql:  # rule-проход бэкфилла
            return rule_rows
        if "cl.handled_by = 'regex'" in sql or "SELECT cl.ticket_id, cl.subcategory_id" in sql:
            return []
        if sql.strip().startswith("UPDATE"):
            updates.append(params)
        return []

    monkeypatch.setattr(service, "execute", fake_execute)
    monkeypatch.setattr(service, "_find_results_category_id", lambda: 1)

    res = service.backfill_exam_subcategory()
    # FAQ не тронули — только субъекты «Запрос отправки … по email»
    assert res["rule_updated"] == 2
    assert updates and updates[-1] == (1, 7, [11, 12])


def test_lk_mask_precedes_similarity_and_llm(monkeypatch):
    from app.zammad_ai import service

    rows = [
        {"id": 1, "title": "Заявка на подключение ЛК"},
        {"id": 2, "title": " ЗАЯВКА  на подключение ЛК "},
        {"id": 3, "title": "Подключение личного кабинета"},
        {"id": 4, "title": "Заявка на подключение ЛК через ЕСИА"},
        {"id": 5, "title": "  Заявка на подключение ЛК  через есиа "},
    ]
    calls, saved = [], []

    def ensure(version):
        calls.append(version)
        return 70, 71

    def save(tid, result, cats, parents, version, source):
        assert result["category_id"] == 70 and 70 in cats
        assert result["subcategory_id"] == 71 and parents[71] == 70
        assert result["is_digital_product"]
        saved.append((tid, source))

    def unexpected(*args, **kwargs):
        pytest.fail("Форма подключения ЛК должна обрабатываться только маской")

    monkeypatch.setattr(service, "execute", lambda sql, *args: rows if "SELECT t.*" in sql else [])
    monkeypatch.setattr(service, "_taxonomy_text", lambda: ("[1] Результаты", {1}, {}))
    monkeypatch.setattr(service, "_ensure_lk_topic", ensure)
    monkeypatch.setattr(service, "_build_matcher", lambda: None)
    monkeypatch.setattr(service, "taxonomy_version", lambda: 4)
    monkeypatch.setattr(service, "get_meta", lambda *args: "0")
    monkeypatch.setattr(service, "set_meta", lambda *args: None)
    monkeypatch.setattr(service, "_get_articles", lambda tid: [
        {"sender": "Customer", "body_text": "Прошу прислать результаты анализа на почту"}
    ] * (tid - 1))
    monkeypatch.setattr(service, "_save_classification", save)
    monkeypatch.setattr(service, "_check_duplicate", unexpected)
    monkeypatch.setattr(service, "_classify_with_llm", unexpected)
    assert service.process_batch(dry_run=True)["by_regex"] == len(rows)
    assert calls == saved == []
    stats = service.process_batch(dry_run=False)
    assert stats["by_regex"] == len(rows) and stats["by_llm"] == stats["by_similarity"] == 0
    assert calls == [4]
    assert saved == [(row["id"], "regex") for row in rows]
    assert not service.parse_lk_connect("Заявка на подключение ЛК через ЕСИА не работает")
    assert not service.parse_lk_connect("Ошибка при подключении ЛК")


def test_lk_topic_uses_exact_parent(monkeypatch):
    from contextlib import nullcontext
    from unittest.mock import MagicMock
    from app.zammad_ai import service

    cur = MagicMock()
    monkeypatch.setattr(service, "get_conn_tx", lambda: nullcontext(cur))
    cur.fetchall.side_effect = [[], [{"id": 70}], [], [{"id": 71}]]
    assert service._ensure_lk_topic(4) == (70, 71)
    assert cur.execute.call_args_list[1].args[1] == ("Приложение и личный кабинет", None, True, 4)
    assert cur.execute.call_args_list[3].args[1] == ("Регистрация аккаунта", 70, True, 4)
    cur.fetchall.side_effect = [[{"id": 70}], [{"id": 71}]]
    assert service._ensure_lk_topic(4) == (70, 71)
    assert cur.execute.call_args.args[1] == (70, "Регистрация аккаунта")
    cur.fetchall.side_effect = [[{"id": 70}, {"id": 72}]]
    assert service._ensure_lk_topic(4) == (None, None)


def test_similarity_preserves_pair_and_rejects_ties(monkeypatch):
    from app.zammad_ai import service

    text = "Прошу перенести запись врача на следующую неделю"
    rows = [{"body_text": text, "category_id": 7, "subcategory_id": 9}]
    monkeypatch.setattr(service, "execute", lambda sql: rows)
    matcher = service._build_matcher()
    assert matcher.match(text)[0] == (7, 9)
    matcher.add_template(text, (7, 8))
    assert matcher.match(text) is None


def test_classification_rejects_foreign_subcategory(monkeypatch):
    from app.zammad_ai import service

    inserts = []

    def execute(sql, params):
        if "INSERT INTO" in sql:
            inserts.append(params[:3])
        return []

    monkeypatch.setattr(service, "execute", execute)
    monkeypatch.setattr(service, "_get_articles", lambda tid: [])
    for category in (1, 7, 42):
        result = {"category_id": category, "subcategory_id": 9}
        service._save_classification(10, result, {1, 7}, {9: 7}, 1, "llm")
    assert inserts == [(10, 1, None), (10, 7, 9), (10, None, None)]


def test_backfill_lk_preview_and_apply(monkeypatch):
    from contextlib import nullcontext
    from unittest.mock import MagicMock
    from app.zammad_ai import service

    cur = MagicMock()
    monkeypatch.setattr(service, "get_conn_tx", lambda: nullcontext(cur))
    monkeypatch.setattr(service, "taxonomy_version", lambda: 4)
    cur.fetchall.side_effect = [[], [{"ticket_id": 8}]]
    preview = service.backfill_lk(dry_run=True, limit=1)
    assert preview["lk_updated"] == 1 and preview["lk_subcategory_id"] is None
    assert all(call.args[0].strip().startswith("SELECT") for call in cur.execute.call_args_list)
    assert "заявка на подключение лк через есиа" in cur.execute.call_args.args[1][0]
    assert cur.execute.call_args.args[1][-1] == 1

    cur.fetchall.side_effect = [[{"id": 70}], [{"id": 71}], [{"ticket_id": 8}]]
    result = service.backfill_lk(dry_run=False)
    assert result == {"lk_updated": 1, "lk_category_id": 70, "lk_subcategory_id": 71}
    assert cur.execute.call_args_list[-2].args[1] == (70, 71, 4, [8])
    assert cur.execute.call_args.args[1] == ([8],)


def test_backfill_endpoint_lk_only(monkeypatch):
    from contextlib import nullcontext
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.zammad_ai import router, service

    app = FastAPI()
    app.include_router(router.router, prefix="/zammad-ai")
    app.dependency_overrides[router.require_pipeline_access] = lambda: None
    monkeypatch.setattr(router, "pipeline_lock", lambda name: nullcontext())
    monkeypatch.setattr(router, "init_schema", lambda: pytest.fail("DDL в режиме просмотра"))
    monkeypatch.setattr(service, "backfill_exam_subcategory", lambda *a: pytest.fail("Отдельный проход"))
    calls = []

    def backfill(dry_run, limit):
        calls.append((dry_run, limit))
        return {"lk_updated": 3}

    monkeypatch.setattr(service, "backfill_lk", backfill)
    with TestClient(app) as client:
        response = client.post("/zammad-ai/backfill-exam-subcategory",
                               json={"scope": "lk", "dry_run": True, "limit": 3})
    assert response.status_code == 200
    assert response.json()["lk_updated"] == 3
    assert calls == [(True, 3)]


def test_backfill_all_without_exam_category(monkeypatch):
    from app.zammad_ai import service

    from app.zammad_ai.schemas import BackfillRequest

    monkeypatch.setattr(service, "backfill_undelivered", lambda *a: {"undelivered_updated": 3})
    monkeypatch.setattr(service, "backfill_lk", lambda *a: {"lk_updated": 2})
    monkeypatch.setattr(service, "execute", lambda sql, params=None: [])
    monkeypatch.setattr(service, "_ensure_exam_subcategory", lambda *a: pytest.fail("dry_run"))
    request = BackfillRequest(dry_run=True)
    assert request.scope == "all"
    result = service.backfill_topics(**request.model_dump())
    assert result["undelivered_updated"] == 3
    assert result["lk_updated"] == 2 and result["exam_skipped"] and not result["skipped"]


def test_extract_marks_only_exact_returned_mail(monkeypatch):
    from unittest.mock import Mock
    from app.zammad_ai import service

    client = Mock()
    client.search_tickets_range.return_value = [
        {"id": 1, "title": " Undelivered Mail Returned  to Sender "},
        {"id": 2, "title": "Undelivered Mail Returned to Sender: report"},
        {"id": 3, "title": "Delivery Status Notification"},
    ]
    flags = {}

    def execute(sql, params=None):
        if "INSERT INTO" in sql:
            flags[params[0]] = params[10:12]
        return []

    backfill = Mock()
    monkeypatch.setattr(service, "ZammadClient", lambda: client)
    monkeypatch.setattr(service, "get_meta", lambda *a: None)
    monkeypatch.setattr(service, "set_meta", lambda *a: None)
    monkeypatch.setattr(service, "execute", execute)
    monkeypatch.setattr(service, "backfill_undelivered", backfill)
    service.extract_incremental()
    assert flags == {1: (True, False), 2: (False, True), 3: (False, True)}
    backfill.assert_called_once_with(dry_run=False, ticket_ids=[1])


def test_undelivered_scope_preview_and_create(monkeypatch):
    from contextlib import nullcontext
    from unittest.mock import MagicMock
    from app.zammad_ai import service
    from app.zammad_ai.schemas import BackfillRequest, BackfillResponse

    cur = MagicMock()
    monkeypatch.setattr(service, "get_conn_tx", lambda: nullcontext(cur))
    monkeypatch.setattr(service, "taxonomy_version", lambda: 5)
    monkeypatch.setattr(service, "backfill_lk", lambda *a: pytest.fail("ЛК"))
    monkeypatch.setattr(service, "backfill_exam_subcategory", lambda *a: pytest.fail("Результаты"))
    request = BackfillRequest(scope="undelivered", dry_run=True, limit=1)
    cur.fetchall.side_effect = [[], [{"id": 17}]]
    result = BackfillResponse(**service.backfill_topics(**request.model_dump()))
    assert result.undelivered_updated == 1
    assert all(call.args[0].strip().startswith("SELECT") for call in cur.execute.call_args_list)
    assert cur.execute.call_args.args[1][-1] == 1

    cur.fetchall.side_effect = [[], [{"id": 17}], [], [{"id": 80}], [], [{"id": 81}]]
    result = service.backfill_undelivered(dry_run=False)
    inserts = [call.args[1] for call in cur.execute.call_args_list if "INSERT INTO" in call.args[0]]
    assert inserts == [
        ("Служебное и спам", None, False, 5),
        ("Undelivered Mail Returned to Sender", 80, False, 5),
        (80, 81, 5, "Undelivered Mail Returned to Sender", [17]),
    ]
    assert result["undelivered_subcategory_id"] == 81


def test_process_saves_while_main_loop_is_busy(monkeypatch, caplog):
    from threading import Event
    from app.zammad_ai import service

    rows = [{"id": i, "number": f"T{i}", "title": "Обращение"} for i in range(1, 9)]
    rows[2]["title"] = "Заявка на подключение ЛК"
    rows[3]["title"] = "Игнорировать"
    template = "Прошу перенести запись врача на следующую неделю"
    matcher = TemplateMatcher()
    matcher.add_template(template, (1, 2))
    second_started, first_saved = Event(), Event()
    saved, errors = [], []

    def articles(tid):
        if tid == 2:
            second_started.set()
            # Основной поток ещё не отправил вторую задачу в пул.
            assert first_saved.wait(3)
            return []
        text = template if tid == 5 else f"Закрытый текст обращения {tid}"
        return [{"sender": "Customer", "body_text": text}]

    def classify(client, tax, conv):
        if conv.endswith("1"):
            assert second_started.wait(3)
        if conv.endswith("7"):
            raise RuntimeError("Не удалось классифицировать")
        return {"category_id": 1, "subcategory_id": 2}

    def execute(sql, params=None):
        if "SELECT t.*" in sql:
            return rows
        if "SELECT id, name" in sql:
            return [{"id": 1, "name": "Приём", "parent_id": None, "description": ""},
                    {"id": 2, "name": "Перенос", "parent_id": 1, "description": ""}]
        if "INSERT INTO" in sql and "'error'" in sql:
            errors.append(params[0])
        return []

    def save(tid, result, *args):
        saved.append(tid)
        if tid == 1:
            first_saved.set()
        return result["category_id"], result["subcategory_id"]

    monkeypatch.setattr(service, "execute", execute)
    monkeypatch.setattr(service, "set_meta", lambda *args: None)
    monkeypatch.setattr(service, "get_meta", lambda *args: "0")
    monkeypatch.setattr(service, "taxonomy_version", lambda: 1)
    monkeypatch.setattr(service, "_get_articles", articles)
    monkeypatch.setattr(service, "_classify_with_llm", classify)
    monkeypatch.setattr(service, "_save_classification", save)
    monkeypatch.setattr(service, "_ensure_lk_topic", lambda version: (70, 71))
    monkeypatch.setattr(service, "_check_duplicate", lambda c, t, a: 99 if t["id"] == 6 else None)
    monkeypatch.setattr(service, "_mark_duplicate", lambda *a: None)
    monkeypatch.setattr(service, "_build_matcher", lambda: matcher)
    monkeypatch.setattr(service, "review_proposals", lambda **kwargs: {
        "reviewed": 0, "created": 0, "merged": 0, "rejected": 0, "tickets_updated": 0,
    })
    monkeypatch.setattr(service, "OllamaClient", lambda *args, **kwargs: None)
    caplog.set_level("INFO", logger=service.__name__)
    stats = service.process_batch(concurrency=2, ignore_subjects="Игнорировать")
    assert stats["total"] == stats["processed"] == 8
    assert stats["by_llm"] == 2 and errors == [7]
    assert sorted(saved) == [1, 3, 4, 5, 8]
    for key in ("by_regex", "by_rule", "by_similarity", "skipped", "errors", "duplicates"):
        assert stats[key] == 1
    assert "Закрытый текст" not in caplog.text
    assert "Приём → Перенос (100%)" in caplog.text
    progress = [line for line in caplog.messages if line.startswith("[PROGRESS]")]
    assert len(progress) == 8
    for i, line in enumerate(progress, 1):
        assert f"{i}/8 " in line
        assert f"#T{i} (id={i}) → " in caplog.text


def test_process_route_forwards_concurrency(monkeypatch):
    from contextlib import nullcontext
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.zammad_ai import router, service

    app = FastAPI()
    app.include_router(router.router, prefix="/zammad-ai")
    app.dependency_overrides[router.require_pipeline_access] = lambda: None
    monkeypatch.setattr(router, "pipeline_lock", lambda name: nullcontext())
    monkeypatch.setattr(router, "init_schema", lambda: None)
    seen = []

    def process(*args, concurrency=None):
        seen.append(concurrency)
        return service._BatchProgress(0, True).stats

    monkeypatch.setattr(service, "process_batch", process)
    with TestClient(app) as client:
        for payload in ({"concurrency": 6}, {}):
            response = client.post("/zammad-ai/process", json=payload)
            assert response.status_code == 200
            assert response.json()["total"] == 0
        assert client.post("/zammad-ai/process", json={"concurrency": 17}).status_code == 422
    assert seen == [6, None]


@pytest.mark.asyncio
@pytest.mark.parametrize("configured,code", [("", 503), ("correct", 401)])
async def test_service_auth_rejects_without_oauth(monkeypatch, configured, code):
    from unittest.mock import AsyncMock
    from fastapi import HTTPException, Request
    from fastapi.security import HTTPAuthorizationCredentials
    from app.knowledge_base import router as kb
    from app.zammad_ai import router

    monkeypatch.setattr(router.settings.zammadai, "enabled", True)
    monkeypatch.setattr(router.settings.zammadai, "service_token", configured)
    req = Request({"type": "http", "headers": [(b"x-dwh-auth", b"service")]})
    creds = HTTPAuthorizationCredentials(scheme="Bearer", credentials="bad-token")
    oauth = AsyncMock()
    for module, dep in [(kb, kb.require_kb_write), (router, router.require_pipeline_access)]:
        monkeypatch.setattr(module, "get_current_user", oauth)
        with pytest.raises(HTTPException) as exc:
            await dep(req, creds)
        assert exc.value.status_code == code
        assert creds.credentials not in exc.value.detail
    oauth.assert_not_called()
