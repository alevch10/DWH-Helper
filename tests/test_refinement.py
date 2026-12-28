"""Проверки детализации. Интеграционный сценарий использует отдельный PostgreSQL."""

import os
from unittest.mock import Mock

import pytest

from app.zammad_ai import refinement as ref
from app.zammad_ai.schemas import RefinementRequest


def proposal():
    return dict(
        subcategory="Авторизация",
        issue="Не приходит код",
        kind="BUG",
        recommendation="Проверить доставку кодов",
    )


def test_dual_review_excludes_unknown_and_rejected():
    client = Mock()
    client.chat.side_effect = [
        {"items": [dict(index=i, **proposal()) for i in (1, 2)]},
        {"approved": [2, 999]},
    ]
    proposals, approved = ref.analyze(client, "Приложение", [], [{}, {}])
    assert approved == {2} and len(proposals) == 2
    client.chat.side_effect = [{"items": [dict(index=8, **proposal())]}]
    with pytest.raises(ValueError, match="вне диапазона"):
        ref.analyze(client, "Приложение", [], [{}])


def test_thresholds_scope_and_reuse():
    rows = [
        dict(
            ticket_id=i,
            category_id=1,
            old_sub=None,
            old_issue=None,
            day=i % 3,
            proposal=proposal(),
            accepted=True,
        )
        for i in range(20)
    ]
    opts = RefinementRequest()
    assert not list(ref.plan_changes(rows[:-1], [], [], opts, 1))
    assert not list(ref.plan_changes(rows, [], [], opts, 0))
    assert not list(ref.plan_changes([dict(r, day=0) for r in rows], [], [], opts, 1))
    assert not list(
        ref.plan_changes(
            [dict(r, accepted=i < 15) for i, r in enumerate(rows)],
            [],
            [],
            RefinementRequest(min_subcategory=10),
            1,
        )
    )
    sub = dict(parent_id=1, id=7, name="авторизация")
    issue = dict(subcategory_id=7, id=10, name="Не приходит код")
    assert not list(ref.plan_changes(rows, [sub, sub], [], opts, 1))
    assert not list(ref.plan_changes(rows[:1], [dict(sub, parent_id=2)], [], opts, 1))
    assert (
        list(ref.plan_changes(rows[:1], [sub], [issue], opts, 0))[0]["issue_id"] == 10
    )
    assert not list(
        ref.plan_changes(
            [dict(rows[0], old_sub=7, old_issue=10)], [sub], [issue], opts, 0
        )
    )


@pytest.mark.skipif(
    os.getenv("REFINE_CHECK") != "yes", reason="Нужен изолированный PostgreSQL"
)
def test_postgresql_refine(monkeypatch, caplog):
    from uuid import UUID
    from time import monotonic

    caplog.set_level("INFO", logger=ref.__name__)
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from app.zammad_ai import router
    from app.zammad_ai.db import execute, q, init_schema
    from app.config.settings import settings
    from uuid import uuid4

    monkeypatch.setattr(settings.zammadai, "schema_name", "test_" + uuid4().hex)
    init_schema()
    init_schema()
    execute(f"""INSERT INTO {q("categories")}(name) VALUES ('Приложение');
      INSERT INTO {q("categories")}(name,parent_id) VALUES ('Общее',1);
      INSERT INTO {q("tickets")}(id,created_at,is_spam,is_duplicate)
      SELECT i,now()-i*interval '1 day',i=7,i=8 FROM generate_series(1,9) i;
      UPDATE {q("tickets")} SET title='Заявка на подключение ЛК через ЕСИА' WHERE id=9;
      INSERT INTO {q("classifications")}(ticket_id,category_id,subcategory_id,handled_by,category_source,problem)
      SELECT i,1,2,CASE WHEN i=5 THEN 'regex' ELSE 'llm' END,
         CASE WHEN i=6 THEN 'manual' ELSE 'ai' END,'Нет кода' FROM generate_series(1,9) i;""")
    client = Mock()
    client.chat.side_effect = lambda **kw: (
        {"approved": [1, 2]}
        if "approved" in kw["schema"]["properties"]
        else {"items": [dict(index=i, **proposal()) for i in (1, 2)]}
    )
    monkeypatch.setattr(ref, "OllamaClient", lambda *a, **kw: client)
    app = FastAPI()
    app.include_router(router.router)
    app.dependency_overrides[router.require_pipeline_access] = lambda: None
    options = dict(mode="history", min_subcategory=3, min_issue=2, batch_size=2)
    with TestClient(app) as http:

        def launch(**extra):
            resp = http.post("/taxonomy/refine", json={**options, **extra})
            assert resp.status_code == 202, resp.text
            return ref.status(resp.json()["id"])

        auto = launch(request_key=None)
        assert UUID(auto["request_key"]).version == 4
        assert auto["request_key"] == auto["options"]["request_key"]
        assert launch(request_key=auto["request_key"])["id"] == auto["id"]
        assert launch()["request_key"] != auto["request_key"]
        assert http.get("/taxonomy/history").json()[0]["request_key"]
        assert "пачка 1/2" in caplog.text
        assert "пачка 2/2" in caplog.text
        assert "прогресс 4/4 (100.00%)" in caplog.text
        assert "одобрено=2, отклонено=0" in caplog.text
        assert "Нет кода" not in caplog.text
        preview = launch(request_key="preview")
        assert preview["status"] == "done", preview
        assert preview["report"]["tickets"] == preview["total"] == 4
        assert launch(request_key="preview")["id"] == preview["id"]
        assert not execute(f"SELECT * FROM {q('issue_topics')}")
        assert preview["report"]["created_names"] == ["Авторизация"]
        # Закрытие окна после сохранения первой пачки, возобновление тем же ID.
        with monkeypatch.context() as m:
            m.setattr(ref, "window_open", lambda stop: True)
            m.setattr(router, "window_open", lambda stop: False)
            chat = client.chat.side_effect
            client.chat.side_effect = [
                {"items": []},
                ref.WindowClosed(),
            ]
            night = launch(request_key="airflow:nightly:test", stop_at="07:30")
            assert night["status"] == "window_paused" and night["processed"] == 2
            pending = "/taxonomy/history?nightly_pending=true&limit=1"
            assert http.get(pending).json()[0]["id"] == night["id"]
            path = f"/taxonomy/runs/{night['id']}/resume?recover_only=true"
            assert http.post(path).json()["status"] == "window_paused"
            m.setattr(router, "window_open", lambda stop: True)
            client.chat.side_effect = chat
            calls = client.chat.call_count
            http.post(path)
            assert ref.status(night["id"])["status"] == "done"
            assert client.chat.call_count == calls + 2
            assert http.get(pending).json() == []
        paused_id = ref.enqueue(RefinementRequest(**options))
        assert (
            http.post(f"/taxonomy/runs/{paused_id}/pause").json()["status"] == "paused"
        )
        http.post(f"/taxonomy/runs/{paused_id}/resume?recover_only=true")
        assert ref.status(paused_id)["status"] == "paused"
        http.post(f"/taxonomy/runs/{paused_id}/resume")
        assert ref.status(paused_id)["status"] == "done"
        # Имитируем потерю воркера после первой сохранённой пачки.
        interrupted = ref.enqueue(RefinementRequest(**options))
        execute(
            f"UPDATE {q('taxonomy_runs')} SET status='running' WHERE id=%s",
            (interrupted,),
        )
        assert ref._batch(
            interrupted,
            RefinementRequest(**options),
            client,
            1,
            batch_no=1,
            batches=2,
            started=monotonic(),
            initial=0,
        )
        assert ref.status(interrupted)["processed"] == 2
        client.chat.reset_mock()
        caplog.clear()
        http.post(f"/taxonomy/runs/{interrupted}/resume?recover_only=true")
        assert "пачка 2/2" in caplog.text and "пачка 1/2" not in caplog.text
        assert ref.status(interrupted)["processed"] == 4
        assert client.chat.call_count == 2
        apply_path = f"/taxonomy/runs/{preview['id']}/apply"
        calls = client.chat.call_count
        execute(
            f"UPDATE {q('classifications')} SET category_source='manual' WHERE ticket_id=1"
        )
        assert http.post(apply_path).status_code == 409
        assert not execute(f"SELECT * FROM {q('issue_topics')}")
        execute(
            f"UPDATE {q('classifications')} SET category_source='ai' WHERE ticket_id=1"
        )
        applied = http.post(apply_path)
        assert applied.status_code == 200, applied.text
        assert applied.json()["report"]["applied"] is True
        assert applied.json()["report"]["tickets"] == 4
        assert http.post(apply_path).json() == applied.json()
        history = http.get("/taxonomy/history").json()
        assert next(r for r in history if r["id"] == preview["id"])["applied"]
        assert client.chat.call_count == calls
        assert http.post(f"/taxonomy/runs/{preview['id']}/rollback").json() == {
            "restored": 4
        }
        assert http.post(apply_path).status_code == 409
        assert http.post("/taxonomy/runs/9999/apply").status_code == 404
        job = launch(dry_run=False)
        assert http.post(f"/taxonomy/runs/{job['id']}/apply").status_code == 409
        assert job["status"] == "done", job
        assert job["report"]["tickets"] == 4
        assert (
            len(
                execute(
                    f"SELECT * FROM {q('classifications')} WHERE issue_id IS NOT NULL"
                )
            )
            == 4
        )
        assert (
            execute(
                f"SELECT sum(tickets) AS n FROM {q('v_topic_metrics_weekly')} WHERE kind='BUG'"
            )[0]["n"]
            == 4
        )
        assert http.get("/insights/weekly").status_code == 200
        assert (
            len(
                execute(
                    f"SELECT * FROM {q('v_dashboard_tickets')} WHERE improvement_kind='BUG'"
                )
            )
            == 4
        )
        assert launch(dry_run=False)["report"]["tickets"] == 0
        path = f"/taxonomy/runs/{job['id']}/rollback"
        execute(
            f"UPDATE {q('classifications')} SET category_source='manual' WHERE ticket_id=1"
        )
        assert http.post(path).status_code == 409
        execute(
            f"UPDATE {q('classifications')} SET category_source='ai' WHERE ticket_id=1"
        )
        assert http.post(path).json() == {"restored": 4}
        assert not execute(
            f"SELECT * FROM {q('classifications')} WHERE issue_id IS NOT NULL"
        )

        # Старые отчёты не содержали ни контрольной суммы, ни параметра concurrency.
        execute(
            f"""UPDATE {q("taxonomy_runs")} SET report=report-'plan_digest'-'applied',
            options=options-'concurrency' WHERE id=%s""",
            (interrupted,),
        )
        calls = client.chat.call_count
        assert (
            http.post(f"/taxonomy/runs/{interrupted}/apply").json()["report"]["tickets"]
            == 4
        )
        assert client.chat.call_count == calls

        # Две категории с одинаковыми названиями предложений не смешиваются.
        execute(f"""INSERT INTO {q("categories")}(id,name) VALUES(50,'Регистрация');
            UPDATE {q("classifications")} SET category_id=50,subcategory_id=NULL
            WHERE ticket_id IN (3,4)""")
        parallel = launch(concurrency=2, min_days=2, min_subcategory=2)
        assert parallel["processed"] == parallel["total"] == 4
        assert parallel["report"]["changes"][0]["parent"] == 50
        assert parallel["report"]["tickets"] == 2


def test_parallel_categories_preserve_order(monkeypatch):
    from threading import Barrier
    from collections import Counter
    from unittest.mock import Mock

    barrier = Barrier(2, timeout=4)
    batches = Counter()
    finalized = Mock()

    def execute(sql, params):
        if "GROUP BY category_id" in sql:
            return [{"category_id": i, "done": 0, "total": 24} for i in (1, 2)]

    def batch(run, options, client, parent, **progress):
        batches[parent] += 1
        if batches[parent] <= 2:
            barrier.wait()
            return True
        return False

    monkeypatch.setattr(ref.settings.db, "maxconn", 5)
    monkeypatch.setattr(ref, "OllamaClient", Mock())
    monkeypatch.setattr(ref, "execute", execute)
    monkeypatch.setattr(ref, "status", lambda run: {"status": "running"})
    monkeypatch.setattr(ref, "_batch", batch)
    monkeypatch.setattr(ref, "_finalize", finalized)
    ref._run_one(3, RefinementRequest(concurrency=2))
    assert batches == {1: 3, 2: 3}
    finalized.assert_called_once_with(3)


def test_parallel_failure_does_not_finalize(monkeypatch):
    def execute(sql, params):
        if "GROUP BY category_id" in sql:
            return [{"category_id": i, "done": 0, "total": 24} for i in (1, 2)]

    monkeypatch.setattr(ref, "execute", execute)
    monkeypatch.setattr(ref, "OllamaClient", Mock())
    monkeypatch.setattr(ref, "status", lambda run: {"status": "running"})
    monkeypatch.setattr(ref, "_batch", Mock(side_effect=RuntimeError("llm failed")))
    finish = Mock()
    monkeypatch.setattr(ref, "_finalize", finish)
    with pytest.raises(RuntimeError, match="llm failed"):
        ref._run_one(4, RefinementRequest(concurrency=1))
    finish.assert_not_called()
    assert ref._batch.call_count == 1


def test_refinement_stage_logs_without_ticket_text(caplog):
    caplog.set_level("INFO", logger=ref.__name__)
    client = Mock()
    client.chat.side_effect = [
        {"items": [dict(index=1, **proposal())]},
        {"approved": [1]},
    ]
    records = [{"text": "Приватный текст"}]
    ref.analyze(client, "Категория", [], records, label="Запуск #10")
    assert "Запуск #10 | LLM 1/2 — анализ: начало" in caplog.text
    assert "LLM 2/2 — проверка предложений (1): завершено" in caplog.text
    client.chat.side_effect = RuntimeError("Приватный текст")
    with pytest.raises(RuntimeError):
        ref.analyze(client, "Категория", [], records, label="Запуск #11")
    assert "Запуск #11 | LLM 1/2 — анализ: ошибка RuntimeError" in caplog.text
    assert "Приватный текст" not in caplog.text


def test_failed_run_saves_safe_ollama_diagnostics(monkeypatch, caplog):
    from unittest.mock import MagicMock, call

    from app.db import repository
    from app.ollama import client as ollama

    repo = MagicMock()
    cursor = (
        repo.get_raw_connection.return_value.cursor.return_value.__enter__.return_value
    )
    cursor.fetchone.return_value = {"acquired": True}
    monkeypatch.setattr(repository, "get_repository", lambda: repo)
    execute = Mock(side_effect=[[{"id": 1, "options": {}}], None])
    monkeypatch.setattr(ref, "execute", execute)
    sleep = Mock()
    monkeypatch.setattr(ollama.time, "sleep", sleep)
    monkeypatch.setattr(ollama.httpx, "Client", Mock())
    client = ollama.OllamaClient()
    monkeypatch.setattr(client, "_wait_turn", Mock())
    client.client.post.return_value.json.return_value = {
        "message": {"content": '{"items":["Приватный текст'},
        "done_reason": "length",
    }

    def broken_batch(run, options):
        ref.analyze(client, "Категория", [], [], label="категория 2 | пачка 3/5")

    monkeypatch.setattr(ref, "_run_one", broken_batch)
    ref.work(1)
    sql, (error, run) = execute.call_args.args
    assert "status='failed'" in sql and run == 1
    assert "категория 2 | пачка 3/5 | LLM 1/2" in error
    assert "3/3, ответ модели — JSONDecodeError" in error
    assert "done_reason=length" in error
    assert "Приватный текст" not in error + caplog.text
    assert sleep.call_args_list == [call(10), call(20)]


@pytest.mark.parametrize("review", [False, True])
def test_split_model_json_error_preserves_ticket_indices(review):
    import json

    client = Mock()
    one = {"items": [dict(index=1, **proposal())]}
    client.chat.side_effect = ([one] if review else []) + [
        ref.OllamaModelJSONError("JSONDecodeError"),
        one,
        {"approved": []},
        ref.OllamaModelJSONError("JSONDecodeError"),
        {"items": []},
        one,
        {"approved": [1]},
    ]
    records = [{"index": i, "text": str(i)} for i in range(1, 4)]
    proposals, approved = ref.analyze(client, "Категория", [], records)
    assert proposals == {1: proposal(), 3: proposal()}
    assert approved == {3}
    request = json.loads(client.chat.call_args_list[-2].kwargs["user"])
    assert request["tickets"] == [{"index": 1, "text": "3"}]
    assert records[-1]["index"] == 3


def test_no_split_on_transport_error_or_single_ticket():
    for error, size in [
        (ref.OllamaChatError("HTTP 503"), 3),
        (ref.OllamaModelJSONError("JSONDecodeError"), 1),
    ]:
        client = Mock()
        client.chat.side_effect = error
        with pytest.raises(RuntimeError, match=str(error)):
            ref.analyze(client, "Категория", [], [{}] * size)
        assert client.chat.call_count == 1


@pytest.mark.parametrize("extra", [{"days": 5}, {"limit": 100}, {"topic_limit": 0}])
def test_topics_requires_whole_subcategories(extra):
    with pytest.raises(ValueError):
        RefinementRequest(mode="topics", **extra)


@pytest.mark.skipif(
    os.getenv("REFINE_CHECK") != "yes", reason="Нужен изолированный PostgreSQL"
)
def test_postgresql_topics(monkeypatch):
    import json
    from uuid import uuid4

    from app.config.settings import settings
    from app.zammad_ai.db import execute, q, init_schema

    monkeypatch.setattr(settings.zammadai, "schema_name", "test_" + uuid4().hex)
    init_schema()
    execute(f"""INSERT INTO {q("categories")}(name) VALUES ('Результаты');
        INSERT INTO {q("categories")}(name,parent_id,updated_at) VALUES
            ('Мелкая',1,NULL),('Готовые результаты',1,NULL),
            ('Давняя',1,now()-interval '15 days'),('Ещё старше',1,now()-interval '30 days');
        INSERT INTO {q("tickets")}(id,created_at)
            SELECT i,now()-i*interval '1 day' FROM generate_series(1,15) i;
        INSERT INTO {q("classifications")}(ticket_id,category_id,subcategory_id,problem)
            SELECT i,1,CASE WHEN i<3 THEN 2 WHEN i<9 THEN 3 WHEN i<15 THEN 4 ELSE 5 END,
                   CASE WHEN i<7 THEN 'Когда?' ELSE 'Нет в ЛК' END FROM generate_series(1,15) i;""")
    init_schema()
    client = Mock()
    seen = []

    def chat(**kw):
        if "approved" in kw["schema"]["properties"]:
            return {"approved": [1, 2]}
        records = json.loads(kw["user"])["tickets"]
        assert len({r["current"] for r in records}) == 1
        seen.append(records[0]["current"])
        return {
            "items": [
                dict(
                    proposal(),
                    index=r["index"],
                    subcategory="Запрос сроков готовности"
                    if r["text"] == "Когда?"
                    else "Не видны результаты в ЛК",
                )
                for r in records
            ]
        }

    client.chat.side_effect = chat
    monkeypatch.setattr(ref, "OllamaClient", lambda *a, **kw: client)
    opts = RefinementRequest(
        mode="topics",
        batch_size=2,
        min_days=1,
        min_subcategory=2,
        min_issue=2,
        weekly_limit=1,
    )
    run = ref.enqueue(opts)
    assert ref.status(run)["topics"][0]["id"] == 3
    reserved = ref.enqueue(opts)
    assert ref.status(reserved)["topics"][0]["id"] == 2
    ref._run_one(run, opts)
    assert seen == ["Готовые результаты"] * 3
    report = ref.status(run)["report"]
    assert report["renames"][0]["name"] == "Запрос сроков готовности"
    assert report["created_subcategories"] == 1
    assert report["checked_at"] is None
    assert (
        execute(f"SELECT updated_at FROM {q('categories')} WHERE id=3")[0]["updated_at"]
        is None
    )
    calls = client.chat.call_count
    applied = ref.apply_preview(run)
    assert client.chat.call_count == calls
    assert applied["report"]["checked_at"]
    assert (
        execute(f"SELECT name FROM {q('categories')} WHERE id=3")[0]["name"]
        == "Запрос сроков готовности"
    )
    assert (
        execute(
            f"SELECT count(*) AS n FROM {q('classifications')} WHERE subcategory_id=3"
        )[0]["n"]
        == 4
    )
    assert execute(f"SELECT updated_at FROM {q('categories')} WHERE id=6")[0][
        "updated_at"
    ]
    next_opts = opts.model_copy(update={"topic_limit": 5, "dry_run": False})
    second = ref.enqueue(next_opts)
    assert [t["id"] for t in ref.status(second)["topics"]] == [5, 4]
    client.chat.side_effect = lambda **kw: {"items": []}
    ref._run_one(second, next_opts)
    assert ref.status(second)["report"]["checked_at"]
    assert ref.status(ref.enqueue(opts))["total"] == 0
    assert ref.rollback(run)["restored"] == 6
    execute(
        f"""UPDATE {q("classifications")} SET category_source='manual' WHERE ticket_id=8"""
    )
    protected = ref.enqueue(opts)
    assert ref.status(protected)["topics"][0]["name"] == "Готовые результаты"
    client.chat.side_effect = chat
    ref._run_one(protected, opts)
    preview = ref.status(protected)
    assert preview["total"] == 5
    assert preview["report"]["renames"] == []
    assert preview["report"]["tickets"] == 4
    execute(f"UPDATE {q('categories')} SET updated_at=now() WHERE id=3")
    with pytest.raises(ref.HTTPException) as error:
        ref.apply_preview(protected)
    assert error.value.status_code == 409


@pytest.mark.parametrize(
    "bad,reason",
    [
        ([{"items": [dict(index=2, **proposal())] * 2}], "повторный index=2"),
        ([{"items": [dict(index=16, **proposal())]}], "вне диапазона"),
        ([{"items": [{"index": 0, "secret": "Приватный текст"}]}], "схема Suggestions"),
        (
            [{"items": [dict(index=1, **proposal())]}, {"approved": None}],
            "схема Review",
        ),
    ],
)
def test_invalid_reply_splits_fifteen_tickets(bad, reason, caplog):
    import json

    client = Mock()
    client.chat.side_effect = bad + [
        {"items": [dict(index=7, **proposal())]},
        {"approved": [7]},
        {"items": [dict(index=1, **proposal())]},
        {"approved": [1]},
    ]
    records = [{"index": i} for i in range(1, 16)]
    proposals, votes = ref.analyze(client, "Категория", [], records, rethink=True)
    assert set(proposals) == votes == {7, 8}
    for call, size in zip(client.chat.call_args_list[-4::2], (7, 8), strict=True):
        assert json.loads(call.kwargs["user"])["tickets"] == records[:size]
    assert reason in caplog.text and "Приватный текст" not in caplog.text


def test_unrelated_value_error_does_not_split():
    client = Mock()
    client.chat.side_effect = ValueError("internal")
    with pytest.raises(ValueError, match="internal"):
        ref.analyze(client, "Категория", [], [{}, {}])
    assert client.chat.call_count == 1


def test_night_window_boundaries():
    from datetime import datetime, timezone
    from app.ollama.window import window_open

    for hour, minute, expected in [
        (21, 59, False),
        (22, 0, True),
        (4, 29, True),
        (4, 30, False),
    ]:
        now = datetime(2026, 12, 1, hour, minute, tzinfo=timezone.utc)
        assert window_open("07:30", now) is expected
        assert window_open(None, now)
    for invalid in ("00:30", "01:00", "24:00", "07:60"):
        with pytest.raises(ValueError):
            RefinementRequest(stop_at=invalid)


def test_window_checked_after_wait_and_before_retry(monkeypatch):
    from app.ollama import client as ollama

    monkeypatch.setattr(ollama.httpx, "Client", Mock())
    monkeypatch.setattr(ollama.time, "sleep", Mock())
    client = ollama.OllamaClient()
    client.stop_at = "07:30"
    client._wait_turn = Mock()
    client.client.post.side_effect = TimeoutError
    monkeypatch.setattr(
        ollama, "window_open", Mock(side_effect=[True, False, True, True, False])
    )
    with pytest.raises(ollama.WindowClosed):
        client.chat("", "")
    client.client.post.assert_not_called()
    with pytest.raises(ollama.WindowClosed):
        client.chat("", "")
    assert client.client.post.call_count == 1


@pytest.mark.skipif(
    os.getenv("REFINE_CHECK") != "yes", reason="Нужен изолированный PostgreSQL"
)
def test_dashboard_platform_and_exclusions(monkeypatch):
    from uuid import uuid4
    from app.config.settings import settings
    from app.zammad_ai.db import execute, q, init_schema, set_meta

    monkeypatch.setattr(settings.zammadai, "schema_name", "test_" + uuid4().hex)
    init_schema()
    execute(f"""INSERT INTO {q("tickets")}(id,app_version,is_spam,is_tech,is_duplicate)
        VALUES (1,'2.44.0 (ANDROID)',false,false,false),
               (2,'1.2 ios',false,false,false),
               (3,NULL,true,false,false),
               (4,'3.15 (Web)',false,true,false),
               (5,'unknown',false,false,true),
               (6,'(ios)',true,false,true),
               (7,NULL,false,false,false)""")
    init_schema()
    sql = f"SELECT ticket_id,platform,app_version,ticket_scope,is_excluded FROM {q('v_dashboard_tickets')} ORDER BY ticket_id"
    regular = execute(sql)
    assert [r["ticket_id"] for r in regular] == [1, 2, 7]
    assert [r["platform"] for r in regular] == ["Android", "iOS", "Не определена"]
    assert [r["app_version"] for r in regular] == ["2.44.0", "1.2", None]
    all_rows = execute(sql.replace("v_dashboard_tickets", "v_dashboard_tickets_all"))
    assert [r["ticket_scope"] for r in all_rows] == [
        "Основные",
        "Основные",
        "Спам",
        "Технические",
        "Дубликаты",
        "Спам",
        "Основные",
    ]
    assert all_rows[3]["platform"] == "Web"
    assert [r for r in all_rows if not r["is_excluded"]] == regular
    set_meta("dashboard_include_excluded", "true")
    init_schema()
    assert execute(sql) == all_rows
    set_meta("dashboard_include_excluded", "false")
    assert execute(sql) == regular
