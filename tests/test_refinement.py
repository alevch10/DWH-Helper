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
    with pytest.raises(ValueError):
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
def test_postgresql_refine(monkeypatch):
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

        preview = launch(request_key="preview")
        assert preview["status"] == "done", preview
        assert preview["report"]["tickets"] == preview["total"] == 4
        assert launch(request_key="preview")["id"] == preview["id"]
        assert not execute(f"SELECT * FROM {q('issue_topics')}")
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
        assert ref._batch(interrupted, RefinementRequest(**options), client, 1)
        assert ref.status(interrupted)["processed"] == 2
        client.chat.reset_mock()
        http.post(f"/taxonomy/runs/{interrupted}/resume?recover_only=true")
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
            return [{"category_id": 1}, {"category_id": 2}]

    def batch(run, options, client, parent):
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
            return [{"category_id": 1}, {"category_id": 2}]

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
