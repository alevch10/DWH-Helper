from unittest.mock import Mock
import sqlite3
import pytest

from app.bitrix import kb, tickets, robot, polling
from app.config.settings import settings, BitrixSettings


@pytest.fixture
def cfg(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    conf = BitrixSettings(kb_site_id=28, ai_enabled=True, ai_pages="308", bot_id="7")
    monkeypatch.setattr(settings, "bitrix", conf)
    return conf


def test_index(cfg, monkeypatch):
    page = dict(id=308, title="Запись", active="Y")
    monkeypatch.setattr(kb, "pages", lambda site: [page, dict(page, id=305)])
    monkeypatch.setattr(kb, "chunks", lambda p: ["Запись\nОткройте расписание."])
    monkeypatch.setattr(kb, "embed", lambda text: [1, 0])
    assert kb.sync() == dict(pages=1, chunks=1, embedded=1)
    assert kb.sync()["embedded"] == 0
    assert kb.search("Вопрос")[0]["score"] == 1
    monkeypatch.setattr(
        robot,
        "infer",
        lambda *a: robot.Decision(
            page=308, action="ANSWER", text="Откройте расписание."
        ),
    )
    assert robot.decide("Вопрос", live=True)["action"] == "ANSWER"
    cfg.ai_pages = ""
    assert robot.decide("Вопрос", live=True)["action"] == "ESCALATE"
    monkeypatch.setattr(
        robot,
        "infer",
        lambda *a: robot.Decision(page=308, action="ANSWER", text="Другой ответ"),
    )
    assert robot.decide("Вопрос")["action"] == "ESCALATE"
    monkeypatch.setattr(kb, "chunks", lambda p: ["Изменено"])
    assert not kb.search("Вопрос")
    page["active"] = "N"
    assert not kb.search("Вопрос")


@pytest.mark.parametrize(
    "action,stage", [("CLARIFY", 3), ("ESCALATE", 4), ("ANSWER", 5)]
)
def test_workflow(cfg, monkeypatch, action, stage):
    db = sqlite3.connect(":memory:")
    robot.enqueue(db, 10, 1)
    board = {
        "Создано": 1,
        "Обработка роботом": 2,
        "Ожидание ответа": 3,
        "Передано оператору": 4,
        "Закрыто": 5,
    }
    task = dict(stageId=1, status=2)
    monkeypatch.setattr(tickets, "stages", lambda: board)
    monkeypatch.setattr(tickets, "task_info", lambda tid: task)
    monkeypatch.setattr(tickets, "messages", lambda *a: [])
    monkeypatch.setattr(tickets, "post", Mock())
    sent = Mock()
    monkeypatch.setattr(polling, "send", sent)

    def call(m, **kw):
        if m == "tasks.task.get":
            return {"task": {"description": "Вопрос"}}
        if m == "tasks.task.complete":
            task["status"] = 5
            return True
        task["stageId"] = kw["fields"]["STAGE_ID"]
        return {"task": task}

    monkeypatch.setattr(polling, "call", call)
    monkeypatch.setattr(
        robot, "decide", lambda *a, **kw: dict(action=action, text="Тест", page=308)
    )
    robot.process(db, 10, 1, 99)
    assert task["stageId"] == stage
    assert (task["status"] == 5) == (action == "ANSWER")
    sent.assert_called_once_with("Тест", 99)
