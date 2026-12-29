import sqlite3
from unittest.mock import Mock
from app.config.settings import BitrixSettings, settings
from app.bitrix import tickets, kb


def test_ticket_flow(monkeypatch):
    db = sqlite3.connect(":memory:")
    monkeypatch.setattr(settings, "bitrix", BitrixSettings(operator_id=55))
    task = dict(groupId=351, stageId=1, status=2, chatId=7, responsibleId=55)
    history = []
    posted = []

    def api(method, **args):
        if method == "task.stages.get":
            return [
                dict(TITLE=x, ID=i + 1)
                for i, x in enumerate(["Создано", "В работе", "Закрыто"])
            ]
        if method == "tasks.task.add":
            assert args["fields"]["GROUP_ID"] == 351
            return {"task": {"id": 99}}
        if method == "tasks.task.get":
            return {"task": task}
        if method == "im.dialog.messages.get":
            return {"messages": history}
        if method == "im.message.add":
            posted.append(args["MESSAGE"])
            return 12
        raise AssertionError(method)

    send = Mock()
    monkeypatch.setattr(tickets, "call", api)
    monkeypatch.setattr(tickets, "send", send)
    tickets.receive(db, 7, 22, 1, "question")
    tickets.receive(db, 7, 22, 2, "details")
    assert posted == ["[DWH] details"]
    history.append(dict(id=1, author_id=55, text="internal"))
    tickets.scan(db, 7)
    send.assert_not_called()
    task["stageId"] = 2
    for i, text in enumerate(
        ["/help", "[DWH] details", "answer", "/find-doctor Test"], 2
    ):
        history.append(dict(id=i, author_id=55, text=text))
    tickets.scan(db, 7)
    tickets.scan(db, 7)
    send.assert_called_once_with("answer", 22)
    assert len(posted) == 3
    task["stageId"] = 3
    tickets.scan(db, 7)
    assert db.execute("select count(*) from links").fetchone()[0] == 0


def test_pages(monkeypatch):
    api = Mock(
        side_effect=[
            [
                dict(ID="1", SITE_ID="12", TITLE="Мобильное приложение", ACTIVE="Y"),
                dict(ID="2", SITE_ID="12", TITLE="Онлайн-запись", ACTIVE="Y"),
            ],
            [],
            [dict(content="<p>Проверка</p>")],
        ]
    )
    monkeypatch.setattr(kb, "call", api)
    a, b = kb.pages(12)
    assert list(kb.chunks(a)) == []
    assert list(kb.chunks(b)) == ["Онлайн-запись\nПроверка"]


def test_wrong_site(monkeypatch):
    import pytest
    from fastapi import HTTPException

    monkeypatch.setattr(
        kb, "call", Mock(return_value=[{"ID": "1", "SITE_ID": "11", "TITLE": "other"}])
    )
    with pytest.raises(HTTPException) as exc:
        kb.pages(28)
    assert exc.value.status_code == 502


def test_legacy_creation(monkeypatch):
    db = sqlite3.connect(":memory:")
    cfg = BitrixSettings(operator_id=3228, legacy_task_add=True)
    monkeypatch.setattr(settings, "bitrix", cfg)
    api = Mock(side_effect=[{"4144": {"ID": "4144", "TITLE": "Создано"}}, 11800])
    monkeypatch.setattr(tickets, "call", api)
    tickets.receive(db, 4048, 22, 10, "test")
    assert api.call_args.args == ("task.item.add",)
    fields = api.call_args.kwargs["fields"]
    assert (fields["GROUP_ID"], fields["STAGE_ID"]) == (351, 4144)
    assert db.execute("SELECT employee,task FROM links").fetchone() == (22, 11800)
