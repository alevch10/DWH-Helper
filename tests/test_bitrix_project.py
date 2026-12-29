import sqlite3
from unittest.mock import Mock
from app.config.settings import BitrixSettings, settings
from app.bitrix import tickets, kb


def test_ticket_flow(monkeypatch):
    monkeypatch.setattr("app.bitrix.feedback.send", Mock())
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
    monkeypatch.setattr("app.bitrix.feedback.send", Mock())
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


def test_survey_poll(monkeypatch, tmp_path):
    from app.bitrix import polling, feedback
    from contextlib import closing

    monkeypatch.chdir(tmp_path)
    cfg = BitrixSettings(
        operator_id=55,
        recipient_id="3228",
        bot_id="7",
        bot_token="test",
        tickets_enabled=True,
    )
    monkeypatch.setattr(settings, "bitrix", cfg)
    sent = Mock()
    monkeypatch.setattr(feedback, "send", sent)
    user = dict(id=22, bot=False, firstName="Анна", secondName="Ивановна")
    data = dict(bot=dict(id=7), chat=dict(type="private", dialogId="22"), user=user)
    join = dict(type="ONIMBOTV2JOINCHAT", data=data)

    def message(i, text):
        return dict(
            type="ONIMBOTV2MESSAGEADD",
            data=dict(**data, message=dict(id=i, authorId=22, text=text)),
        )

    batches = [
        [join, join],
        [message(1, "Вопрос")],
        [message(2, "Да")],
        [message(3, "5 Спасибо")],
        [message(3, "5 Спасибо")],
    ]

    def fetch(*a, **kw):
        return dict(events=batches.pop(0), nextOffset=kw["offset"] + 1)

    monkeypatch.setattr(polling, "call", fetch)
    api = Mock(return_value={"task": {"id": 11800}})
    monkeypatch.setattr(tickets, "call", api)
    monkeypatch.setattr(tickets, "stages", lambda: {"Создано": 1, "Закрыто": 3})
    monkeypatch.setattr(tickets, "task_info", lambda tid: dict(stageId=3, status=2))
    monkeypatch.setattr(tickets, "messages", lambda *a: [])
    for _ in range(5):
        polling.poll(manual=True)
    assert api.call_count == 1
    texts = [c.args[0] for c in sent.call_args_list]
    assert "Здравствуйте, Анна Ивановна" in texts[0]
    assert "Анна Ивановна, ваш вопрос принят" in texts[1] and "№11800" in texts[1]
    assert "решён" in texts[2]
    assert "5/5" in texts[4] and "Спасибо" in texts[4]
    assert sent.call_args_list[4].args[1] == "3228"
    assert len(texts) == 6
    with closing(polling.state()) as db:
        assert db.execute("SELECT count(*) FROM links").fetchone()[0] == 0
        assert (
            db.execute("SELECT count(*) FROM surveys WHERE closed=1").fetchone()[0] == 0
        )


def test_survey_formats(monkeypatch):
    from app.bitrix import feedback

    send = Mock()
    monkeypatch.setattr(feedback, "send", send)
    monkeypatch.setattr(settings, "bitrix", BitrixSettings(recipient_id="3228"))
    db = sqlite3.connect(":memory:")
    tickets.setup(db)
    key = (7, 351, 22)
    assert feedback.name({"firstName": "Анна"}) == "Анна"
    for raw in ("Нет 2 Не помогло", "4", "Да, 5"):
        feedback.close(db, key, 99)
        assert feedback.handle(db, key, raw, {}) is None
        assert send.call_args_list[-2].args[1] == "3228"
    assert feedback.handle(db, key, "/comment Спасибо", {}) is None
    assert "Спасибо" in send.call_args_list[-2].args[0]
    feedback.close(db, key, 99)
    assert feedback.handle(db, key, "6", {}) is None
    assert feedback.handle(db, key, "/new Другой вопрос", {}) == "Другой вопрос"
