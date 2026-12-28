from unittest.mock import Mock

from fastapi.testclient import TestClient

from app.bitrix.router import example
from app.config.settings import BitrixSettings, settings
from app.main import app
from app.auth.deps import get_current_user
from app.auth.schemas import User


def test_bot(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setitem(
        app.dependency_overrides,
        get_current_user,
        lambda: User(login="test", access="write"),
    )
    send = Mock(side_effect=[TimeoutError, None])
    monkeypatch.setattr("app.bitrix.relay.send", send)
    client = TestClient(app)
    path = "/bitrix/events"
    schema = app.openapi()["paths"][path]["post"]
    assert "application/x-www-form-urlencoded" in schema["requestBody"]["content"]
    monkeypatch.setattr(settings, "bitrix", BitrixSettings())
    assert client.post(path, data=example).status_code == 503
    cfg = BitrixSettings(
        bot_webhook_url="https://portal.example/rest/1/test/",
        event_token="test",
        bot_id="123",
        recipient_id="88",
        client_id="abc",
    )
    monkeypatch.setattr(settings, "bitrix", cfg)
    assert client.post(path, data=example).status_code == 403
    form = {**example, "auth[application_token]": "test"}
    assert (
        client.post(path, data={**form, "data[USER][IS_EXTRANET]": "Y"}).status_code
        == 204
    )
    assert client.post(path, data=form).status_code == 502
    for _ in range(2):
        assert client.post(path, data=form).status_code == 200
    assert send.call_count == 2
    assert send.call_args.args[1]["DIALOG_ID"] == "88"


def test_write_required(monkeypatch):
    client = TestClient(app)
    routes = [
        (method, path)
        for path, ops in app.openapi()["paths"].items()
        if path.startswith("/bitrix/")
        for method in ops
    ]
    assert len(routes) >= 6
    for method, path in routes:
        assert app.openapi()["paths"][path][method]["security"]
        assert client.request(method, path).status_code in (401, 403)
    monkeypatch.setitem(
        app.dependency_overrides,
        get_current_user,
        lambda: User(login="test", access="read"),
    )
    for method, path in routes:
        assert client.request(method, path).status_code == 403


def test_poll(monkeypatch, tmp_path):
    from app.bitrix import polling

    monkeypatch.chdir(tmp_path)
    monkeypatch.setitem(
        app.dependency_overrides,
        get_current_user,
        lambda: User(login="test", access="write"),
    )
    monkeypatch.setattr(
        settings,
        "bitrix",
        BitrixSettings(bot_id="7", recipient_id="88", bot_token="test"),
    )
    client = TestClient(app)
    event = dict(
        type="ONIMBOTV2MESSAGEADD",
        data=dict(
            bot=dict(id=7),
            message=dict(id=5, authorId=9, text="Привет"),
            user=dict(id=9, bot=False),
            chat=dict(type="private", dialogId="9"),
        ),
    )
    calls = []

    def api(method, **kw):
        calls.append(method)
        if method == "imbot.v2.Event.get":
            assert polling.poll() is None
            assert kw["offset"] in (0, 123)
            return dict(events=[event], nextOffset=123)
        if method == "imbot.v2.Bot.register":
            assert kw["fields"]["eventMode"] == "fetch"
            return {"bot": {"id": 7}}
        if method == "method.get":
            return {"isAvailable": True}
        assert kw["dialogId"] == "88"
        return {"id": 14}

    monkeypatch.setattr(polling, "call", api)
    assert client.post(
        "/bitrix/register", json={"name": "Test", "code": "test"}
    ).json() == {"botId": 7}
    assert all(client.get("/bitrix/check").json().values())
    assert client.post("/bitrix/send", json={"text": "test"}).json() == {
        "messageId": 14
    }
    assert client.post("/bitrix/poll").json()["forwarded"] == 1
    assert polling.poll() is None
    assert client.post("/bitrix/poll").json()["forwarded"] == 0
    assert client.get("/bitrix/status").json()["offset"] == 123
    assert calls.count("imbot.v2.Chat.Message.send") == 2
    assert calls.count("imbot.v2.Event.get") == 2


def test_bitrix_http_error(monkeypatch, caplog):
    import io
    import urllib.error
    import pytest
    from fastapi import HTTPException
    from app.bitrix import polling

    monkeypatch.setattr(
        settings,
        "bitrix",
        BitrixSettings(bot_webhook_url="https://portal.example/rest/1/private-key/"),
    )
    opener = Mock()
    monkeypatch.setattr(polling.urllib.request, "build_opener", lambda *_: opener)
    for status, body, code in [
        (
            400,
            b'{"error":"BOT_NOT_FOUND","error_description":"private-key"}',
            "BOT_NOT_FOUND",
        ),
        (403, b"<html>private-key</html>", "UNKNOWN"),
        (200, b'{"error":"ACCESS_DENIED"}', "ACCESS_DENIED"),
    ]:
        response = urllib.error.HTTPError(
            "https://portal.example/private-key", status, "error", {}, io.BytesIO(body)
        )
        if status == 200:
            opener.open.side_effect = None
            opener.open.return_value = response
        else:
            opener.open.side_effect = response
        with pytest.raises(HTTPException) as exc:
            polling.call("imbot.v2.Event.get")
        assert exc.value.detail == dict(
            method="imbot.v2.Event.get", upstream_status=status, error=code
        )
        assert "private-key" not in caplog.text
