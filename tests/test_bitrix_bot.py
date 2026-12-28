from unittest.mock import Mock

from fastapi.testclient import TestClient

from app.bitrix.router import example
from app.config.settings import BitrixSettings, settings
from app.main import app


def test_bot(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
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
