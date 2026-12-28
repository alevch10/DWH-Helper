import hmac
import json
from pathlib import Path
import re
import sqlite3


import urllib.request
from contextlib import closing


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def send(url, payload):
    request = urllib.request.Request(
        url, json.dumps(payload).encode(), {"Content-Type": "application/json"}
    )
    with urllib.request.build_opener(NoRedirect).open(request, timeout=6) as response:
        result = json.load(response)
    if not str(result.get("result", "")).isdigit() or int(result["result"]) <= 0:
        raise ValueError("REST rejected message")


def relay(form, cfg, db=Path("data/bitrix_bot.db")):
    hook = cfg.bot_webhook_url.rstrip("/")
    token = cfg.event_token
    bot = cfg.bot_id
    target = cfg.recipient_id
    errors = []
    if not re.fullmatch(r"https://[\w.-]+(:\d+)?/rest/\d+/[\w-]+", hook):
        errors.append("BITRIX_BOT_WEBHOOK_URL: missing or invalid URL")
    if not token.strip():
        errors.append("BITRIX_EVENT_TOKEN: missing or empty")
    for name, value in (("BITRIX_BOT_ID", bot), ("BITRIX_RECIPIENT_ID", target)):
        if not re.fullmatch("[1-9][0-9]*", value):
            errors.append(
                f"{name}: expected positive integer without leading zeros or spaces"
            )
    if bot and bot == target:
        errors.append("BITRIX_BOT_ID and BITRIX_RECIPIENT_ID must differ")
    if errors:
        return 503, "; ".join(errors)
    if not hmac.compare_digest(
        form.get("auth[application_token]", "").encode(), token.encode()
    ):
        return 403, "invalid_token"
    if form.get("event", "").upper() != "ONIMBOTMESSAGEADD":
        return 204, "other_event"

    def field(key):
        return form.get(f"data[PARAMS][{key}]", "")

    if form.get(f"data[BOT][{bot}][BOT_ID]") != bot:
        return 403, "wrong_bot"
    sender = field("FROM_USER_ID")
    mid = field("MESSAGE_ID")
    message = field("MESSAGE").strip()
    if (
        field("MESSAGE_TYPE") != "P"
        or field("CHAT_TYPE") not in ("", "P")
        or field("DIALOG_ID") != sender
        or sender == bot
        or not message
        or form.get("data[USER][IS_BOT]") != "N"
        or form.get("data[USER][IS_EXTRANET]") != "N"
    ):
        return 204, "not_internal_private_text"
    if not all(re.fullmatch("[1-9][0-9]*", x) for x in (sender, mid)):
        return 400, "invalid_ids"
    clean = message.replace("[", "［").replace("]", "］")
    payload = dict(
        BOT_ID=bot,
        DIALOG_ID=target,
        URL_PREVIEW="N",
        MESSAGE=f"Обращение №{mid} от [USER={sender}]сотрудника ID {sender}[/USER]\n{clean}",
    )
    if cfg.client_id:
        payload["CLIENT_ID"] = cfg.client_id
    # Serialize the duplicate check and delivery for a single small installation.
    db.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(db, timeout=8)) as conn, conn:
        conn.execute("CREATE TABLE IF NOT EXISTS sent (id TEXT PRIMARY KEY)")

        conn.execute("BEGIN IMMEDIATE")
        if conn.execute(
            "INSERT OR IGNORE INTO sent VALUES (?)", (bot + ":" + mid,)
        ).rowcount:
            send(hook + "/imbot.message.add.json", payload)
            return 200, "forwarded"
    return 200, "duplicate"
