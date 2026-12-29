"""Single-host Bitrix v2 consumer. All workers share the data volume."""

import fcntl
import json
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from contextlib import closing
from pathlib import Path

from fastapi import HTTPException

from app.bitrix.relay import NoRedirect
from app.config.logger import get_logger
from app.config.settings import settings

logger = get_logger(__name__)
DATA = Path("data")
INTERVAL = 10


def call(method, **body):
    url = settings.bitrix.bot_webhook_url
    if method.startswith(("task.", "tasks.", "landing.", "im.")):
        url = settings.bitrix.work_webhook_url or url
    url = url.rstrip("/")
    if not re.fullmatch(r"https://[\w.-]+(:\d+)?/rest/\d+/[\w-]+", url):
        raise HTTPException(503, "Check BITRIX_BOT_WEBHOOK_URL")
    req = urllib.request.Request(
        url + "/" + method + ".json",
        json.dumps(body).encode(),
        {"Content-Type": "application/json"},
    )
    try:
        try:
            response = urllib.request.build_opener(NoRedirect).open(req, timeout=7)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            status = response.getcode()
            try:
                data = json.loads(
                    response.read(65536) if status >= 300 else response.read()
                )
            except (ValueError, UnicodeError):
                data = {}
    except Exception as exc:
        logger.warning("Bitrix %s failed: %s", method, type(exc).__name__)
        raise HTTPException(502, f"Bitrix error: {method}") from None

    if isinstance(data, dict):
        if status == 200 and "result" in data and not data.get("error"):
            return data["result"]
        code = str(data.get("error", ""))
    else:
        code = ""
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", code) or code in (
        settings.bitrix.bot_token,
        url.split("/")[-1],
        settings.bitrix.event_token,
        settings.bitrix.client_id,
    ):
        code = "UNKNOWN"
    logger.warning("Bitrix %s failed: HTTP %s error=%s", method, status, code)
    raise HTTPException(
        502, {"method": method, "upstream_status": status, "error": code}
    )


def token():
    value = settings.bitrix.bot_token
    if not value.strip():
        raise HTTPException(503, "Set BITRIX_BOT_TOKEN")
    return value


def credentials():
    bot = settings.bitrix.bot_id
    if not re.fullmatch("[1-9][0-9]*", bot):
        raise HTTPException(503, "Check BITRIX_BOT_ID")
    return dict(botId=int(bot), botToken=token())


def target():
    cfg = settings.bitrix
    if (
        not re.fullmatch("[1-9][0-9]*", cfg.recipient_id)
        or cfg.recipient_id == cfg.bot_id
    ):
        raise HTTPException(503, "Check BITRIX_RECIPIENT_ID")
    return cfg.recipient_id


def send(text, recipient=None):
    res = call(
        "imbot.v2.Chat.Message.send",
        **credentials(),
        dialogId=str(recipient) if recipient else target(),
        fields={"message": text},
    )
    if not res.get("id") or res.get("failureMap"):
        raise HTTPException(502, "Message delivery failed")
    return int(res["id"])


def extract(event, bot):
    if event.get("type") != "ONIMBOTV2MESSAGEADD":
        return None
    d = event["data"]
    m, u, c = d["message"], d["user"], d["chat"]
    uid = int(m["authorId"])
    text = (m.get("text") or "").strip()
    if (
        c.get("type") != "private"
        or str(c.get("dialogId")) != str(uid)
        or uid <= 0
        or uid == bot
        or int(u["id"]) != uid
        or int(d["bot"]["id"]) != bot
        or u.get("bot") is not False
        or u.get("extranet")
        or u.get("type", "user") != "user"
        or m.get("isSystem")
        or not text
    ):
        return None
    mid = int(m["id"])
    clean = text.replace("[", "［").replace("]", "］")
    return mid, f"Обращение №{mid} от [USER={uid}]сотрудника ID {uid}[/USER]\n{clean}"


def state():
    DATA.mkdir(exist_ok=True)
    db = sqlite3.connect(DATA / "bitrix_v2.db")
    db.execute(
        "CREATE TABLE IF NOT EXISTS queue(bot INTEGER PRIMARY KEY, pos INTEGER DEFAULT 0, attempt REAL DEFAULT 0, success REAL DEFAULT 0)"
    )
    db.execute(
        "CREATE TABLE IF NOT EXISTS sent(bot INTEGER, mid INTEGER, PRIMARY KEY(bot,mid))"
    )
    return db


def poll(manual=False):
    auth = credentials()
    bot = auth["botId"]
    from app.bitrix import tickets, feedback

    cfg = settings.bitrix
    if not cfg.tickets_enabled:
        target()
    with closing(state()) as db, (DATA / "bitrix_v2.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if manual:
                raise HTTPException(409, "Poll already running")
            return
        db.execute("INSERT OR IGNORE INTO queue(bot) VALUES (?)", (bot,))
        pos, last = db.execute(
            "SELECT pos,attempt FROM queue WHERE bot=?", (bot,)
        ).fetchone()
        now = time.time()
        if not manual and now - last < INTERVAL:
            return
        db.execute("UPDATE queue SET attempt=? WHERE bot=?", (now, bot))
        db.commit()
        if cfg.tickets_enabled:
            tickets.scan(db, bot)
        res = call("imbot.v2.Event.get", **auth, offset=pos, limit=10)
        events = res["events"]
        count = 0
        for event in events:
            if cfg.tickets_enabled and event.get("type") == "ONIMBOTV2JOINCHAT":
                feedback.joined(db, bot, event)
                continue
            item = extract(event, bot)
            if not item:
                continue
            mid, text = item
            if db.execute(
                "SELECT 1 FROM sent WHERE bot=? AND mid=?", (bot, mid)
            ).fetchone():
                continue
            if cfg.tickets_enabled:
                data = event["data"]
                uid = int(data["message"]["authorId"])
                question = feedback.handle(
                    db,
                    (bot, cfg.project_id, uid),
                    data["message"]["text"],
                    data["user"],
                )
                if question is not None:
                    tickets.receive(
                        db,
                        bot,
                        uid,
                        mid,
                        text.partition("\n")[0] + "\n" + question,
                        data["user"],
                    )
            else:
                send(text)
            db.execute("INSERT INTO sent VALUES (?,?)", (bot, mid))
            db.commit()
            count += 1
        if events:
            pos = int(res["nextOffset"])
        db.execute(
            "UPDATE queue SET pos=?,success=? WHERE bot=?", (pos, time.time(), bot)
        )
        db.commit()
        if events or manual:
            logger.info("Bitrix poll received=%d forwarded=%d", len(events), count)
        return dict(received=len(events), forwarded=count, offset=pos)


def start():
    stop = threading.Event()

    def run():
        while not stop.is_set():
            try:
                poll()
            except Exception as exc:
                logger.warning("Bitrix polling failed: %s", type(exc).__name__)
            stop.wait(1)

    worker = threading.Thread(target=run, name="bitrix-poll", daemon=True)
    worker.start()
    if settings.bitrix.ai_enabled and settings.bitrix.tickets_enabled:
        from . import robot

        robot.start(stop)
    logger.info("Bitrix polling enabled, interval=%ss", INTERVAL)
    return stop, worker
