"""Keep only task references and delivery cursors. Bitrix owns ticket content."""

import logging
from fastapi import HTTPException
from app.config.settings import settings
from .polling import call, send
from . import robot, feedback

log = logging.getLogger(__name__)
HELP = "/help — команды. /find-doctor ФИО — в разработке. В стадии «В работе» обычный текст ответственного отправляется заявителю."
PREFIX = "[DWH] "


def stages():
    rows = call("task.stages.get", entityId=settings.bitrix.project_id)
    return {
        r["TITLE"].strip(): int(r["ID"])
        for r in (rows.values() if isinstance(rows, dict) else rows)
    }


def setup(db):
    feedback.setup(db)
    db.execute(
        "CREATE TABLE IF NOT EXISTS links(bot INTEGER, project INTEGER, employee INTEGER, task INTEGER, cursor INTEGER DEFAULT 0, PRIMARY KEY(bot,project,employee))"
    )


def task_info(tid):
    task = call(
        "tasks.task.get",
        taskId=tid,
        select=["ID", "GROUP_ID", "STATUS", "STAGE_ID", "CHAT_ID", "RESPONSIBLE_ID"],
    )["task"]
    if int(task["groupId"]) != settings.bitrix.project_id:
        raise HTTPException(409, "Task outside configured project")
    return task


def post(tid, t, text):
    if int(t.get("chatId") or 0) > 0:
        return call(
            "im.message.add",
            DIALOG_ID="chat" + str(t["chatId"]),
            MESSAGE=PREFIX + text,
            URL_PREVIEW="N",
        )
    return call(
        "task.commentitem.add", TASKID=tid, FIELDS={"POST_MESSAGE": PREFIX + text}
    )


def receive(db, bot, uid, mid, text, user=None):
    setup(db)
    cfg = settings.bitrix
    key = (bot, cfg.project_id, uid)
    row = db.execute(
        "SELECT task FROM links WHERE bot=? AND project=? AND employee=?", key
    ).fetchone()
    board = stages()
    if row:
        t = task_info(row[0])
        if int(t["status"]) != 5 and int(t.get("stageId") or 0) != board.get("Закрыто"):
            post(row[0], t, text)
            robot.enqueue(db, row[0], mid)
            return
        feedback.close(db, key, row[0])
        if (
            feedback.handle(db, key, text.partition("\n")[2] or text, user or {})
            is None
        ):
            return
    if not cfg.operator_id or not board.get("Создано"):
        raise HTTPException(503, "Check operator and stage Создано")
    fields = dict(
        TITLE=f"Обращение №{mid} от сотрудника {uid}",
        DESCRIPTION=text,
        GROUP_ID=cfg.project_id,
        RESPONSIBLE_ID=cfg.operator_id,
        STAGE_ID=board["Создано"],
    )
    if cfg.employee_creator:
        fields["CREATED_BY"] = uid
    if cfg.legacy_task_add:
        result = call("task.item.add", fields=fields)
    else:
        result = call("tasks.task.add", fields=fields)["task"]["id"]
    if not str(result).isdigit() or int(result) < 1:
        raise HTTPException(502, "Invalid Bitrix task ID")
    tid = int(result)
    db.execute(
        "INSERT OR REPLACE INTO links(bot,project,employee,task) VALUES(?,?,?,?)",
        (*key, tid),
    )
    feedback.accepted(db, key, tid, user or {})
    robot.enqueue(db, tid, mid)


def messages(tid, t, after):
    if int(t.get("chatId") or 0) > 0:
        before = None
        while True:
            args = dict(DIALOG_ID="chat" + str(t["chatId"]), LIMIT=50)
            if before:
                args["LAST_ID"] = before
            batch = call("im.dialog.messages.get", **args)["messages"]
            if not batch:
                break
            for m in batch:
                if int(m["id"]) > after:
                    yield (
                        int(m["id"]),
                        int(m.get("author_id") or 0),
                        m.get("text") or "",
                    )
            oldest = min(int(m["id"]) for m in batch)
            if oldest <= after or len(batch) < 50 or oldest == before:
                break
            before = oldest
    else:
        rows = call(
            "task.commentitem.getlist",
            TASKID=tid,
            ORDER={"ID": "asc"},
            FILTER={">ID": after},
        )
        for m in rows:
            if int(m["ID"]) > after:
                yield int(m["ID"]), int(m["AUTHOR_ID"]), m.get("POST_MESSAGE") or ""


def scan(db, bot):
    setup(db)
    cfg = settings.bitrix
    rows = db.execute(
        "SELECT employee,task,cursor FROM links WHERE bot=? AND project=?",
        (bot, cfg.project_id),
    ).fetchall()
    if not rows:
        return
    board = stages()
    for uid, tid, cursor in rows:
        try:
            t = task_info(tid)
            stage = int(t.get("stageId") or 0)
            active = stage == board.get("В работе")
            done = int(t["status"]) == 5 or stage == board.get("Закрыто")
            for mid, author, body in sorted(messages(tid, t, cursor)):
                text = body.strip()
                if (
                    author == cfg.operator_id
                    and author > 0
                    and text
                    and not text.startswith(PREFIX)
                ):
                    if text.startswith("/"):
                        if text == "/help" or text.startswith("/find-doctor"):
                            post(tid, t, HELP)
                    elif active and not done and int(t["responsibleId"]) == author:
                        send(text.replace("[", "［").replace("]", "］"), uid)
                db.execute(
                    "UPDATE links SET cursor=? WHERE bot=? AND project=? AND task=?",
                    (mid, bot, cfg.project_id, tid),
                )
                db.commit()
            if done:
                feedback.close(db, (bot, cfg.project_id, uid), tid)
        except Exception as exc:
            log.warning("Task %s scan failed: %s", tid, type(exc).__name__)
