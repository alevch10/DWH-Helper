import logging
import re

from app.config.settings import settings
from .polling import send

log = logging.getLogger(__name__)
PROMPT = (
    "Ответьте одним сообщением, например «Да 5» или «Нет 2 Не помогло». "
    "Комментарий необязателен. Можно ответить по шагам.\n"
    "Пропустить — /skip. Новый вопрос — /new и текст вопроса."
)


def setup(db):
    db.execute("""CREATE TABLE IF NOT EXISTS surveys(
        bot INTEGER, project INTEGER, employee INTEGER, task INTEGER,
        name TEXT, closed INTEGER DEFAULT 0, answer TEXT, score INTEGER,
        PRIMARY KEY(bot,project,employee))""")


def clean(value):
    return value.replace("[", "［").replace("]", "］").strip()


def name(user):
    first = user.get("firstName") or user.get("first_name")
    middle = user.get("secondName") or user.get("second_name") or user.get("middleName")
    if not first:
        return ""
    return clean(first + (" " + middle if middle else ""))


def notify(text, uid):
    try:
        send(text, uid)
    except Exception as exc:
        log.warning("Bitrix notification failed: %s", type(exc).__name__)


def greet(uid, user):
    who = name(user)
    notify(
        "Здравствуйте"
        + (", " + who if who else "")
        + "! Я чат-бот мобильного приложения «Скандинавия» и онлайн-записи. Какой у вас вопрос?",
        uid,
    )


def joined(db, bot, event):
    data = event["data"]
    user = data.get("user") or {}
    uid = user.get("id")
    chat = data.get("chat") or {}
    if (
        chat.get("type") != "private"
        or str(data.get("dialogId") or chat.get("dialogId")) != str(uid)
        or not str(uid).isdigit()
        or int(uid) <= 0
        or int(uid) == bot
        or user.get("bot")
        or user.get("extranet")
        or user.get("type", "user") != "user"
        or str(data.get("bot", {}).get("id")) != str(bot)
    ):
        return
    db.execute(
        "CREATE TABLE IF NOT EXISTS welcomed(bot INTEGER,uid INTEGER,PRIMARY KEY(bot,uid))"
    )
    if db.execute(
        "INSERT OR IGNORE INTO welcomed VALUES(?,?)", (bot, int(uid))
    ).rowcount:
        greet(int(uid), user)
    db.commit()


def accepted(db, key, tid, user):
    who = name(user)
    db.execute(
        "INSERT OR REPLACE INTO surveys(bot,project,employee,task,name) VALUES(?,?,?,?,?)",
        (*key, tid, who),
    )
    db.commit()
    notify(
        (who + ", ваш" if who else "Ваш")
        + f" вопрос принят. Зарегистрирована заявка №{tid}.",
        key[2],
    )


def close(db, key, tid):
    row = db.execute(
        "SELECT name FROM surveys WHERE bot=? AND project=? AND employee=? AND task=?",
        (*key, tid),
    ).fetchone()
    who = row[0] if row else ""
    send(
        (who + ", ваш" if who else "Ваш")
        + f" вопрос по заявке №{tid} решён? Да / нет. Оцените помощь от 1 до 5.\n"
        + PROMPT,
        key[2],
    )
    db.execute(
        "INSERT OR REPLACE INTO surveys(bot,project,employee,task,name,closed) VALUES(?,?,?,?,'',1)",
        (*key, tid),
    )
    db.execute("DELETE FROM links WHERE bot=? AND project=? AND employee=?", key)
    db.commit()


def handle(db, key, raw, user):
    """Return question text, or None when this message belongs to the survey."""
    setup(db)
    uid = key[2]
    text = clean(raw)
    cmd, _, tail = text.partition(" ")
    if cmd.lower() == "/start":
        greet(uid, user)
        return
    row = db.execute(
        "SELECT task,closed,answer,score FROM surveys WHERE bot=? AND project=? AND employee=?",
        key,
    ).fetchone()
    if cmd.lower() in ("/new", "/skip"):
        if row and row[1]:
            db.execute(
                "DELETE FROM surveys WHERE bot=? AND project=? AND employee=?", key
            )
            db.commit()
        if cmd.lower() == "/new" and tail.strip():
            return tail.strip()
        notify("Напишите ваш вопрос.", uid)
        return
    recipient = settings.bitrix.recipient_id or settings.bitrix.operator_id
    if cmd.lower() == "/comment":
        if not row or row[1] != 2 or not tail.strip():
            notify("После оценки напишите /comment и текст комментария.", uid)
            return
        send(f"Комментарий к оценке заявки №{row[0]}: {tail.strip()}", recipient)
        notify("Спасибо за комментарий!", uid)
        return
    if row and row[1] == 2:
        if not row[2] and text.lower() in ("да", "нет"):
            send(f"Заявка №{row[0]}. Вопрос решён: {text.lower()}", recipient)
            db.execute(
                "UPDATE surveys SET answer=? WHERE bot=? AND project=? AND employee=?",
                (text.lower(), *key),
            )
            notify("Спасибо за ответ!", uid)
            return
        if re.fullmatch("[1-5]", text):
            notify(
                "Оценка уже получена. Для комментария напишите /comment и текст.", uid
            )
            return
        return text
    pending = row and row[1]
    if not pending:
        return text
    tid, _, answer, score = row
    match = re.fullmatch(
        r"(?:(да|нет)\b[\s,.!/-]*)?(?:([1-5])\b[\s,.!/-]*)?(.*)", text, re.I | re.S
    )
    choice, rating, comment = match.groups()
    if not choice and not rating:
        if re.fullmatch(r"[0-9]+", text):
            notify(PROMPT, uid)
            return
        return text
    answer = choice.lower() if choice else answer
    score = int(rating) if rating else score
    if not score:
        db.execute(
            "UPDATE surveys SET answer=?,score=? WHERE bot=? AND project=? AND employee=?",
            (answer, score, *key),
        )
        db.commit()
        notify(
            "Оцените помощь от 1 до 5."
            + " При желании добавьте комментарий в этом же сообщении. Для нового вопроса — /new.",
            uid,
        )
        return
    resolved = answer or "не указано"
    report = f"Оценка по заявке №{tid} от [USER={uid}]сотрудника ID {uid}[/USER]\nВопрос решён: {resolved}\nОценка: {score}/5"
    if comment:
        report += "\nКомментарий: " + comment
    send(report, recipient)
    db.execute(
        "UPDATE surveys SET closed=2,answer=?,score=NULL WHERE bot=? AND project=? AND employee=?",
        (answer, *key),
    )
    notify(
        "Спасибо за оценку! Если хотите добавить комментарий, напишите /comment и текст."
        + (" Если нужна помощь, напишите новый вопрос." if answer == "нет" else ""),
        uid,
    )
