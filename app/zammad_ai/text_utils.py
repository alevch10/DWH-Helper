"""Очистка HTML, парсинг шапок обращений и расчёт метрик жизненного цикла."""

import re
from datetime import datetime
from html.parser import HTMLParser

HEADER_PATTERNS = {
    "patient_fio": re.compile(r"(?im)^\s*ФИО\s*:\s*([^\n]+)"),
    "emk": re.compile(
        r"(?im)^\s*ЭМК\s*:\s*([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
        r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|\d+)"
    ),
    "city": re.compile(r"(?im)^\s*Город\s*:\s*([^\n]+)"),
    "phone": re.compile(r"(?im)^\s*Телефон\s*:\s*([^\n]+)"),
    "email": re.compile(r"(?im)^\s*(?:Почта|Email)\s*:\s*([^\n]+)"),
    "app_version": re.compile(r"(?im)^\s*Версия приложения\s*:\s*([^\n]+)"),
}

AUTO_REPLY_RE = re.compile(
    r"(?i)(это автоматический ответ, чтобы вы знали|"
    r"this is an automatically generated|"
    r"ваше сообщение (?:получено|доставлено)|"
    r"благодарим вас за обращение!?\s*это автоматический)"
)

EXTERNAL_WARNING_RE = re.compile(
    r"ВНИМАНИЕ!\s*Письмо было отправлено внешним отправителем\.\s*"
    r"Не переходите по ссылкам и не открывайте вложения, пока не убедитесь, "
    r"что это безопасно\.\s*",
    re.IGNORECASE,
)

NEGATIVE_AFTER_THANKS_RE = re.compile(
    r"(?i)\b(но|не\s+работает|вс[её]\s+ещ[её]\s+не|опять|снова|проблема|ошибка)\b"
)

QUOTE_MARKERS = (
    "-----original",
    "----- исходное",
    "от:",
    "from:",
    "on ",
    "вт,",
    "пн,",
    "ср,",
    "чт,",
    "пт,",
    "сб,",
    "вс,",
    "кому:",
    "to:",
    "sent:",
    "отправлено:",
    "с уважением",
    "best regards",
    "kind regards",
)

SENDER_RU = {"Customer": "КЛИЕНТ", "Agent": "ОПЕРАТОР", "System": "СИСТЕМА"}

THANKS_RE = re.compile(
    r"(?i)^\W*(спасибо|благодарю|спс|thank\s*you|ок|хорошо|понял[а]?|вс[её]\s+понятно|"
    r"с[её]рдечно\s+благодарю|огромное\s+спасибо)[\s\W]*[!.…]*\W*$"
)

RHETORICAL_Q_RE = re.compile(
    r"(?i)(остались\s+ли\s+(?:у\s+вас\s+)?вопросы|чем[-\s]то\s+ещ[её]\s+могу|"
    r"могу\s+ли\s+я\s+ещ[её]|нужна\s+ли\s+ещ[её]\s+помощь|будут\s+ли\s+ещ[её]\s+вопросы)"
)


class _TextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.parts: list[str] = []
        self.skip = 0

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag in ("style", "script"):
            self.skip += 1
        if tag in ("p", "br", "div", "tr", "li", "h1", "h2", "h3"):
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        if tag in ("style", "script") and self.skip > 0:
            self.skip -= 1

    def handle_data(self, data: str) -> None:
        if not self.skip:
            self.parts.append(data)


def html_to_text(html: str) -> str:
    if not html:
        return ""
    if "<" not in html:
        text = html
    else:
        parser = _TextExtractor()
        parser.feed(html)
        text = "".join(parser.parts)
    lines: list[str] = []
    for raw in text.split("\n"):
        line = raw.strip()
        if not line:
            continue
        low = line.lower()
        if line.startswith(">"):
            continue
        if lines and any(low.startswith(m) for m in QUOTE_MARKERS):
            break
        lines.append(line)
    return "\n".join(lines)


def parse_header(body_text: str) -> dict[str, str]:
    result: dict[str, str] = {}
    for field, pattern in HEADER_PATTERNS.items():
        m = pattern.search(body_text or "")
        if m:
            value = m.group(1).strip()
            if field == "phone":
                digits = re.sub(r"\D", "", value)
                if digits.startswith("8") and len(digits) == 11:
                    digits = "7" + digits[1:]
                value = digits or value
            result[field] = value[:255]
    return result


def is_auto_reply(text: str) -> bool:
    return bool(AUTO_REPLY_RE.search((text or "")[:600]))


def strip_external_warning(text: str) -> str:
    return EXTERNAL_WARNING_RE.sub("", text or "")


def build_conversation(articles: list[dict], max_chars: int) -> str:
    parts = []
    for a in articles:
        if a["sender"] == "System":
            continue
        body = strip_external_warning(a["body_text"] or "").strip()
        if not body or is_auto_reply(body):
            continue
        if len(body) > 2000:
            body = body[:2000] + " …[обрезано]"
        role = SENDER_RU.get(a["sender"], a["sender"] or "?")
        if a.get("internal"):
            role += " (внутр. заметка)"
        parts.append(f"{role}: {body}")
    conv = "\n\n".join(parts)
    if len(conv) > max_chars:
        head = conv[: int(max_chars * 0.6)]
        tail = conv[-int(max_chars * 0.35) :]
        conv = head + "\n\n…[середина переписки пропущена]…\n\n" + tail
    return conv


def is_thanks_message(text: str) -> bool:
    cleaned = (text or "").strip()
    if not cleaned or len(cleaned) > 200 or NEGATIVE_AFTER_THANKS_RE.search(cleaned):
        return False
    if THANKS_RE.match(cleaned):
        return True
    # «Спасибо! Всё нашёл / получил / всё работает» — благодарность с подтверждением
    return bool(
        re.match(r"(?i)^(спасибо|благодарю|спс)\b", cleaned)
        and re.search(
            r"(?i)(наш[её]л|получил|пришл[её]|работает|понятно|реш[её]н)", cleaned
        )
    )


def _parse_dt(value) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def has_agent_reply(articles: list[dict]) -> bool:
    """True, если оператор давал внешний ответ (не internal, не автоответ, не пустой)."""
    for a in articles:
        if a.get("internal") or a.get("sender") != "Agent":
            continue
        body = strip_external_warning(a.get("body_text") or "").strip()
        if body and not is_auto_reply(body):
            return True
    return False


def compute_lifecycle(
    articles: list[dict], has_clarifying_questions: bool | None = None
) -> dict:
    """Рассчитывает метрики жизненного цикла по статьям (отсортированы по дате)."""
    sorted_arts = sorted(
        articles, key=lambda a: _parse_dt(a.get("created_at")) or datetime.min
    )

    first_agent_at: datetime | None = None
    first_question_at: datetime | None = None
    reply_to_question_at: datetime | None = None

    for a in sorted_arts:
        if a.get("internal"):
            continue
        ts = _parse_dt(a.get("created_at"))
        body = strip_external_warning(a.get("body_text") or "").strip()
        if not body or is_auto_reply(body):
            continue
        if a.get("sender") == "Agent":
            if first_agent_at is None and body:
                first_agent_at = ts
            if (
                first_question_at is None
                and "?" in body
                and not RHETORICAL_Q_RE.search(body)
            ):
                first_question_at = ts
        elif a.get("sender") == "Customer" and first_question_at is not None:
            if ts and ts > first_question_at and body:
                reply_to_question_at = ts
                break

    asked_question = (
        has_clarifying_questions
        if has_clarifying_questions is not None
        else (first_question_at is not None)
    )
    if not asked_question:
        fcr: bool | None = True
    elif reply_to_question_at is not None:
        # Если клиент ответил только «Спасибо!» — это не переоткрытие вопроса
        cust_msgs = [
            strip_external_warning(a.get("body_text") or "").strip()
            for a in sorted_arts
            if a.get("sender") == "Customer"
            and not a.get("internal")
            and not is_auto_reply(a.get("body_text") or "")
            and (_parse_dt(a.get("created_at")) or datetime.min)
            > (first_question_at or datetime.min)
        ]
        substantive = [m for m in cust_msgs if not is_thanks_message(m)]
        fcr = not substantive
    else:
        # Оператор ждёт ответа клиента на уточнение
        fcr = False

    return {
        "first_agent_response_at": first_agent_at,
        "first_question_at": first_question_at,
        "customer_reply_to_question_at": reply_to_question_at,
        "first_contact_resolution": fcr,
    }
