"""Детерминированные правила: ignore-лист, спам, техсообщения, сходство ≥70%."""


import re
from typing import Iterable

from app.config.settings import settings

RETURNED_MAIL_TITLE = "Undelivered Mail Returned to Sender"


def is_returned_mail(title: str) -> bool:
    return " ".join((title or "").split()).lower() == RETURNED_MAIL_TITLE.lower()


TECH_SUBJECT_RE = re.compile(
    r"undelivered mail|недоставленное сообщение|недоставлено|undeliverable|"
    r"delivery status notification|mailer[\s._-]?daemon|returned to sender|"
    r"mailbox is almost full",
    re.IGNORECASE,
)

DEFAULT_SPAM_RE = re.compile(
    r"предлагаем\s+сотрудничество|коммерческое\s+предложение|бронирование\s+пут[её]вок|"
    r"рекламная\s+рассылка|seo[\s-]?продвижение|раскрутка\s+сайта|"
    r"купить\s+базу\s+контактов|unsubscribe|отписаться\s+от\s+рассылки",
    re.IGNORECASE,
)

_STOPWORDS = frozenset({
    "и", "в", "на", "не", "что", "я", "с", "по", "для", "как", "это", "у", "из",
    "за", "от", "до", "о", "об", "к", "про", "или", "но", "же", "ли", "бы", "то",
    "здравствуйте", "добрый", "день", "вечер", "утро", "пожалуйста", "спасибо",
    "клиника", "скандинавия", "связи", "вас", "вы", "мы", "наш", "наша", "наши",
    "буду", "будет", "если", "когда", "где", "можно", "нужно", "хочу", "прошу",
    "ответ", "письмо", "обращение", "вопрос", "дня", "дату", "время", "номер",
})

DIGITAL_PRODUCTS_RE = re.compile(
    r"личн(?:ый|ого|ом)\s+кабинет|\bлк\b|приложени|мобильн|ios|android|"
    r"авториз|войти|парол|регистрац|сайт|онлайн[\s-]?оплат|электронн(?:ый|ого)\s+чек",
    re.IGNORECASE,
)


LK_REQUEST_TITLES = (
    "заявка на подключение лк",
    "заявка на подключение лк через есиа",
)


def parse_lk_connect(title: str) -> bool:
    """Форма подключения ЛК определяется темой независимо от числа ответов."""
    normalized = " ".join(title.split()).lower()
    return normalized in LK_REQUEST_TITLES or normalized == "подключение личного кабинета"


EXAM_REQUEST_TITLE_RE = re.compile(
    r"^Запрос отправки (?:обследования|анализа|заключения врача) по email$", re.I
)

EXAM_REQUEST_RE = re.compile(
    r"Прошу выслать обследование\s*\"(?P<exam>[^\"]+)\"\s*"
    r"от\s*\"(?P<exam_date>[^\"]+)\"\s*"
    r"выполненн\w*\s+для\s*\"(?P<patient>[^\"]+)\".*?ID\s*\"(?P<emk>[0-9a-fA-F-]{8,36})\"",
    re.IGNORECASE | re.DOTALL,
)


def parse_exam_request(title: str, customer_messages: list[str]) -> dict | None:
    """Детерминированный парсер шаблона «Запрос отправки обследования по email».

    Срабатывает только если тикет состоит из одного типового сообщения формы —
    в этом случае LLM не нужна вовсе.
    """
    if not EXAM_REQUEST_TITLE_RE.match((title or "").strip()):
        return None
    if len(customer_messages) != 1:
        return None
    m = EXAM_REQUEST_RE.search(customer_messages[0])
    if not m:
        return None
    return {k: v.strip() for k, v in m.groupdict().items()}


def _split_patterns(raw: str) -> list[str]:
    return [p.strip() for p in (raw or "").split(",") if p.strip()]


def matches_any(text: str, patterns: Iterable[str]) -> bool:
    for p in patterns:
        if not p:
            continue
        try:
            if re.search(p, text or "", re.IGNORECASE):
                return True
        except re.error:
            if p.lower() in (text or "").lower():
                return True
    return False


def is_ignored_subject(title: str) -> bool:
    return matches_any(title, _split_patterns(settings.zammadai.ignore_subjects))


def is_tech_message(title: str, body: str = "") -> bool:
    if is_returned_mail(title):
        return False
    if TECH_SUBJECT_RE.search(title or ""):
        return True
    sample = (body or "")[:600]
    return bool(
        re.search(
            r"mailer-daemon|postmaster@|message could not be delivered", sample, re.I
        )
    )


def is_spam_message(title: str, body: str = "") -> bool:
    if is_returned_mail(title):
        return True
    if matches_any(title, _split_patterns(settings.zammadai.spam_subjects)):
        return True
    # Не считаем спамом вопросы пациентов об акциях клиники
    if "?" in (body or "") or "?" in (title or ""):
        return False
    return bool(DEFAULT_SPAM_RE.search(f"{title}\n{body}"))


def is_digital_product(title: str, body: str = "") -> bool:
    sample = f"{title}\n{(body or '')[:1500]}"
    if re.search(r"электронн(?:ый|ого)\s+больничн|ЭЛН|Госуслуг", sample, re.I):
        # ЭЛН/Госуслуги — отдельный контур, не цифровые продукты клиники
        return False
    return bool(DIGITAL_PRODUCTS_RE.search(sample))


def normalize_text(text: str) -> str:
    """Убирает шапку, ФИО, даты, номера и пунктуацию для сравнения шаблонов."""
    lines = []
    for line in (text or "").split("\n"):
        if re.match(
            r"^\s*(ФИО|ЭМК|Город|Телефон|Почта|Email|Версия приложения|"
            r"Дата рождения|Дата обращения|Разрешаю)\s*:",
            line,
            re.I,
        ):
            continue
        lines.append(line)
    cleaned = " ".join(lines).lower()
    cleaned = re.sub(r"\b\d{1,2}[./-]\d{1,2}[./-]\d{2,4}\b", " ", cleaned)
    cleaned = re.sub(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b", " ", cleaned)
    cleaned = re.sub(r"\b\d[\d\s()-]{6,}\d\b", " ", cleaned)
    cleaned = re.sub(r"[^a-zа-яё ]+", " ", cleaned)
    return re.sub(r"\s+", " ", cleaned).strip()


class TemplateMatcher[T]:
    """Сравнение нормализованного текста с библиотекой шаблонов (порог 70%)."""

    def __init__(self, threshold: float = 0.70) -> None:
        self.threshold = threshold
        self.templates: list[tuple[str, T, str]] = []  # (norm_text, category, tag)

    def add_template(self, raw_text: str, category: T, tag: str = "") -> None:
        norm = normalize_text(raw_text)
        if len(norm.split()) >= 4:
            self.templates.append((norm, category, tag))

    def match(self, text: str) -> tuple[T, str, float] | None:
        """Быстрое сходство по множеству значимых слов (без SequenceMatcher)."""
        norm = normalize_text(text)
        words = norm.split()
        if len(words) < 4:
            return None
        tokens = {w for w in words if w not in _STOPWORDS and len(w) > 2}
        if len(tokens) < 3:
            tokens = set(words)
        best: tuple[T, str, float] | None = None
        ambiguous = False
        for tpl_norm, category, tag in self.templates:
            tpl_tokens = {w for w in tpl_norm.split() if w not in _STOPWORDS and len(w) > 2}
            if not tpl_tokens:
                continue
            if abs(len(tpl_tokens) - len(tokens)) / max(len(tpl_tokens), len(tokens), 1) > 0.5:
                continue
            ratio = len(tokens & tpl_tokens) / min(len(tokens), len(tpl_tokens))
            if ratio >= self.threshold and (best is None or ratio > best[2]):
                best = (category, tag, ratio)
                ambiguous = False
            elif best and ratio == best[2] and (category, tag) != best[:2]:
                ambiguous = True
        return None if ambiguous else best
