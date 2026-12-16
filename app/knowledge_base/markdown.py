"""Сериализация статьи базы знаний в markdown и обратно (round-trip).

Формат документа:

    ---
    slug: kak-poluchit-rezultaty
    status: draft
    standardness: 0.852
    standardness_basis: 42
    ai_coverage: true
    category: Доставка результатов
    subcategory: Отправка на email
    ---

    # Как получить результаты обследования на email

    <расширенное описание вопроса — свободный текст до первого ##>

    ## Как спрашивают клиенты

    - «Пришлите результаты анализа на почту»

    ## Уточняющие вопросы операторов

    - «Уточните, пожалуйста, дату исследования»

    ## Стандартные ответы

    - «Здравствуйте! Направили результаты на вашу почту…»

    ## Инструкция

    <свободный markdown — правки человека>
"""

from typing import Any

import yaml

SECTION_CLIENT = "Как спрашивают клиенты"
SECTION_QUESTIONS = "Уточняющие вопросы операторов"
SECTION_ANSWERS = "Стандартные ответы"
SECTION_INSTRUCTIONS = "Инструкция"

KNOWN_SECTIONS = (SECTION_CLIENT, SECTION_QUESTIONS, SECTION_ANSWERS, SECTION_INSTRUCTIONS)

FRONT_MATTER_FIELDS = (
    "slug",
    "status",
    "standardness",
    "standardness_basis",
    "ai_coverage",
    "category",
    "subcategory",
    "validated_by",
    "validated_at",
)


def render_markdown(article: dict[str, Any]) -> str:
    """Собирает markdown-документ из записи статьи (dict из БД)."""
    fm: dict[str, Any] = {
        "slug": article["slug"],
        "status": article["status"],
    }
    if article.get("standardness") is not None:
        fm["standardness"] = float(article["standardness"])
        fm["standardness_basis"] = article.get("standardness_basis", 0)
        fm["ai_coverage"] = bool(article.get("ai_coverage"))
    if article.get("category_name"):
        fm["category"] = article["category_name"]
    if article.get("subcategory_name"):
        fm["subcategory"] = article["subcategory_name"]
    if article.get("validated_by"):
        fm["validated_by"] = article["validated_by"]
        fm["validated_at"] = str(article.get("validated_at") or "")[:19]

    parts = ["---", yaml.safe_dump(fm, allow_unicode=True, sort_keys=False).strip(), "---", ""]
    parts.append(f"# {article['title']}")
    parts.append("")
    if article.get("question"):
        parts.append(str(article["question"]).strip())
        parts.append("")

    for header, key in (
        (SECTION_CLIENT, "client_phrasings"),
        (SECTION_QUESTIONS, "operator_questions"),
        (SECTION_ANSWERS, "standard_answers"),
    ):
        items = article.get(key) or []
        parts.append(f"## {header}")
        parts.append("")
        if items:
            parts.extend(f"- {item}" for item in items)
        parts.append("")

    if article.get("instructions"):
        parts.append(f"## {SECTION_INSTRUCTIONS}")
        parts.append("")
        parts.append(str(article["instructions"]).strip())
        parts.append("")

    return "\n".join(parts).rstrip() + "\n"


def _parse_bullets(text: str) -> list[str]:
    items = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith(("- ", "* ")):
            items.append(stripped[2:].strip())
    return items


def parse_markdown(text: str) -> dict[str, Any]:
    """Разбирает markdown-документ в поля статьи.

    Игнорирует поля front matter, управляемые только через API
    (standardness, ai_coverage и т.п.), и статус — валидация идёт через /validate.
    """
    front_matter: dict[str, Any] = {}
    body = text
    if text.lstrip().startswith("---"):
        stripped = text.lstrip()
        end = stripped.find("\n---", 3)
        if end != -1:
            try:
                front_matter = yaml.safe_load(stripped[3:end]) or {}
            except yaml.YAMLError:
                front_matter = {}
            body = stripped[end + 4 :]

    lines = body.splitlines()
    title = ""
    title_idx = 0
    for i, line in enumerate(lines):
        if line.startswith("# "):
            title = line[2:].strip()
            title_idx = i
            break

    sections: dict[str, list[str]] = {}
    current = "__question__"
    for line in lines[title_idx + 1 :]:
        if line.startswith("## "):
            header = line[3:].strip()
            # Границей секции служит только известный заголовок; любой другой ##
            # (например, внутри свободной инструкции) остаётся частью содержимого
            if header in KNOWN_SECTIONS:
                current = header
                sections.setdefault(current, [])
                continue
        sections.setdefault(current, []).append(line)

    question = "\n".join(sections.get("__question__", [])).strip()

    return {
        "slug": front_matter.get("slug") or None,
        "title": title,
        "question": question,
        "client_phrasings": _parse_bullets("\n".join(sections.get(SECTION_CLIENT, []))),
        "operator_questions": _parse_bullets("\n".join(sections.get(SECTION_QUESTIONS, []))),
        "standard_answers": _parse_bullets("\n".join(sections.get(SECTION_ANSWERS, []))),
        "instructions": "\n".join(sections.get(SECTION_INSTRUCTIONS, [])).strip(),
    }
