"""Бизнес-логика базы знаний: CRUD, коэффициент стандартности, этап update-docs.

Коэффициент стандартности темы — доля обращений, решённых «по стандарту»:
resolved = true и оператор не задавал уточняющих вопросов (решено стандартной
фразой). Темы с высоким коэффициентом (>= kb_coverage_threshold) и проверенной
человеком инструкцией помечаются ai_coverage — их можно брать на покрытие ИИ.
"""

import io
import re
import zipfile
from typing import Any

from psycopg2 import IntegrityError
from psycopg2.extras import Json

from app.config.logger import get_logger
from app.config.settings import settings
from app.knowledge_base.db import execute, q
from app.knowledge_base.markdown import parse_markdown, render_markdown
from app.ollama.client import OllamaClient
from app.ollama.window import WindowClosed

logger = get_logger(__name__)

DOC_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {"type": "string"},
        "question": {"type": "string"},
        "client_phrasings": {"type": "array", "items": {"type": "string"}},
        "operator_questions": {"type": "array", "items": {"type": "string"}},
        "standard_answers": {"type": "array", "items": {"type": "string"}},
    },
    "required": [
        "title",
        "question",
        "client_phrasings",
        "operator_questions",
        "standard_answers",
    ],
}

DOC_SYSTEM_PROMPT = (
    "Ты — аналитик поддержки медицинской клиники. По выборке обращений на одну "
    "тему подготовь карточку базы знаний.\n"
    "- title: стандартизированное название вопроса (как его называют внутри "
    "клиники, без имён и дат конкретных пациентов).\n"
    "- question: 2–4 предложения: что спрашивает клиент, что важно знать "
    "оператору, когда применяется стандартный ответ.\n"
    "- client_phrasings: 5–10 типовых формулировок, которыми клиенты задают "
    "этот вопрос (обобщи, убери ФИО, даты, номера исследований).\n"
    "- operator_questions: уточняющие вопросы, которые операторы задают "
    "клиенту по этой теме (до 7, без дубликатов; если вопросов не бывает — []).\n"
    "- standard_answers: 1–5 готовых ответов пациенту (вежливые, цельные, "
    "можно отправлять почти без правки).\n"
    "Ответ — JSON."
)


class ArticleNotFoundError(LookupError):
    pass


def _clean_list(items: list[str] | None) -> list[str]:
    seen: set[str] = set()
    result = []
    for item in items or []:
        text = str(item).strip()
        if text and text.lower() not in seen:
            seen.add(text.lower())
            result.append(text)
    return result


def make_slug(title: str, existing: set[str] | None = None) -> str:
    existing = existing or set()
    base = re.sub(r"[^0-9a-zа-яё]+", "-", title.lower()).strip("-")[:60] or "article"
    slug, i = base, 2
    while slug in existing:
        slug = f"{base}-{i}"
        i += 1
    return slug


def _existing_slugs() -> set[str]:
    rows = execute(f"SELECT slug FROM {q('kb_articles')}")
    return {r["slug"] for r in rows}


def _category_names(ids: set[int]) -> dict[int, str]:
    if not ids:
        return {}
    placeholders = ",".join(["%s"] * len(ids))
    rows = execute(
        f"SELECT id, name FROM {q('categories')} WHERE id IN ({placeholders})",
        tuple(ids),
    )
    return {r["id"]: r["name"] for r in rows}


def _row_to_article(row: dict[str, Any]) -> dict[str, Any]:
    article = dict(row)
    if article.get("standardness") is not None:
        article["standardness"] = float(article["standardness"])
    names = _category_names({v for v in (row.get("category_id"), row.get("subcategory_id")) if v})
    article["category_name"] = names.get(row.get("category_id"))
    article["subcategory_name"] = names.get(row.get("subcategory_id"))
    return article


def list_articles(
    status: str | None = None,
    category_id: int | None = None,
    subcategory_id: int | None = None,
    search: str | None = None,
    ai_coverage: bool | None = None,
    limit: int = 100,
    offset: int = 0,
) -> dict[str, Any]:
    conditions = ["true"]
    params: list[Any] = []
    if status:
        conditions.append("status = %s")
        params.append(status)
    if category_id is not None:
        conditions.append("category_id = %s")
        params.append(category_id)
    if subcategory_id is not None:
        conditions.append("subcategory_id = %s")
        params.append(subcategory_id)
    if search:
        conditions.append("(title ILIKE %s OR question ILIKE %s OR instructions ILIKE %s)")
        params.extend([f"%{search}%"] * 3)
    if ai_coverage is not None:
        conditions.append("ai_coverage = %s")
        params.append(ai_coverage)
    where = " AND ".join(conditions)

    total = execute(f"SELECT count(*) AS c FROM {q('kb_articles')} WHERE {where}", tuple(params))[0]["c"]
    rows = execute(
        f"""SELECT * FROM {q("kb_articles")} WHERE {where}
            ORDER BY standardness DESC NULLS LAST, updated_at DESC
            LIMIT %s OFFSET %s""",
        tuple(params + [limit, offset]),
    )
    return {"total": total, "items": [_row_to_article(r) for r in rows]}


def get_article(article_id: int) -> dict[str, Any]:
    rows = execute(f"SELECT * FROM {q('kb_articles')} WHERE id = %s", (article_id,))
    if not rows:
        raise ArticleNotFoundError(f"Статья {article_id} не найдена")
    return _row_to_article(rows[0])


def create_article(data: dict[str, Any], user_login: str) -> dict[str, Any]:
    slug = data.get("slug") or make_slug(data["title"], _existing_slugs())
    status = data.get("status", "draft")
    validated = status == "validated"
    try:
        rows = execute(
            f"""INSERT INTO {q("kb_articles")}
                (slug, title, question, category_id, subcategory_id, client_phrasings,
                 operator_questions, standard_answers, instructions, status, source,
                 validated_by, validated_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'manual',%s,
                        CASE WHEN %s THEN now() END)
                RETURNING id""",
            (
                slug,
                data["title"],
                data.get("question", ""),
                data.get("category_id"),
                data.get("subcategory_id"),
                Json(_clean_list(data.get("client_phrasings"))),
                Json(_clean_list(data.get("operator_questions"))),
                Json(_clean_list(data.get("standard_answers"))),
                data.get("instructions", ""),
                status,
                user_login if validated else None,
                validated,
            ),
        )
    except IntegrityError as e:
        raise ValueError(f"Статья с таким slug или темой уже существует: {e}") from e
    return get_article(rows[0]["id"])


def update_article(article_id: int, fields: dict[str, Any], user_login: str) -> dict[str, Any]:
    article = get_article(article_id)
    keep_validation = fields.pop("keep_validation", False)

    list_fields = ("client_phrasings", "operator_questions", "standard_answers")
    sets = ["updated_at = now()", "version = version + 1"]
    params: list[Any] = []
    for key in ("title", "question", "category_id", "subcategory_id", "instructions"):
        if key in fields and fields[key] is not None:
            sets.append(f"{key} = %s")
            params.append(fields[key])
    for key in list_fields:
        if fields.get(key) is not None:
            sets.append(f"{key} = %s")
            params.append(Json(_clean_list(fields[key])))

    # Правка содержимого сбрасывает человеческую валидацию, если не попросили иначе
    if article["status"] == "validated" and not keep_validation:
        sets.append("status = 'draft'")
        sets.append("validated_by = NULL")
        sets.append("validated_at = NULL")
        logger.info("KB #%s: сброшена валидация после правки %s", article_id, user_login)

    if not params:
        return article
    params.append(article_id)
    execute(f"UPDATE {q('kb_articles')} SET {', '.join(sets)} WHERE id = %s", tuple(params))
    return get_article(article_id)


def archive_article(article_id: int) -> dict[str, Any]:
    get_article(article_id)
    execute(
        f"UPDATE {q('kb_articles')} SET status = 'archived', updated_at = now() WHERE id = %s",
        (article_id,),
    )
    return get_article(article_id)


def validate_article(article_id: int, validated: bool, user_login: str) -> dict[str, Any]:
    get_article(article_id)
    if validated:
        execute(
            f"""UPDATE {q("kb_articles")} SET
                status = 'validated', validated_by = %s, validated_at = now(),
                ai_coverage = standardness IS NOT NULL
                    AND standardness_basis >= %s
                    AND standardness >= %s,
                updated_at = now()
                WHERE id = %s""",
            (user_login, settings.zammadai.kb_min_basis,
             settings.zammadai.kb_coverage_threshold, article_id),
        )
    else:
        execute(
            f"""UPDATE {q("kb_articles")} SET
                status = 'draft', validated_by = NULL, validated_at = NULL,
                ai_coverage = FALSE, updated_at = now()
                WHERE id = %s""",
            (article_id,),
        )
    return get_article(article_id)


def article_markdown(article_id: int) -> str:
    return render_markdown(get_article(article_id))


def update_from_markdown(article_id: int, text: str, user_login: str) -> dict[str, Any]:
    parsed = parse_markdown(text)
    if not parsed["title"]:
        raise ValueError("В markdown-документе отсутствует заголовок '# ...'")
    fields = {k: v for k, v in parsed.items() if v is not None}
    return update_article(article_id, fields, user_login)


def export_markdown_zip(status: str | None = None) -> bytes:
    conditions = "WHERE status <> 'archived'" + (" AND status = %s" if status else "")
    params = (status,) if status else ()
    rows = execute(
        f"SELECT * FROM {q('kb_articles')} {conditions} ORDER BY id", params
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for row in rows:
            zf.writestr(f"{row['slug']}.md", render_markdown(_row_to_article(row)))
    return buf.getvalue()


def stats() -> dict[str, Any]:
    row = execute(
        f"""SELECT count(*) AS total,
            count(*) FILTER (WHERE status = 'draft') AS draft,
            count(*) FILTER (WHERE status = 'validated') AS validated,
            count(*) FILTER (WHERE status = 'archived') AS archived,
            count(*) FILTER (WHERE ai_coverage) AS ai_coverage,
            avg(standardness) FILTER (WHERE status = 'validated') AS avg_standardness
            FROM {q("kb_articles")}"""
    )[0]
    return {
        "total": row["total"],
        "by_status": {
            "draft": row["draft"],
            "validated": row["validated"],
            "archived": row["archived"],
        },
        "ai_coverage": row["ai_coverage"],
        "avg_standardness": float(row["avg_standardness"]) if row["avg_standardness"] else None,
    }


# ---------------------------------------------------------------------------
# Коэффициент стандартности и этап update-docs
# ---------------------------------------------------------------------------

def _topic_stats() -> list[dict[str, Any]]:
    return execute(
        f"""WITH stats AS (
            SELECT cl.category_id, cl.subcategory_id,
                   count(*)::int AS total,
                   count(*) FILTER (WHERE cl.resolved IS TRUE
                                    AND (cl.clarifying_questions IS NULL
                                         OR cl.clarifying_questions = '[]'::jsonb))::int AS standard
            FROM {q("classifications")} cl
            JOIN {q("tickets")} t ON t.id = cl.ticket_id
            WHERE cl.status = 'done'
              AND NOT t.is_duplicate AND NOT t.is_spam AND NOT t.is_tech
            GROUP BY cl.category_id, cl.subcategory_id
        )
        SELECT s.*, a.id AS article_id, a.status AS article_status
        FROM stats s
        JOIN {q("kb_articles")} a
          ON a.category_id IS NOT DISTINCT FROM s.category_id
         AND a.subcategory_id IS NOT DISTINCT FROM s.subcategory_id
        WHERE a.status <> 'archived'"""
    )


def refresh_standardness() -> int:
    """Пересчитывает коэффициент стандартности и флаг ai_coverage по всем статьям."""
    cfg = settings.zammadai
    refreshed = 0
    for row in _topic_stats():
        std = round(row["standard"] / row["total"], 3) if row["total"] else None
        coverage = (
            row["article_status"] == "validated"
            and row["total"] >= cfg.kb_min_basis
            and std is not None
            and std >= cfg.kb_coverage_threshold
        )
        execute(
            f"""UPDATE {q("kb_articles")} SET
                standardness = %s,
                standardness_basis = %s,
                ai_coverage = %s
                WHERE id = %s""",
            (std, row["total"], coverage, row["article_id"]),
        )
        refreshed += 1
    return refreshed


def _topic_candidates(min_tickets: int) -> list[dict[str, Any]]:
    return execute(
        f"""SELECT c.id AS category_id, c.name AS category_name,
                   sc.id AS subcategory_id, sc.name AS subcategory_name,
                   count(*)::int AS tickets
            FROM {q("classifications")} cl
            JOIN {q("tickets")} t ON t.id = cl.ticket_id
            JOIN {q("categories")} c ON c.id = cl.category_id
            LEFT JOIN {q("categories")} sc ON sc.id = cl.subcategory_id
            WHERE cl.status = 'done'
              AND NOT t.is_duplicate AND NOT t.is_spam AND NOT t.is_tech
            GROUP BY c.id, c.name, sc.id, sc.name
            HAVING count(*) >= %s
            ORDER BY count(*) DESC""",
        (min_tickets,),
    )


def _existing_topics() -> dict[tuple[int | None, int | None], dict[str, Any]]:
    rows = execute(
        f"""SELECT id, slug, category_id, subcategory_id, status
            FROM {q("kb_articles")} WHERE status <> 'archived'"""
    )
    return {(r["category_id"], r["subcategory_id"]): r for r in rows}


def _sample_tickets(category_id: int | None, subcategory_id: int | None, limit: int) -> list[dict[str, Any]]:
    return execute(
        f"""SELECT t.id, t.title, cl.problem, cl.issue_summary, cl.resolved,
                   cl.clarifying_questions, cl.operator_answer_summary,
                   (SELECT a.body_text FROM {q("ticket_articles")} a
                     WHERE a.ticket_id = t.id AND a.sender = 'Customer'
                     ORDER BY a.created_at LIMIT 1) AS first_message
            FROM {q("tickets")} t
            JOIN {q("classifications")} cl ON cl.ticket_id = t.id
            WHERE cl.status = 'done'
              AND NOT t.is_duplicate AND NOT t.is_spam AND NOT t.is_tech
              AND cl.category_id IS NOT DISTINCT FROM %s
              AND cl.subcategory_id IS NOT DISTINCT FROM %s
            ORDER BY t.created_at DESC
            LIMIT %s""",
        (category_id, subcategory_id, limit),
    )


def _format_sample(rows: list[dict[str, Any]], max_chars: int = 6000) -> str:
    blocks = []
    for r in rows:
        first = " ".join((r.get("first_message") or "").split())[:400]
        questions = ", ".join(r.get("clarifying_questions") or []) or "—"
        blocks.append(
            f"- ticket {r['id']} «{r.get('title') or ''}»\n"
            f"  проблема: {r.get('problem') or '—'}\n"
            f"  первое сообщение: {first}\n"
            f"  вопросы оператора: {questions}\n"
            f"  ответ оператора: {(r.get('operator_answer_summary') or '—')[:300]}\n"
            f"  решено: {r.get('resolved')}"
        )
    text = "\n".join(blocks)
    return text[:max_chars]


def _draft_with_llm(
    client: OllamaClient, category_name: str, subcategory_name: str | None, sample: str
) -> dict[str, Any]:
    topic = f"{category_name} / {subcategory_name}" if subcategory_name else category_name
    return client.chat(
        system=DOC_SYSTEM_PROMPT,
        user=f"ТЕМА: {topic}\n\nВЫБОРКА ОБРАЩЕНИЙ:\n{sample}",
        schema=DOC_SCHEMA,
    )


def update_docs(
    limit: int = 0,
    only_missing: bool = True,
    dry_run: bool = False,
    llm_delay: float | None = None,
    min_tickets: int = 5,
    stop_at: str | None = None,
) -> dict[str, Any]:
    """Этап пайплайна: пересчёт стандартности + черновики статей для тем без документации."""
    cfg = settings.zammadai.model_copy()
    ocfg = settings.ollama.model_copy()
    if llm_delay is not None:
        ocfg.delay = llm_delay
    max_new = limit or cfg.kb_update_limit

    refreshed = 0 if dry_run else refresh_standardness()

    candidates = _topic_candidates(min_tickets)
    existing = _existing_topics()

    plan: list[dict[str, Any]] = []
    for topic in candidates:
        key = (topic["category_id"], topic["subcategory_id"])
        article = existing.get(key)
        if article is None:
            plan.append({**topic, "action": "create"})
        elif article["status"] == "draft" and not only_missing:
            plan.append({**topic, "action": "update", "article_id": article["id"], "slug": article["slug"]})

    plan = plan[: max_new] if max_new > 0 else plan
    result = {
        "topics_total": len(candidates),
        "candidates": len(plan),
        "created": 0,
        "updated": 0,
        "standardness_refreshed": refreshed,
        "errors": 0,
        "dry_run": dry_run,
        "details": [f"{p['action']}: {p['category_name']} / {p['subcategory_name'] or '—'}" for p in plan],
    }
    if dry_run:
        return result

    client = OllamaClient(ocfg, rate_limit_table=q("meta"))
    client.stop_at = stop_at
    slugs = _existing_slugs()
    for item in plan:
        try:
            sample_rows = _sample_tickets(
                item["category_id"], item["subcategory_id"], cfg.kb_sample_tickets
            )
            draft = _draft_with_llm(
                client, item["category_name"], item["subcategory_name"],
                _format_sample(sample_rows),
            )
            content = {
                "title": (draft.get("title") or item["subcategory_name"] or item["category_name"]).strip(),
                "question": draft.get("question") or "",
                "client_phrasings": _clean_list(draft.get("client_phrasings")),
                "operator_questions": _clean_list(draft.get("operator_questions")),
                "standard_answers": _clean_list(draft.get("standard_answers")),
            }
            if item["action"] == "create":
                slug = make_slug(content["title"], slugs)
                slugs.add(slug)
                std = round(
                    sum(1 for r in sample_rows if r.get("resolved")) / len(sample_rows), 3
                ) if sample_rows else None
                rows = execute(
                    f"""INSERT INTO {q("kb_articles")}
                        (slug, title, question, category_id, subcategory_id,
                         client_phrasings, operator_questions, standard_answers,
                         status, source, standardness, standardness_basis)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'draft','ai',%s,%s)
                        RETURNING id""",
                    (
                        slug, content["title"], content["question"],
                        item["category_id"], item["subcategory_id"],
                        Json(content["client_phrasings"]),
                        Json(content["operator_questions"]),
                        Json(content["standard_answers"]),
                        std, len(sample_rows),
                    ),
                )
                result["created"] += 1
                logger.info("KB: черновик #%s для темы %s", rows[0]["id"], content["title"])
            else:
                execute(
                    f"""UPDATE {q("kb_articles")} SET
                        title = %s, question = %s,
                        client_phrasings = %s, operator_questions = %s,
                        standard_answers = %s,
                        version = version + 1, updated_at = now()
                        WHERE id = %s""",
                    (
                        content["title"], content["question"],
                        Json(content["client_phrasings"]),
                        Json(content["operator_questions"]),
                        Json(content["standard_answers"]),
                        item["article_id"],
                    ),
                )
                result["updated"] += 1
        except WindowClosed:
            result["window_closed"] = True
            break
        except Exception as e:
            logger.error("KB update-docs, тема %s: %s", item.get("subcategory_name") or item.get("category_name"), e)
            result["errors"] += 1
    client.client.close()
    return result
