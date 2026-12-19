"""Оркестрация пайплайна AI-классификации обращений Zammad."""

from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import date, datetime, timedelta, timezone
from threading import Lock, Semaphore
from typing import Any

from psycopg2.extras import Json

from app.config.settings import settings
from app.config.logger import get_logger
from app.zammad_ai.db import execute, get_meta, q, set_meta, taxonomy_version, bump_version
from app.bitrix.client import send_notification
from app.ollama.client import OllamaClient
from app.zammad_ai.lock import lock_key
from app.zammad_ai.rules import (
    RETURNED_MAIL_TITLE,
    is_returned_mail,
    matches_any,
    _split_patterns,
    LK_REQUEST_TITLES,
    parse_lk_connect,
    EXAM_REQUEST_TITLE_RE,
    TemplateMatcher,
    is_digital_product,
    is_spam_message,
    is_tech_message,
    parse_exam_request,
)
from app.zammad_ai.text_utils import (
    build_conversation,
    compute_lifecycle,
    has_agent_reply,
    html_to_text,
    is_auto_reply,
    parse_header,
    strip_external_warning,
)
from app.zammad_ai.zammad import ZammadClient
from app.zammad_ai.taxonomy import ISSUE_SCHEMA, get_conn_tx

logger = get_logger(__name__)

CLASSIFY_SCHEMA = {
    "type": "object",
    "properties": {
        "category_id": {"type": ["integer", "null"]},
        "subcategory_id": {"type": ["integer", "null"]},
        "new_category": {
            "type": ["object", "null"],
            "properties": {
                "name": {"type": "string"},
                "description": {"type": "string"},
            },
            "required": ["name", "description"],
        },
        "problem": {"type": "string"},
        "issue_summary": {"type": "string"},
        "exam_name": {"type": ["string", "null"]},
        "clarifying_questions": {"type": "array", "items": {"type": "string"}},
        "operator_answer_summary": {"type": "string"},
        "resolved": {"type": "boolean"},
        "is_digital_product": {"type": "boolean"},
    },
    "required": [
        "category_id",
        "subcategory_id",
        "new_category",
        "problem",
        "issue_summary",
        "exam_name",
        "clarifying_questions",
        "operator_answer_summary",
        "resolved",
        "is_digital_product",
    ],
}

DEDUP_SCHEMA = {
    "type": "object",
    "properties": {
        "is_same_request": {"type": "boolean"},
        "reason": {"type": "string"},
    },
    "required": ["is_same_request", "reason"],
}

NO_QUESTIONS_PREFIXES = (
    "отсутств",
    "нет уточняющих",
    "в переписке",
    "в предоставленной переписке",
    "уточняющие вопросы отсутствуют",
    "оператор не задавал",
    "без уточняющих",
)

# Фолбэк, когда LLM не предложила тему: в авторасширение таксономии не попадает
FALLBACK_PROPOSAL = "Прочее (требует разметки)"


def _name(value):
    return value.get("name") if isinstance(value, dict) else value


def _parse_ts(value) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _get_articles(ticket_id: int) -> list[dict]:
    return execute(
        f"SELECT sender, internal, body_text, created_at FROM {q('ticket_articles')} "
        "WHERE ticket_id = %s ORDER BY created_at",
        (ticket_id,),
    )


def extract_incremental(
    start_date: date | None = None,
    end_date: date | None = None,
    articles_limit: int = 1000,
) -> dict:
    today = datetime.now(timezone.utc).date()
    if end_date is None:
        end_date = today
    if start_date is None:
        last = get_meta("last_extract_date")
        start_date = date.fromisoformat(last) if last else end_date - timedelta(days=1)
        start_date = min(start_date, end_date - timedelta(days=1))

    logger.info("Extract: период %s — %s, articles_limit=%s", start_date, end_date, articles_limit)
    client = ZammadClient()
    tickets = client.search_tickets_range(start_date, end_date, field="updated_at")
    new_count = 0
    fetched_articles = 0
    logger.info("Extract: найдено %d тикетов", len(tickets))

    returned_ids = []
    for t in tickets:
        title = t.get("title") or ""
        if is_returned_mail(title):
            returned_ids.append(t["id"])
        is_tech = is_tech_message(title)
        is_spam = is_spam_message(title) and not is_tech
        existing = execute(f"SELECT id FROM {q('tickets')} WHERE id = %s", (t["id"],))
        if not existing:
            new_count += 1
        customer = t.get("customer")
        customer_name = (
            " ".join(
                filter(None, [customer.get("firstname"), customer.get("lastname")])
            )
            if isinstance(customer, dict)
            else None
        )
        execute(
            f"""INSERT INTO {q("tickets")}
                (id, number, title, created_at, updated_at, closed_at, state, priority,
                 group_name, customer_name, is_spam, is_tech, raw)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (id) DO UPDATE SET
                    updated_at = EXCLUDED.updated_at,
                    closed_at = COALESCE(EXCLUDED.closed_at, {q('tickets')}.closed_at),
                    state = EXCLUDED.state,
                    priority = EXCLUDED.priority,
                    group_name = EXCLUDED.group_name,
                    title = EXCLUDED.title,
                    articles_fetched = CASE
                        WHEN {q("tickets")}.updated_at IS DISTINCT FROM EXCLUDED.updated_at
                        THEN FALSE ELSE {q("tickets")}.articles_fetched
                    END""",
            (
                t["id"],
                t.get("number"),
                title,
                _parse_ts(t.get("created_at")),
                _parse_ts(t.get("updated_at")),
                _parse_ts(t.get("close_at")),
                _name(t.get("state")),
                _name(t.get("priority")),
                _name(t.get("group")),
                customer_name,
                is_spam,
                is_tech,
                Json(t),
            ),
        )

    if returned_ids:
        backfill_undelivered(dry_run=False, ticket_ids=returned_ids)

    last_saved = get_meta("last_extract_date")
    if not last_saved or end_date.isoformat() >= last_saved:
        set_meta("last_extract_date", end_date.isoformat())

    pending = execute(
        f"SELECT id FROM {q('tickets')} WHERE NOT articles_fetched ORDER BY created_at DESC LIMIT %s",
        (articles_limit,),
    )
    for row in pending:
        tid = row["id"]
        try:
            arts = client.articles_by_ticket(tid)
        except Exception as e:
            logger.error("Статьи тикета %s не выгружены: %s", tid, e)
            continue
        cleaned = []
        for a in arts:
            body = strip_external_warning(html_to_text(a.get("body") or ""))
            cleaned.append(
                {
                    "sender": a.get("sender"),
                    "internal": a.get("internal", False),
                    "content_type": a.get("content_type"),
                    "body_text": body,
                    "created_at": _parse_ts(a.get("created_at")),
                }
            )
            execute(
                f"""INSERT INTO {q("ticket_articles")}
                    (id, ticket_id, sender, internal, content_type, body_text, created_at)
                    VALUES (%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (id) DO UPDATE SET body_text = EXCLUDED.body_text""",
                (
                    a["id"],
                    tid,
                    a.get("sender"),
                    a.get("internal", False),
                    a.get("content_type"),
                    body,
                    _parse_ts(a.get("created_at")),
                ),
            )
        first_customer = next(
            (a["body_text"] for a in cleaned if a["sender"] == "Customer"), ""
        )
        header = parse_header(first_customer)
        lifecycle = compute_lifecycle(cleaned)
        execute(
            f"""UPDATE {q("tickets")} SET
                articles_fetched = TRUE,
                app_version = COALESCE(%s, app_version),
                patient_fio = COALESCE(%s, patient_fio),
                emk = COALESCE(%s, emk),
                city = COALESCE(%s, city),
                phone = COALESCE(%s, phone),
                email = COALESCE(%s, email),
                first_agent_response_at = %s,
                first_question_at = %s,
                customer_reply_to_question_at = %s,
                first_contact_resolution = COALESCE(first_contact_resolution, %s)
                WHERE id = %s""",
            (
                header.get("app_version"),
                header.get("patient_fio"),
                header.get("emk"),
                header.get("city"),
                header.get("phone"),
                header.get("email"),
                lifecycle["first_agent_response_at"],
                lifecycle["first_question_at"],
                lifecycle["customer_reply_to_question_at"],
                lifecycle["first_contact_resolution"],
                tid,
            ),
        )
        fetched_articles += 1

    return {
        "start_date": start_date,
        "end_date": end_date,
        "tickets_found": len(tickets),
        "new_tickets": new_count,
        "articles_fetched": fetched_articles,
    }


def _taxonomy_text() -> tuple[str, set[int], dict[int, int]]:
    cats = execute(
        f"SELECT id, name, description, parent_id FROM {q('categories')} "
        "WHERE status = 'active' ORDER BY parent_id NULLS FIRST, id"
    )
    lines, valid_cats, sub_to_parent = [], set(), {}
    children = {}
    for c in cats:
        if c["parent_id"] is not None:
            children.setdefault(c["parent_id"], []).append(c)
    for c in cats:
        if c["parent_id"] is not None:
            continue
        valid_cats.add(c["id"])
        lines.append(f"[{c['id']}] {c['name']} — {c['description'] or ''}")
        for sub in children.get(c["id"], []):
            sub_to_parent[sub["id"]] = c["id"]
            lines.append(f"  [{sub['id']}] {sub['name']} — {sub['description'] or ''}")
    return "\n".join(lines), valid_cats, sub_to_parent


def _save_classification(
    tid: int,
    res: dict,
    valid_cats: set,
    sub_to_parent: dict,
    version: int,
    handled_by: str,
) -> tuple[int | None, int | None]:
    cat_id = res.get("category_id")
    sub_id = res.get("subcategory_id")
    if cat_id in sub_to_parent:
        cat_id, sub_id = sub_to_parent[cat_id], cat_id
    if cat_id not in valid_cats:
        cat_id = None
    if cat_id is None or sub_to_parent.get(sub_id) != cat_id:
        sub_id = None
    proposed = res.get("new_category") if cat_id is None else None
    if cat_id is None and not proposed:
        proposed = {
            "name": FALLBACK_PROPOSAL,
            "description": (res.get("issue_summary") or "")[:300],
        }

    questions = [
        q
        for q in (res.get("clarifying_questions") or [])
        if q.strip() and not q.strip().lower().startswith(NO_QUESTIONS_PREFIXES)
    ]
    title_row = execute(f"SELECT title FROM {q('tickets')} WHERE id = %s", (tid,))
    ticket_title = title_row[0]["title"] if title_row else ""
    lifecycle = compute_lifecycle(
        _get_articles(tid), has_clarifying_questions=bool(questions)
    )

    execute(
        f"""INSERT INTO {q("classifications")}
            (ticket_id, category_id, subcategory_id, category_source, problem,
             issue_summary, exam_name, clarifying_questions, operator_answer_summary,
             resolved, proposed_new, taxonomy_version, handled_by, status, attempts)
            VALUES (%s,%s,%s,'ai',%s,%s,%s,%s,%s,%s,%s,%s,%s,'done',0)
            ON CONFLICT (ticket_id) DO UPDATE SET
                category_id = EXCLUDED.category_id,
                subcategory_id = EXCLUDED.subcategory_id,
                category_source = 'ai', issue_id = NULL, refinement_id = NULL,
                problem = EXCLUDED.problem,
                issue_summary = EXCLUDED.issue_summary,
                exam_name = EXCLUDED.exam_name,
                clarifying_questions = EXCLUDED.clarifying_questions,
                operator_answer_summary = EXCLUDED.operator_answer_summary,
                resolved = EXCLUDED.resolved,
                proposed_new = EXCLUDED.proposed_new,
                taxonomy_version = EXCLUDED.taxonomy_version,
                handled_by = EXCLUDED.handled_by,
                status = 'done',
                error = NULL,
                processed_at = now()""",
        (
            tid,
            cat_id,
            sub_id,
            res.get("problem"),
            res.get("issue_summary"),
            res.get("exam_name"),
            Json(questions),
            res.get("operator_answer_summary"),
            res.get("resolved"),
            Json(proposed),
            version,
            handled_by,
        ),
    )
    execute(
        f"""UPDATE {q("tickets")} SET
            is_digital_product = %s,
            first_agent_response_at = COALESCE(%s, first_agent_response_at),
            customer_reply_to_question_at = %s,
            first_contact_resolution = %s
            WHERE id = %s""",
        (
            res["is_digital_product"]
            if isinstance(res.get("is_digital_product"), bool)
            else is_digital_product(ticket_title or "", res.get("issue_summary") or ""),
            lifecycle["first_agent_response_at"],
            lifecycle["customer_reply_to_question_at"],
            lifecycle["first_contact_resolution"],
            tid,
        ),
    )
    return cat_id, sub_id


def _check_duplicate(
    client: OllamaClient, ticket: dict, articles: list[dict]
) -> int | None:
    emk = ticket.get("emk")
    if not emk:
        return None
    days = settings.zammadai.dedup_window_days
    candidates = execute(
        f"""SELECT id, title, created_at FROM {q("tickets")}
            WHERE emk = %s AND id <> %s AND NOT is_spam
              AND created_at BETWEEN %s - INTERVAL '{int(days)} days' AND %s
            ORDER BY created_at LIMIT 3""",
        (emk, ticket["id"], ticket["created_at"], ticket["created_at"]),
    )
    if not candidates:
        return None
    conv = build_conversation(articles, max_chars=2500)
    for cand in candidates:
        cand_arts = _get_articles(cand["id"])
        cand_conv = build_conversation(cand_arts, max_chars=2500)
        logger.info("[DEDUP] #%s проверка LLM с тикетом id=%s",
                    ticket.get("number") or ticket["id"], cand["id"])
        resp = client.chat(
            system="Ты — аналитик поддержки медицинской клиники. Сравни два обращения "
            "одного пациента (один ЭМК). Дубликат (is_same_request=true) — пациент "
            "повторяет ТУ ЖЕ просьбу или жалобу без новых обстоятельств, даже если "
            "второй текст короче или менее детален (например: «как связаться с "
            "врачом Нечаевой Ольгой Сергеевной по назначению» и через 3 минуты "
            "«просьба связаться с врачом Нечаева» — это дубликат).\n"
            "НЕ дубликат (is_same_request=false), если:\n"
            "- произошло новое событие или изменились обстоятельства (пациент "
            "перенёс запись в другое отделение, снова пришёл к врачу, получил "
            "новый звонок из клиники);\n"
            "- второй запрос касается другой услуги, исследования или вопроса "
            "(жалоба на противоречие в колл-центре vs прямой вопрос «могу ли я "
            "пройти МРТ по ДМС?»);\n"
            "- пациент спрашивает что-то принципиально новое по итогам диалога.\n"
            "При сомнении выбирай false. Ответ — JSON.",
            user=f"=== ПЕРВОЕ ({cand['created_at']}) ===\n{cand_conv}\n\n"
            f"=== НОВОЕ ({ticket['created_at']}) ===\n{conv}",
            schema=DEDUP_SCHEMA,
        )
        if resp.get("is_same_request"):
            return cand["id"]
    return None


def _build_matcher() -> TemplateMatcher[tuple[int, int | None]]:
    matcher = TemplateMatcher(threshold=0.70)
    # Сравниваем переписки с переписками (первое сообщение клиента),
    # а не с короткими issue_summary
    rows = execute(
        f"""SELECT a.body_text, cl.category_id, cl.subcategory_id
            FROM {q("classifications")} cl
            JOIN {q("categories")} c ON c.id = cl.category_id
            LEFT JOIN {q("categories")} sc ON sc.id = cl.subcategory_id
            JOIN LATERAL (
                SELECT body_text FROM {q("ticket_articles")} a
                WHERE a.ticket_id = cl.ticket_id AND a.sender = 'Customer' AND NOT a.internal
                ORDER BY a.created_at LIMIT 1
            ) a ON TRUE
            WHERE cl.handled_by = 'llm' AND cl.status = 'done'
              AND c.status = 'active' AND c.parent_id IS NULL
              AND ((sc.status = 'active' AND sc.parent_id = c.id)
                   OR (cl.subcategory_id IS NULL AND NOT EXISTS (
                       SELECT 1 FROM {q("categories")} sub
                       WHERE sub.parent_id=c.id AND sub.status='active')))
            ORDER BY cl.processed_at DESC LIMIT 150"""
    )
    for r in rows:
        matcher.add_template(r["body_text"] or "", (r["category_id"], r["subcategory_id"]))
    return matcher


LK_CATEGORY = "Приложение и личный кабинет"
LK_SUBCATEGORY = "Регистрация аккаунта"


class AmbiguousTopic(ValueError):
    """В активной таксономии несколько узлов с одним именем и родителем."""


def _topic_path(
    cur, version: int | None, category: str, subcategory: str, *, digital: bool
) -> tuple[int | None, int | None]:
    """Без версии только ищем путь. Неоднозначность запрещает изменение."""
    def ensure_node(name: str, parent_id: int | None) -> int | None:
        cur.execute(
            f"""SELECT id FROM {q("categories")}
                WHERE status = 'active' AND parent_id IS NOT DISTINCT FROM %s
                  AND lower(trim(name)) = lower(%s)""",
            (parent_id, name),
        )
        rows = cur.fetchall()
        if len(rows) > 1:
            logger.warning("Неоднозначная тема «%s», требуется проверка", name)
            raise AmbiguousTopic(f"Неоднозначная тема: {name}")
        if not rows and version is None:
            return None
        if not rows:
            cur.execute(
                f"""INSERT INTO {q("categories")}
                    (name, parent_id, is_digital_product, created_version)
                    VALUES (%s, %s, %s, %s) RETURNING id""",
                (name, parent_id, digital, version),
            )
            rows = cur.fetchall()
        return rows[0]["id"]

    parent = ensure_node(category, None)
    if parent is None:
        return None, None
    child = ensure_node(subcategory, parent)
    return (parent, child) if child is not None else (None, None)


def _lk_topic(cur, version: int | None) -> tuple[int | None, int | None]:
    return _topic_path(cur, version, LK_CATEGORY, LK_SUBCATEGORY, digital=True)


def _ensure_lk_topic(version: int) -> tuple[int | None, int | None]:
    with get_conn_tx() as cur:
        try:
            return _lk_topic(cur, version)
        except AmbiguousTopic:
            return None, None


_NORMALIZED_TITLE_SQL = "lower(trim(regexp_replace(t.title, '[[:space:]]+', ' ', 'g')))"


def backfill_lk(dry_run: bool = True, limit: int = 0) -> dict:
    """Исправляет только завершённую авторазметку формы подключения ЛК."""
    version = None if dry_run else taxonomy_version()
    with get_conn_tx() as cur:
        parent, child = _lk_topic(cur, None)
        lock = "" if dry_run else "FOR UPDATE OF cl, t"
        cur.execute(
            f"""SELECT cl.ticket_id
                FROM {q("classifications")} cl
                JOIN {q("tickets")} t ON t.id = cl.ticket_id
                WHERE {_NORMALIZED_TITLE_SQL} IN %s
                  AND cl.status = 'done' AND cl.category_source = 'ai'
                  AND cl.handled_by IN ('similarity', 'llm', 'regex', 'rule')
                  AND NOT (t.is_spam OR t.is_tech OR t.is_duplicate)
                  AND (%s::int IS NULL OR cl.category_id IS DISTINCT FROM %s
                       OR cl.subcategory_id IS DISTINCT FROM %s)
                ORDER BY cl.ticket_id LIMIT %s {lock}""",
            (LK_REQUEST_TITLES, child, parent, child, limit or None),
        )
        ids = [r["ticket_id"] for r in cur.fetchall()]
        if ids and not dry_run:
            if child is None:
                parent, child = _lk_topic(cur, version)
            cur.execute(
                f"""UPDATE {q("classifications")}
                    SET category_id = %s, subcategory_id = %s, handled_by = 'regex',
                        proposed_new = NULL, exam_name = NULL, taxonomy_version = %s,
                        issue_id = NULL, refinement_id = NULL
                    WHERE ticket_id = ANY(%s)""",
                (parent, child, version, ids),
            )
            cur.execute(
                f"""UPDATE {q("tickets")} SET is_digital_product = TRUE
                    WHERE id = ANY(%s) AND NOT is_digital_product""",
                (ids,),
            )
    return {"lk_updated": len(ids), "lk_category_id": parent, "lk_subcategory_id": child}


SPAM_CATEGORY = "Служебное и спам"


def backfill_undelivered(
    dry_run: bool = True, limit: int = 0, ticket_ids: list[int] | None = None
) -> dict:
    """Общий проход для /extract и истории, включая письма без классификации."""
    version = None if dry_run else taxonomy_version()
    with get_conn_tx() as cur:
        # /extract и ручной backfill используют разные блокировки пайплайна.
        if not dry_run:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (lock_key("undelivered"),))
        parent, child = _topic_path(cur, None, SPAM_CATEGORY, RETURNED_MAIL_TITLE, digital=False)
        lock = "" if dry_run else "FOR UPDATE OF t"
        cur.execute(
            f"""SELECT t.id FROM {q("tickets")} t
                LEFT JOIN {q("classifications")} cl ON cl.ticket_id = t.id
                WHERE {_NORMALIZED_TITLE_SQL} = lower(%s)
                  AND (%s::bigint[] IS NULL OR t.id = ANY(%s))
                  AND (cl.ticket_id IS NULL OR cl.category_source = 'ai')
                  AND (NOT t.is_spam OR t.is_tech OR cl.ticket_id IS NULL
                       OR %s::int IS NULL OR cl.category_id IS DISTINCT FROM %s
                       OR cl.subcategory_id IS DISTINCT FROM %s OR cl.status <> 'done')
                ORDER BY t.id LIMIT %s {lock}""",
            (RETURNED_MAIL_TITLE, ticket_ids, ticket_ids, child, parent, child, limit or None),
        )
        ids = [row["id"] for row in cur.fetchall()]
        if ids and not dry_run:
            if child is None:
                parent, child = _topic_path(
                    cur, version, SPAM_CATEGORY, RETURNED_MAIL_TITLE, digital=False
                )
            cur.execute(
                f"""UPDATE {q("tickets")} SET is_spam = TRUE, is_tech = FALSE
                    WHERE id = ANY(%s)""",
                (ids,),
            )
            cur.execute(
                f"""INSERT INTO {q("classifications")} AS cl
                    (ticket_id, category_id, subcategory_id, handled_by, taxonomy_version, problem)
                    SELECT id, %s, %s, 'regex', %s, %s FROM unnest(%s::bigint[]) AS u(id)
                    ON CONFLICT (ticket_id) DO UPDATE SET
                        category_id = EXCLUDED.category_id, subcategory_id = EXCLUDED.subcategory_id,
                        handled_by = 'regex', taxonomy_version = EXCLUDED.taxonomy_version,
                        issue_id = NULL, refinement_id = NULL,
                        problem = EXCLUDED.problem, status = 'done', processed_at = now(),
                        proposed_new = NULL, exam_name = NULL, error = NULL, attempts = 0
                    WHERE cl.category_source = 'ai'""",
                (parent, child, version, RETURNED_MAIL_TITLE, ids),
            )
    return {"undelivered_updated": len(ids), "undelivered_category_id": parent,
            "undelivered_subcategory_id": child}


def backfill_topics(dry_run: bool, fix_resolved: bool, limit: int, scope: str) -> dict:
    result = {"updated": 0, "resolved_updated": 0, "subcategory_id": None,
              "skipped": False, "dry_run": dry_run}
    if scope in ("undelivered", "all"):
        result.update(backfill_undelivered(dry_run, limit))
    if scope in ("lk", "all"):
        result.update(backfill_lk(dry_run, limit))
    if scope in ("exam", "all"):
        exam = backfill_exam_subcategory(dry_run, fix_resolved, limit)
        result.update(exam)
        result["exam_skipped"] = exam["skipped"]
        result["skipped"] = exam["skipped"] and scope == "exam"
    return result


def _find_results_category_id() -> int | None:
    rows = execute(
        f"""SELECT id FROM {q("categories")}
            WHERE parent_id IS NULL AND status = 'active'
              AND (name ILIKE '%результат%' OR name ILIKE '%обследовани%' OR name ILIKE '%заключени%')
            ORDER BY id LIMIT 1"""
    )
    return rows[0]["id"] if rows else None


EXAM_SUBCATEGORY_NAME = "Запрос результатов на e-mail"


def _find_exam_subcategory_id() -> int | None:
    """Активная подкатегория для запросов отправки результатов на почту."""
    rows = execute(
        f"""SELECT sc.id FROM {q("categories")} sc
            LEFT JOIN {q("categories")} p ON p.id = sc.parent_id
            WHERE sc.parent_id IS NOT NULL AND sc.status = 'active'
              AND (sc.name ILIKE '%e-mail%' OR sc.name ILIKE '%email%' OR sc.name ILIKE '%почт%')
              AND (sc.name ILIKE '%результат%' OR p.name ILIKE '%результат%'
                   OR p.name ILIKE '%обследовани%')
            ORDER BY sc.id LIMIT 1"""
    )
    return rows[0]["id"] if rows else None


def _ensure_exam_subcategory(parent_id: int | None) -> int | None:
    """Находит подкатегорию запросов результатов; при отсутствии создаёт её."""
    sub_id = _find_exam_subcategory_id()
    if sub_id:
        return sub_id
    if parent_id is None:
        return None
    rows = execute(
        f"""INSERT INTO {q("categories")} (name, description, parent_id, created_version)
            VALUES (%s, %s, %s, %s) RETURNING id""",
        (
            EXAM_SUBCATEGORY_NAME,
            "Клиент просит направить результаты обследования или анализа на электронную почту",
            parent_id,
            taxonomy_version(),
        ),
    )
    logger.info("Создана подкатегория #%s «%s»", rows[0]["id"], EXAM_SUBCATEGORY_NAME)
    return rows[0]["id"]


def _resolve_exam_topic(valid_cats: set[int]) -> tuple[int | None, int | None]:
    """Запрос результатов без подходящей темы оставляем на проверку."""
    results_cat = _find_results_category_id()
    sub_id = _ensure_exam_subcategory(results_cat)
    if sub_id:
        parent_rows = execute(
            f"SELECT parent_id FROM {q('categories')} WHERE id = %s", (sub_id,)
        )
        sub_parent = parent_rows[0]["parent_id"] if parent_rows else None
        if sub_parent in valid_cats:
            return sub_parent, sub_id
    return (results_cat if results_cat in valid_cats else None), None


def backfill_exam_subcategory(
    dry_run: bool = False, fix_resolved: bool = True, limit: int = 0
) -> dict:
    """Доводка regex-разметки «Запрос результатов»: подкатегория + resolved.

    resolved=true, если в тикете был внешний ответ оператора (не internal,
    не автоответ). Валидированные значения не понижает: пересчитывает только
    строки с resolved IS NOT TRUE.
    """
    results_cat = _find_results_category_id()
    sub_id = _find_exam_subcategory_id() if dry_run else _ensure_exam_subcategory(results_cat)
    if not sub_id and not (dry_run and results_cat):
        return {
            "updated": 0, "resolved_updated": 0, "subcategory_id": None,
            "skipped": True, "dry_run": dry_run,
        }
    parent_rows = execute(
        f"SELECT parent_id FROM {q('categories')} WHERE id = %s", (sub_id,)
    )
    parent_id = parent_rows[0]["parent_id"] if parent_rows else results_cat

    conditions = "cl.subcategory_id IS NULL"
    if fix_resolved:
        conditions = f"({conditions} OR cl.resolved IS NOT TRUE)"
    limit_clause = "LIMIT %s" if limit and limit > 0 else ""
    params = (limit,) if limit and limit > 0 else ()
    rows = execute(
        f"""SELECT cl.ticket_id, cl.subcategory_id, cl.resolved
            FROM {q("classifications")} cl
            JOIN {q("tickets")} t ON t.id = cl.ticket_id
            WHERE cl.handled_by = 'regex' AND cl.exam_name IS NOT NULL
              AND COALESCE({_NORMALIZED_TITLE_SQL}, '') NOT IN %s
              AND {conditions}
            ORDER BY cl.ticket_id {limit_clause}""",
        (LK_REQUEST_TITLES, *params),
    )

    updated = resolved_updated = 0
    for r in rows:
        agent_replied = has_agent_reply(_get_articles(r["ticket_id"])) if fix_resolved else None
        need_sub = r["subcategory_id"] is None
        need_res = fix_resolved and r["resolved"] is not True and agent_replied
        if not (need_sub or need_res):
            continue
        updated += 1
        resolved_updated += int(need_res)
        if dry_run:
            continue
        execute(
            f"""UPDATE {q("classifications")} cl
                SET category_id = %s, subcategory_id = %s, resolved = %s
                WHERE cl.ticket_id = %s""",
            (parent_id, r["subcategory_id"] or sub_id,
             agent_replied if need_res else r["resolved"], r["ticket_id"]),
        )

    # Проход 2: rule-тикеты с субъектом «Запрос отправки … по email» (тело не по шаблону).
    # resolved у них уже true — достаточно проставить тему одним пакетным UPDATE.
    rule_rows = execute(
        f"""SELECT cl.ticket_id, t.title
            FROM {q("classifications")} cl
            JOIN {q("tickets")} t ON t.id = cl.ticket_id
            WHERE cl.handled_by = 'rule' AND cl.category_id IS NULL
            ORDER BY cl.ticket_id {limit_clause}""",
        params,
    )
    exam_ids = [
        r["ticket_id"] for r in rule_rows
        if EXAM_REQUEST_TITLE_RE.match((r["title"] or "").strip())
    ]
    rule_updated = len(exam_ids)
    if exam_ids and not dry_run:
        execute(
            f"""UPDATE {q("classifications")} cl
                SET category_id = %s, subcategory_id = %s, proposed_new = NULL
                WHERE cl.ticket_id = ANY(%s)""",
            (parent_id, sub_id, exam_ids),
        )

    logger.info(
        "Backfill: %d regex-классификаций обновлено (resolved: %d), rule-тикетов: %d, подкатегория #%s",
        updated, resolved_updated, rule_updated, sub_id,
    )
    return {
        "updated": updated, "resolved_updated": resolved_updated,
        "rule_updated": rule_updated,
        "subcategory_id": sub_id, "skipped": False, "dry_run": dry_run,
    }


# ---------------------------------------------------------------------------
# Обзор предложений новых тем (review-proposals + авторасширение в /process)
# ---------------------------------------------------------------------------

PROPOSALS_PER_LLM_CALL = 15
AUTO_REVIEW_LIMIT = 30  # тем за один прогон process — хвост добирается следующими прогонами
AUTO_CLUSTER_SAMPLE = 150  # тикетов хвоста «Прочее» за один прогон process
CLUSTER_MIN_TICKETS = 3  # мин. вхождений темы в выборке, чтобы рассматривать её

PROPOSAL_REVIEW_SCHEMA = {
    "type": "object",
    "properties": {
        "decisions": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "action": {"type": "string", "enum": ["create", "merge", "reject"]},
                    "category_name": {"type": "string"},
                    "description": {"type": "string"},
                    "parent": {"type": "string"},
                    "target_name": {"type": "string"},
                },
                "required": ["name", "action"],
            },
        }
    },
    "required": ["decisions"],
}


def _aggregate_proposals(min_count: int, limit: int = 0) -> list[dict]:
    """Группировка тикетов по предложенным LLM темам: 12k тикетов → десятки тем."""
    limit_clause = "LIMIT %s" if limit and limit > 0 else ""
    params: list[Any] = [FALLBACK_PROPOSAL, min_count]
    if limit and limit > 0:
        params.append(limit)
    return execute(
        f"""SELECT proposed_new->>'name' AS name,
                   max(proposed_new->>'description') AS description,
                   count(*)::int AS tickets,
                   (array_agg(issue_summary ORDER BY processed_at DESC)
                       FILTER (WHERE issue_summary IS NOT NULL))[1:3] AS samples
            FROM {q("classifications")}
            WHERE proposed_new IS NOT NULL
              AND category_id IS NULL
              AND proposed_new->>'name' <> %s
            GROUP BY proposed_new->>'name'
            HAVING count(*) >= %s
            ORDER BY count(*) DESC {limit_clause}""",
        tuple(params),
    )


def _pending_proposal_count(name: str) -> int:
    rows = execute(
        f"""SELECT count(*)::int AS c FROM {q("classifications")}
            WHERE proposed_new IS NOT NULL AND category_id IS NULL
              AND proposed_new->>'name' = %s""",
        (name,),
    )
    return rows[0]["c"] if rows else 0


def _find_category_by_name(name: str) -> dict | None:
    rows = execute(
        f"""SELECT id, name, parent_id FROM {q("categories")}
            WHERE status = 'active' AND name ILIKE %s
            ORDER BY id LIMIT 1""",
        (name.strip(),),
    )
    return rows[0] if rows else None


def _review_proposal_batch(
    client: OllamaClient, tax_text: str, proposals: list[dict]
) -> list[dict]:
    lines = []
    for i, p in enumerate(proposals, 1):
        samples = "; ".join(s for s in (p.get("samples") or []) if s) or "—"
        lines.append(
            f"{i}. «{p['name']}» — {p.get('description') or 'без описания'} "
            f"({p['tickets']} тикетов; примеры: {str(samples)[:200]})"
        )
    resp = client.chat(
        system="Ты — аналитик поддержки медицинской клиники. По списку предложений "
        "новых тем и текущей таксономии реши судьбу каждого предложения:\n"
        "- create: создать категорию (category_name — итоговое название; parent — имя "
        "существующей верхнеуровневой категории-родителя или null для верхнего уровня);\n"
        "- merge: слить в существующую категорию таксономии (target_name — её название);\n"
        "- reject: мусор, дубль или слишком узкая тема.\n"
        "Названия — короткие, конкретные, на русском, не пересекающиеся с существующими. "
        "Ответ — JSON.",
        user=f"ТАКСОНОМИЯ:\n{tax_text}\n\nПРЕДЛОЖЕНИЯ:\n" + "\n".join(lines),
        schema=PROPOSAL_REVIEW_SCHEMA,
    )
    return resp.get("decisions") or []


def _resolve_decision_target(
    decision: dict, created_lower: set[str], dry_run: bool
) -> dict | None:
    """-> {id, name, parent_id, created} или None (не применимо)."""
    if decision["action"] == "merge":
        node = _find_category_by_name(decision.get("target_name") or decision["name"])
        return {**node, "created": False} if node else None
    cat_name = (decision.get("category_name") or decision["name"]).strip()
    existing = _find_category_by_name(cat_name)
    if existing:
        return {**existing, "created": False}
    if cat_name.lower() in created_lower:
        return None  # в этом прогоне уже создаём такую
    if dry_run:
        return {"id": None, "name": cat_name, "parent_id": None, "created": True}
    parent_name = (decision.get("parent") or "").strip()
    parent_id = None
    if parent_name:
        parent = _find_category_by_name(parent_name)
        if parent and parent["parent_id"] is None:
            parent_id = parent["id"]
        else:
            logger.warning(
                "Родитель «%s» не найден — «%s» будет создана верхнеуровневой",
                parent_name, cat_name,
            )
    row = execute(
        f"""INSERT INTO {q("categories")} (name, description, parent_id, created_version)
            VALUES (%s, %s, %s, %s) RETURNING id""",
        (cat_name, decision.get("description") or None, parent_id, taxonomy_version()),
    )
    return {"id": row[0]["id"], "name": cat_name, "parent_id": parent_id, "created": True}


def _repoint_proposal(name: str, target: dict) -> None:
    cat_id = target["parent_id"] or target["id"]
    sub_id = target["id"] if target["parent_id"] else None
    execute(
        f"""UPDATE {q("classifications")} SET
            category_id = %s, subcategory_id = %s, proposed_new = NULL
            WHERE proposed_new IS NOT NULL AND category_id IS NULL
              AND proposed_new->>'name' = %s""",
        (cat_id, sub_id, name),
    )


def _apply_proposal_decisions(decisions: list[dict], dry_run: bool) -> dict:
    counters = {"created": 0, "merged": 0, "rejected": 0, "skipped": 0, "tickets_updated": 0}
    created_lower: set[str] = set()
    applied: list[dict] = []
    for d in decisions:
        name = (d.get("name") or "").strip()
        action = d.get("action")
        if not name or action not in ("create", "merge", "reject"):
            continue
        pending = _pending_proposal_count(name)
        if not pending:
            counters["skipped"] += 1
            continue
        if action == "reject":
            counters["rejected"] += 1
            if not dry_run:
                execute(
                    f"UPDATE {q('classifications')} SET proposed_new = NULL "
                    "WHERE proposed_new IS NOT NULL AND category_id IS NULL "
                    "AND proposed_new->>'name' = %s",
                    (name,),
                )
            counters["tickets_updated"] += pending
            applied.append({"name": name, "action": "reject", "tickets": pending})
            continue
        target = _resolve_decision_target(d, created_lower, dry_run)
        if target is None:
            counters["skipped"] += 1
            continue
        if target["created"]:
            counters["created"] += 1
            created_lower.add(target["name"].lower())
        else:
            counters["merged"] += 1
        if not dry_run:
            _repoint_proposal(name, target)
        counters["tickets_updated"] += pending
        applied.append({
            "name": name, "action": action, "category": target["name"],
            "category_id": target["id"], "tickets": pending,
        })
    return {"counters": counters, "applied": applied}


def _sample_uncategorized_llm(sample_size: int) -> list[dict]:
    """Случайная выборка классифицированных LLM, но не размещённых по категориям тикетов."""
    return execute(
        f"""SELECT cl.ticket_id, cl.issue_summary, cl.problem
            FROM {q("classifications")} cl
            JOIN {q("tickets")} t ON t.id = cl.ticket_id
            WHERE cl.category_id IS NULL
              AND cl.handled_by = 'llm'
              AND NOT t.is_spam AND NOT t.is_tech AND NOT t.is_duplicate
            ORDER BY random() LIMIT %s""",
        (sample_size,),
    )


def _extract_themes(client: OllamaClient, rows: list[dict]) -> dict[str, dict]:
    """LLM формулирует суть каждого обращения фразой; агрегация фраз в темы."""
    themes: dict[str, dict] = {}
    for i in range(0, len(rows), PROPOSALS_PER_LLM_CALL):
        batch = rows[i : i + PROPOSALS_PER_LLM_CALL]
        text = "\n\n".join(
            f"=== {r['ticket_id']} ===\n{(r.get('issue_summary') or r.get('problem') or '').strip()}"
            for r in batch
        )
        if not text.strip():
            continue
        resp = client.chat(
            system="Ты — аналитик поддержки. Сформулируй суть проблемы клиента в каждом "
            "обращении одной короткой фразой (до 12 слов).",
            user=text,
            schema=ISSUE_SCHEMA,
        )
        for item in resp.get("issues") or []:
            tid, phrase = item.get("ticket_id"), (item.get("issue") or "").strip()
            if not tid or not phrase:
                continue
            key = phrase.lower()
            entry = themes.setdefault(key, {"name": phrase, "tickets": [], "samples": []})
            entry["tickets"].append(tid)
            if len(entry["samples"]) < 3:
                entry["samples"].append(phrase)
    return themes


def _repoint_tickets(ticket_ids: list[int], target: dict) -> None:
    cat_id = target["parent_id"] or target["id"]
    sub_id = target["id"] if target["parent_id"] else None
    execute(
        f"""UPDATE {q("classifications")} SET
            category_id = %s, subcategory_id = %s, proposed_new = NULL
            WHERE ticket_id = ANY(%s) AND category_id IS NULL""",
        (cat_id, sub_id, list(ticket_ids)),
    )


def _apply_cluster_decisions(
    decisions: list[dict], themes: dict[str, dict], dry_run: bool
) -> dict:
    counters = {"created": 0, "merged": 0, "rejected": 0, "skipped": 0, "tickets_updated": 0}
    created_lower: set[str] = set()
    applied: list[dict] = []
    by_key = {k: t for k, t in themes.items()}
    for d in decisions:
        name = (d.get("name") or "").strip()
        action = d.get("action")
        theme = by_key.get(name.lower())
        if theme is None or action not in ("create", "merge", "reject"):
            counters["skipped"] += 1
            continue
        if action == "reject":
            counters["rejected"] += 1  # тикеты остаются неклассифицированными
            continue
        target = _resolve_decision_target(d, created_lower, dry_run)
        if target is None:
            counters["skipped"] += 1
            continue
        if target["created"]:
            counters["created"] += 1
            created_lower.add(target["name"].lower())
        else:
            counters["merged"] += 1
        if not dry_run:
            _repoint_tickets(theme["tickets"], target)
        counters["tickets_updated"] += len(theme["tickets"])
        applied.append({
            "theme": theme["name"], "action": action,
            "category": target["name"], "tickets": len(theme["tickets"]),
        })
    return {"counters": counters, "applied": applied}


def _cluster_uncategorized(
    client: OllamaClient, tax_text: str, sample_size: int, dry_run: bool
) -> dict:
    """Кластеризация хвоста «Прочее (требует разметки)» в темы таксономии."""
    rows = _sample_uncategorized_llm(sample_size)
    result = {
        "sampled": len(rows), "themes": 0, "created": 0, "merged": 0,
        "rejected": 0, "skipped": 0, "tickets_updated": 0, "changes": [],
    }
    if not rows:
        return result
    themes = _extract_themes(client, rows)
    eligible = {k: t for k, t in themes.items() if len(t["tickets"]) >= CLUSTER_MIN_TICKETS}
    proposals = [
        {"name": t["name"], "description": None, "tickets": len(t["tickets"]), "samples": t["samples"]}
        for t in eligible.values()
    ]
    result["themes"] = len(proposals)
    if not proposals:
        return result
    for i in range(0, len(proposals), PROPOSALS_PER_LLM_CALL):
        batch = proposals[i : i + PROPOSALS_PER_LLM_CALL]
        try:
            decisions = _review_proposal_batch(client, tax_text, batch)
        except Exception as e:
            logger.error("Кластеризация хвоста (батч %d): %s",
                         i // PROPOSALS_PER_LLM_CALL, e)
            continue
        outcome = _apply_cluster_decisions(decisions, eligible, dry_run)
        for k in ("created", "merged", "rejected", "skipped", "tickets_updated"):
            result[k] += outcome["counters"][k]
        result["changes"].extend(outcome["applied"])
    result["changes"] = result["changes"][:50]
    logger.info(
        "Кластеризация хвоста: выборка %d, тем %d, создано %d, слито %d, тикетов %d",
        result["sampled"], result["themes"], result["created"],
        result["merged"], result["tickets_updated"],
    )
    return result


def review_proposals(
    min_count: int = 1,
    dry_run: bool = False,
    limit: int = 0,
    llm_delay: float | None = None,
    client: OllamaClient | None = None,
    ocfg=None,
    cluster_sample: int = 0,
) -> dict:
    """Разбор накопленных предложений новых тем + опционально кластеризация хвоста «Прочее»."""
    if ocfg is None:
        ocfg = settings.ollama.model_copy()
        if llm_delay is not None:
            ocfg.delay = llm_delay

    proposals = _aggregate_proposals(min_count, limit)
    result = {
        "reviewed": len(proposals), "created": 0, "merged": 0, "rejected": 0,
        "skipped": 0, "tickets_updated": 0, "dry_run": dry_run, "changes": [],
    }

    tax_text, _, _ = _taxonomy_text()
    if client is None:
        client = OllamaClient(ocfg, rate_limit_table=q("meta"))
    for i in range(0, len(proposals), PROPOSALS_PER_LLM_CALL):
        batch = proposals[i : i + PROPOSALS_PER_LLM_CALL]
        try:
            decisions = _review_proposal_batch(client, tax_text, batch)
        except Exception as e:
            logger.error("Обзор предложений таксономии (батч %d): %s",
                         i // PROPOSALS_PER_LLM_CALL, e)
            continue
        outcome = _apply_proposal_decisions(decisions, dry_run)
        for k in ("created", "merged", "rejected", "skipped", "tickets_updated"):
            result[k] += outcome["counters"][k]
        result["changes"].extend(outcome["applied"])

    created_total = result["created"]
    if cluster_sample and cluster_sample > 0:
        cluster = _cluster_uncategorized(client, tax_text, cluster_sample, dry_run)
        result["cluster"] = cluster
        created_total += cluster["created"]

    if created_total and not dry_run:
        version = bump_version()
        execute(
            f"INSERT INTO {q('taxonomy_log')} (version, action, details) VALUES (%s, %s, %s)",
            (version, "proposals_applied", Json({
                "created": result["created"], "merged": result["merged"],
                "cluster_created": (result.get("cluster") or {}).get("created", 0),
                "tickets_updated": result["tickets_updated"],
            })),
        )
    result["changes"] = result["changes"][:50]
    logger.info(
        "Обзор предложений: %d тем, создано %d, слито %d, отклонено %d, тикетов обновлено %d",
        result["reviewed"], result["created"], result["merged"],
        result["rejected"], result["tickets_updated"],
    )
    return result


def _check_exam_duplicate(
    emk: str | None, exam_name: str, ticket_id: int, created_at
) -> int | None:
    """Детерминированный дубликат запроса результатов: тот же ЭМК + то же исследование."""
    if not emk:
        return None
    days = settings.zammadai.dedup_window_days
    rows = execute(
        f"""SELECT t.id FROM {q("tickets")} t
            JOIN {q("classifications")} cl ON cl.ticket_id = t.id
            WHERE t.emk = %s AND t.id <> %s
              AND lower(cl.exam_name) = lower(%s)
              AND t.created_at BETWEEN %s - INTERVAL '{int(days)} days' AND %s
            ORDER BY t.created_at LIMIT 1""",
        (emk, ticket_id, exam_name, created_at, created_at),
    )
    return rows[0]["id"] if rows else None


def _classify_with_llm(client: OllamaClient, tax_text: str, conv: str) -> dict:
    return client.chat(
        system="Ты — аналитик поддержки медицинской клиники. Классифицируй обращение "
        "по таксономии (category_id — верхнеуровневая категория). Выбери самую точную "
        "подходящую подкатегорию этой категории в subcategory_id. Если подкатегория "
        "не подходит или информации мало, верни null, сохрани категорию и подробно "
        "укажи отличительные признаки проблемы в issue_summary. Дай ярлык "
        "проблемы в формулировке клиента (problem), суть (issue_summary), "
        "название исследования (exam_name или null), уточняющие вопросы "
        "оператора, итоговый ответ и resolved.\n"
        "Отдельно определи is_digital_product — относится ли обращение к "
        "цифровым продуктам клиники (мобильное приложение, личный кабинет, "
        "сайт, онлайн-оплата):\n"
        "- TRUE: баги и ошибки в приложении/ЛК (не отображается результат, "
        "оплаченная услуга или запись, сбой, вылет, не работает кнопка); "
        "проблемы с функционалом (не могу войти, зарегистрироваться, "
        "восстановить пароль, записаться или оплатить через приложение/сайт); "
        "пациент не может найти нужный раздел или данные в приложении; "
        "вопросы и предложения по развитию функционала (Feature Request).\n"
        "- FALSE: чисто медицинские вопросы; просьба направить готовые результаты "
        "обследования на электронную почту; уточнение сроков готовности результатов; "
        "запрос справок/чеков; ДМС и страховые вопросы; жалобы на персонал или очередь; "
        "ЭЛН на Госуслугах. ВАЖНО: упоминание личного кабинета или приложения как "
        "источника данных — НЕ признак цифрового продукта, если в работе самого "
        "приложения/ЛК нет ошибки или сбоя (например: «где мой анализ?» — FALSE, "
        "а «сдал анализ неделю назад, в приложении результат не отображается, хотя "
        "в регистратуре сказали, что готов» — TRUE).",
        user=f"ТАКСОНОМИЯ:\n{tax_text}\n\nПЕРЕПИСКА:\n{conv}",
        schema=CLASSIFY_SCHEMA,
    )



def _mark_duplicate(tid: int, dup_of: int) -> None:
    execute(
        f"UPDATE {q('tickets')} SET is_duplicate = TRUE, duplicate_of = %s WHERE id = %s",
        (dup_of, tid),
    )
    execute(
        f"""INSERT INTO {q("classifications")}
            (ticket_id, category_id, subcategory_id, problem, issue_summary, status, handled_by)
            SELECT %s, cl.category_id, cl.subcategory_id, 'Дубликат обращения', %s, 'done', 'duplicate'
            FROM {q("classifications")} cl WHERE cl.ticket_id = %s
            ON CONFLICT (ticket_id) DO UPDATE SET
                category_id = EXCLUDED.category_id, subcategory_id = EXCLUDED.subcategory_id,
                issue_id = NULL, refinement_id = NULL,
                status = 'done', handled_by = 'duplicate',
                issue_summary = EXCLUDED.issue_summary, processed_at = now()""",
        (tid, f"Дубликат тикета {dup_of}", dup_of),
    )


class _BatchProgress:
    """Один итог на каждый тикет. Потоки завершаются в произвольном порядке."""

    def __init__(self, total: int, dry_run: bool):
        self.lock = Lock()
        self.stats = {
            "total": total, "processed": 0, "by_llm": 0, "by_similarity": 0,
            "by_regex": 0, "by_rule": 0, "duplicates": 0, "skipped": 0,
            "errors": 0, "dry_run": dry_run, "stopped": False,
        }

    def finish(self, ticket: dict, counter: str, detail: str) -> None:
        with self.lock:
            stats = self.stats
            stats[counter] += 1
            stats["processed"] += 1
            done, total = stats["processed"], stats["total"]
            method = {"duplicates": "DUPLICATE", "errors": "ERROR", "skipped": "SKIP"}.get(
                counter, counter.removeprefix("by_").upper()
            )
            log = logger.error if counter == "errors" else logger.info
            log(
                "%s[%s] #%s (id=%s) → %s",
                "[DRY RUN] " if stats["dry_run"] else "", method,
                ticket.get("number") or ticket["id"], ticket["id"], detail,
            )
            logger.info(
                "[PROGRESS] %d/%d (%.1f%%) | LLM=%d | regex=%d | similarity=%d | "
                "rule=%d | дубли=%d | пропуски=%d | ошибки=%d",
                done, total, 100 * done / total, stats["by_llm"], stats["by_regex"],
                stats["by_similarity"], stats["by_rule"], stats["duplicates"],
                stats["skipped"], stats["errors"],
            )


def _record_classification_error(tid: int, error: Exception) -> None:
    execute(
        f"""INSERT INTO {q("classifications")} (ticket_id, status, error, attempts)
            VALUES (%s, 'error', %s, 1)
            ON CONFLICT (ticket_id) DO UPDATE SET
                status = 'error', error = EXCLUDED.error,
                attempts = {q("classifications")}.attempts + 1""",
        (tid, str(error)[:500]),
    )


def process_batch(
    limit: int = 50,
    dry_run: bool = False,
    llm_delay: float | None = None,
    ignore_subjects: str | None = None,
    since_date: date | None = None,
    concurrency: int | None = None,
) -> dict:
    cfg = settings.zammadai.model_copy()
    ocfg = settings.ollama.model_copy()
    if llm_delay is not None:
        ocfg.delay = llm_delay
    if concurrency is not None:
        ocfg.concurrency = max(1, concurrency)
    if ignore_subjects is not None:
        cfg.ignore_subjects = ignore_subjects

    if not dry_run:
        set_meta("stop_requested", "0")
    tax_text, valid_cats, sub_to_parent = _taxonomy_text()
    if not valid_cats:
        raise RuntimeError("Таксономия в zammad_ai.categories пуста")

    effective_since = since_date or (
        date.fromisoformat(cfg.classify_since_date) if cfg.classify_since_date else None
    )
    date_filter = "AND t.created_at::date >= %s" if effective_since else ""
    limit_clause = "LIMIT %s" if limit and limit > 0 else ""
    params = []
    if effective_since:
        params.append(effective_since)
    if limit and limit > 0:
        params.append(limit)
    rows = execute(
        f"""SELECT t.* FROM {q("tickets")} t
            LEFT JOIN {q("classifications")} cl ON cl.ticket_id = t.id
            WHERE t.articles_fetched AND NOT t.is_spam AND NOT t.is_tech
              AND (cl.ticket_id IS NULL OR (cl.status = 'error' AND cl.attempts < 3)
                   OR t.updated_at > cl.processed_at)
              {date_filter}
            ORDER BY t.created_at DESC {limit_clause}""",
        tuple(params),
    )

    client = OllamaClient(ocfg, rate_limit_table=q("meta"))
    matcher = _build_matcher()
    lk_topic = None
    version = taxonomy_version()
    progress = _BatchProgress(len(rows), dry_run)
    stats = progress.stats
    names = {
        row["id"]: row["name"]
        for row in execute(f"SELECT id, name FROM {q('categories')} WHERE status = 'active'")
    }

    ignored = _split_patterns(cfg.ignore_subjects)

    logger.info("Process: выбрано %d тикетов (since=%s, limit=%s, workers=%s, delay=%s)",
                len(rows), effective_since, limit, ocfg.concurrency, ocfg.delay)
    workers = max(1, ocfg.concurrency)
    # Оставляем соединения для pipeline_lock и основного цикла.
    writers = Semaphore(max(1, settings.db.maxconn - 2))

    def topic(pair: tuple | None) -> str:
        if not pair or pair[0] is None:
            return "без категории"
        return " → ".join(names.get(i, f"id={i}") for i in pair if i is not None)

    def classify_and_save(ticket: dict, conversation: str, cats: set, parents: dict) -> None:
        tid = ticket["id"]
        logger.info("[LLM] #%s (id=%s) начало классификации", ticket.get("number") or tid, tid)
        try:
            result = _classify_with_llm(client, tax_text, conversation)
            with writers:
                pair = _save_classification(tid, result, cats, parents, version, "llm")
        except Exception as exc:
            progress.finish(ticket, "errors", f"LLM / сохранение: {type(exc).__name__}")
            with writers:
                _record_classification_error(tid, exc)
            return
        progress.finish(ticket, "by_llm", topic(pair))

    def prepare(t: dict) -> str | None:
        """Обработать правила синхронно или вернуть переписку для LLM."""
        nonlocal lk_topic
        tid = t["id"]
        articles = _get_articles(tid)
        if parse_lk_connect(t["title"] or ""):
            if not dry_run:
                if lk_topic is None:
                    lk_topic = _ensure_lk_topic(version)
                    parent, child = lk_topic
                    if parent is not None and child is not None:
                        valid_cats.add(parent)
                        sub_to_parent[child] = parent
                        names.update({parent: LK_CATEGORY, child: LK_SUBCATEGORY})
                cat_id, sub_id = lk_topic
                pair = _save_classification(
                    tid,
                    {
                        "category_id": cat_id,
                        "subcategory_id": sub_id,
                        "problem": "Заявка на подключение личного кабинета",
                        "issue_summary": "Пациент просит подключить личный кабинет (регистрация аккаунта)",
                        "exam_name": None,
                        "clarifying_questions": [],
                        "operator_answer_summary": "",
                        "is_digital_product": True,
                        "resolved": has_agent_reply(articles),
                    },
                    valid_cats,
                    sub_to_parent,
                    version,
                    "regex",
                )
            progress.finish(t, "by_regex", f"{LK_CATEGORY} → {LK_SUBCATEGORY}" if dry_run else topic(pair))
            return None

        conv = build_conversation(articles, max_chars=ocfg.max_conv_chars)
        if not conv:
            progress.finish(t, "skipped", "пустая переписка")
            return None

        # Шаблон «Запрос отправки обследования по email» — полностью без LLM
        cust_msgs = [
            strip_external_warning(a["body_text"] or "").strip()
            for a in articles
            if a["sender"] == "Customer"
            and not a.get("internal")
            and not is_auto_reply(a.get("body_text") or "")
        ]
        exam_req = parse_exam_request(t["title"] or "", cust_msgs)
        if exam_req:
            if not dry_run:
                dup_of = _check_exam_duplicate(
                    exam_req["emk"], exam_req["exam"], tid, t["created_at"]
                )
                if dup_of:
                    _mark_duplicate(tid, dup_of)
                    progress.finish(t, "duplicates", f"дубликат id={dup_of}")
                    return None
                cat_ref, sub_ref = _resolve_exam_topic(valid_cats)
                if sub_ref and cat_ref in valid_cats:
                    sub_to_parent[sub_ref] = cat_ref
                    names.setdefault(sub_ref, EXAM_SUBCATEGORY_NAME)
                pair = _save_classification(
                    tid,
                    {
                        "category_id": cat_ref,
                        "subcategory_id": sub_ref,
                        "problem": f"Запрос результатов: {exam_req['exam']}",
                        "issue_summary": f"Клиент просит направить результаты обследования "
                        f"«{exam_req['exam']}» от {exam_req['exam_date']} на email",
                        "exam_name": exam_req["exam"],
                        "clarifying_questions": [],
                        "operator_answer_summary": "",
                        "resolved": has_agent_reply(articles),
                    },
                    valid_cats,
                    sub_to_parent,
                    version,
                    "regex",
                )
            progress.finish(t, "by_regex", EXAM_SUBCATEGORY_NAME if dry_run else topic(pair))
            return None

        # Форма «Запрос отправки … по email» по субъекту, но тело не по шаблону
        # (старые версии формы, переписка) — тема однозначная, LLM не нужна
        if EXAM_REQUEST_TITLE_RE.match((t["title"] or "").strip()):
            if not dry_run:
                cat_ref, sub_ref = _resolve_exam_topic(valid_cats)
                if sub_ref and cat_ref in valid_cats:
                    sub_to_parent[sub_ref] = cat_ref
                    names.setdefault(sub_ref, EXAM_SUBCATEGORY_NAME)
                pair = _save_classification(
                    tid,
                    {
                        "category_id": cat_ref,
                        "subcategory_id": sub_ref,
                        "problem": "Запрос отправки результатов по email",
                        "issue_summary": (t["title"] or "").strip()[:250],
                        "exam_name": None,
                        "clarifying_questions": [],
                        "operator_answer_summary": "",
                        "resolved": has_agent_reply(articles),
                    },
                    valid_cats,
                    sub_to_parent,
                    version,
                    "regex",
                )
            progress.finish(t, "by_regex", EXAM_SUBCATEGORY_NAME if dry_run else topic(pair))
            return None

        if matches_any(t["title"] or "", ignored):
            if not dry_run:
                _save_classification(
                    tid,
                    {
                        "category_id": None,
                        "subcategory_id": None,
                        "problem": "Игнорируемое техническое письмо",
                        "issue_summary": "Письмо из списка игнорируемых",
                        "exam_name": None,
                        "clarifying_questions": [],
                        "operator_answer_summary": "",
                        "resolved": True,
                    },
                    valid_cats,
                    sub_to_parent,
                    version,
                    "rule",
                )
            progress.finish(t, "by_rule", "совпадение с ignore_subjects")
            return None

        dup_of = None
        if not dry_run:
            try:
                dup_of = _check_duplicate(client, t, articles)
            except Exception as e:
                logger.warning("[DEDUP] #%s (id=%s) ошибка проверки LLM: %s",
                               t.get("number") or tid, tid, type(e).__name__)
        if dup_of:
            _mark_duplicate(tid, dup_of)
            progress.finish(t, "duplicates", f"дубликат id={dup_of}")
            return None

        match = matcher.match(cust_msgs[0]) if cust_msgs else None
        if match:
            pair, _, score = match
            cat_id, sub_id = pair
            if not dry_run:
                pair = _save_classification(
                    tid,
                    {
                        "category_id": cat_id,
                        "subcategory_id": sub_id,
                        "problem": conv[:80],
                        "issue_summary": conv[:250],
                        "exam_name": None,
                        "clarifying_questions": [],
                        "operator_answer_summary": "",
                        "resolved": True,
                    },
                    valid_cats,
                    sub_to_parent,
                    version,
                    "similarity",
                )
            progress.finish(t, "by_similarity", f"{topic(pair)} ({score:.0%})")
            return None

        if dry_run:
            progress.finish(t, "by_llm", "потребуется классификация")
            return None

        return conv

    pending = set()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for index, t in enumerate(rows):
            if len(pending) >= workers:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    future.result()
            if get_meta("stop_requested") == "1":
                logger.warning("Process остановлен по запросу /stop, отправлено %d тикетов", index)
                stats["stopped"] = True
                break
            try:
                conv = prepare(t)
            except Exception as exc:
                progress.finish(t, "errors", f"подготовка / правила: {type(exc).__name__}")
                if not dry_run:
                    _record_classification_error(t["id"], exc)
                continue
            if conv is not None:
                pending.add(pool.submit(
                    classify_and_save, t, conv, valid_cats.copy(), sub_to_parent.copy()
                ))

        for future in pending:
            future.result()

    # Авторасширение таксономии: разбираем накопленные предложения новых тем.
    # Идёт в конце прогона, только если он не dry-run и не остановлен по /stop.
    if not dry_run and not stats.get("stopped"):
        logger.info("Process: классификация завершена, проверка предложений таксономии")
        try:
            growth = review_proposals(
                min_count=cfg.taxonomy_autogrow_min_count,
                dry_run=False,
                limit=AUTO_REVIEW_LIMIT,
                client=client,
                ocfg=ocfg,
                cluster_sample=AUTO_CLUSTER_SAMPLE,
            )
            stats["taxonomy_growth"] = {
                k: growth[k]
                for k in ("reviewed", "created", "merged", "rejected", "tickets_updated")
            }
            if growth.get("cluster"):
                stats["taxonomy_growth"]["cluster"] = {
                    k: growth["cluster"][k]
                    for k in ("sampled", "themes", "created", "merged", "tickets_updated")
                }
        except Exception as e:
            logger.error("Авторасширение таксономии по предложениям: %s", e)
            stats["taxonomy_growth"] = {"error": str(e)[:300]}

    logger.info("Process завершён: %d/%d, LLM=%d, regex=%d, similarity=%d, rule=%d, "
                "дублей=%d, пропусков=%d, ошибок=%d", stats["processed"], stats["total"],
                stats["by_llm"], stats["by_regex"], stats["by_similarity"], stats["by_rule"],
                stats["duplicates"], stats["skipped"], stats["errors"])
    return stats


def sync_to_zammad(limit: int = 100, enabled: bool | None = None) -> dict:
    cfg = settings.zammadai.model_copy()
    if enabled is not None:
        cfg.write_enabled = enabled
    write_allowed = cfg.write_enabled

    rows = execute(
        f"""SELECT t.id, t.is_digital_product, t.is_spam, t.is_tech, t.is_duplicate,
                   t.raw, cl.category_id, c.zammad_type, c.zammad_root_cause,
                   c.zammad_root_cause_subitem
            FROM {q("tickets")} t
            JOIN {q("classifications")} cl ON cl.ticket_id = t.id AND cl.status = 'done'
            LEFT JOIN {q("categories")} c ON c.id = cl.category_id
            WHERE t.zammad_synced_at IS NULL
            ORDER BY t.id LIMIT %s""",
        (limit,),
    )

    zc = ZammadClient() if write_allowed else None
    updated = tags_added = errors = 0

    for row in rows:
        tid = row["id"]
        raw = row["raw"] or {}
        tags = []
        if row["is_digital_product"]:
            tags.append(cfg.digital_products_tag)
        if row["is_spam"]:
            tags.append(cfg.spam_tag)
        if row["is_tech"]:
            tags.append(cfg.tech_messages_tag)
        if row["is_duplicate"]:
            tags.append(cfg.duplicate_tag)

        # Не перезаписываем поля, заданные оператором вручную
        fields: dict = {}
        if not raw.get("type") and row["zammad_type"]:
            fields["type"] = row["zammad_type"]
        if not raw.get("root_cause") and row["zammad_root_cause"]:
            fields["root_cause"] = row["zammad_root_cause"]
        if not raw.get("root_cause_subitem") and row["zammad_root_cause_subitem"]:
            fields["root_cause_subitem"] = row["zammad_root_cause_subitem"]

        if write_allowed and zc:
            try:
                if fields:
                    zc.update_ticket_fields(tid, fields)
                    updated += 1
                for tag in tags:
                    zc.add_tag(tid, tag)
                    tags_added += 1
            except Exception as e:
                logger.error("Синхронизация тикета %s в Zammad: %s", tid, e)
                errors += 1
                continue
        execute(
            f"UPDATE {q('tickets')} SET zammad_synced_at = now() WHERE id = %s", (tid,)
        )

    return {
        "eligible": len(rows),
        "updated": updated if write_allowed else len(rows),
        "tags_added": tags_added,
        "dry_run": not write_allowed,
        "errors": errors,
    }


def monitor(
    alerts_enabled: bool | None = None,
    bitrix_base_url: str | None = None,
    bitrix_token: str | None = None,
    bitrix_chat_id: str | None = None,
    send_test: bool = False,
) -> dict:
    from app.zammad_ai.incidents import detect_tech_incidents

    bcfg = settings.bitrix.model_copy()
    if alerts_enabled is not None:
        bcfg.alerts_enabled = alerts_enabled
    if bitrix_base_url is not None:
        bcfg.base_url = bitrix_base_url
    if bitrix_token is not None:
        bcfg.token = bitrix_token
    if bitrix_chat_id is not None:
        bcfg.chat_id = bitrix_chat_id
    if send_test:
        send_notification(
            "✅ Zammad AI: тестовый алерт из Airflow/API — связь с Bitrix24 работает",
            bcfg,
        )

    hours = bcfg.window_hours
    current = execute(
        f"""SELECT count(*) FILTER (WHERE NOT is_spam AND NOT is_tech) AS total,
                   count(*) FILTER (WHERE is_tech) AS tech
            FROM {q("tickets")}
            WHERE created_at >= now() - INTERVAL '{int(hours)} hours'"""
    )[0]
    baseline = (
        execute(
            f"""SELECT count(*)::float / (7 * {int(hours)}) AS avg_per_window
            FROM {q("tickets")}
            WHERE created_at BETWEEN now() - INTERVAL '7 days' AND now() - INTERVAL '{int(hours)} hours'
              AND NOT is_spam AND NOT is_tech"""
        )[0]["avg_per_window"]
        or 0.0
    )

    total = current["total"]
    tech = current["tech"]
    alerts: list[str] = []
    spike_ratio = total / baseline if baseline > 0 else 0.0

    candidates: list[tuple[str, str]] = []
    if total >= bcfg.spike_min_count and spike_ratio >= bcfg.spike_ratio:
        candidates.append(
            (
                "spike_total",
                f"⚠️ Аномалия Zammad: за {hours} ч {total} обращений "
                f"(среднее за такой же интервал {baseline:.1f}, ×{spike_ratio:.1f})",
            )
        )
    # Массовые технические инциденты за короткое окно (3 ч) и за сутки (24 ч)
    for win in {int(hours), 24}:
        candidates.extend(
            detect_tech_incidents(hours=win, min_count=bcfg.tech_incident_threshold)
        )

    sent = 0
    for key, message in candidates:
        recent = execute(
            f"""SELECT 1 FROM {q("alerts_log")} WHERE alert_key = %s
                AND sent_at >= now() - INTERVAL '{int(bcfg.cooldown_hours)} hours'""",
            (key,),
        )
        if recent:
            continue
        if bcfg.alerts_enabled:
            try:
                send_notification(message, bcfg)
            except Exception as e:
                logger.error("Не удалось отправить алерт в Bitrix24: %s", e)
                continue
        execute(
            f"INSERT INTO {q('alerts_log')} (alert_key, message) VALUES (%s, %s)",
            (key, message),
        )
        alerts.append(message)
        sent += 1

    return {
        "window_hours": hours,
        "tickets_in_window": total,
        "baseline_avg": round(baseline, 1),
        "tech_in_window": tech,
        "alerts_sent": sent,
        "alerts": alerts,
    }
