"""Детерминированный детектор массовых технических инцидентов (без LLM).

Ловит всплески баунсов и системных писем по маскам темы/тела и вытаскивает
из текста отказавший почтовый хост, чтобы алерт был actionable для ИТ.
"""
import re
from collections import Counter

from app.config.logger import get_logger
from app.config.settings import settings
from app.zammad_ai.db import execute, q

logger = get_logger(__name__)

BOUNCE_HOST_RES = [
    re.compile(r"mail system at host\s+([\w.-]+)", re.I),
    re.compile(r"connect to\s+([\w.-]+)\[", re.I),
    re.compile(r"host\s+([\w.-]+)\s+said", re.I),
    re.compile(r"550\s+[\d.]+\s+([\w.-]+\.[a-z]{2,})", re.I),
]

BOUNCE_HINT_RE = re.compile(
    r"undelivered mail|недоставленн|mailer-daemon|delivery status notification|"
    r"this is the mail system at host|message could not be delivered|"
    r"connection timed out|mailbox is almost full",
    re.I,
)


def extract_bounce_host(body: str) -> str | None:
    sample = (body or "")[:2000]
    for pattern in BOUNCE_HOST_RES:
        m = pattern.search(sample)
        if m:
            return m.group(1).rstrip(".").lower()
    return None


def is_bounce_text(title: str, body: str = "") -> bool:
    return bool(BOUNCE_HINT_RE.search(f"{title}\n{(body or '')[:1000]}"))


def detect_tech_incidents(hours: int = 24, min_count: int = 20) -> list[tuple[str, str]]:
    """Возвращает список (alert_key, message) по массовым техническим сбоям."""
    rows = execute(
        f"""SELECT t.id, t.title, a.body_text, t.created_at
            FROM {q("tickets")} t
            LEFT JOIN LATERAL (
                SELECT body_text FROM {q("ticket_articles")} a
                WHERE a.ticket_id = t.id AND a.sender IN ('Customer', 'Agent', 'System')
                ORDER BY a.created_at LIMIT 1
            ) a ON TRUE
            WHERE t.created_at >= now() - INTERVAL '{int(hours)} hours'
              AND (t.is_tech OR t.title ~* 'undelivered mail|недоставленн|mailer-daemon|delivery status')""",
    )
    if not rows:
        return []

    by_host: Counter[str] = Counter()
    by_title: Counter[str] = Counter()
    for r in rows:
        host = extract_bounce_host(r["body_text"] or "") or "неизвестный хост"
        by_host[host] += 1
        by_title[r["title"] or "(без темы)"] += 1

    top_host, host_cnt = by_host.most_common(1)[0]
    top_title, title_cnt = by_title.most_common(1)[0]
    total = len(rows)
    if total < min_count and host_cnt < min_count:
        return []

    msg = (
        f"🚨 Массовый сбой доставки писем в Zammad: **{total}** технических писем "
        f"за последние {hours} ч.\n"
        f"• Основная тема: «{top_title}» ({title_cnt})\n"
        f"• Сбойный хост/домен: **{top_host}** ({host_cnt} писем)\n"
        f"Проверьте почтовый сервер и активные массовые рассылки."
    )
    key_host = re.sub(r"[^a-z0-9.-]", "_", top_host)[:40]
    return [(f"incident_tech_{hours}h_{key_host}", msg)]
