"""Pydantic-модели API модуля Zammad AI."""

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field


class ExtractRequest(BaseModel):
    start_date: date | None = None
    end_date: date | None = None
    articles_limit: int = Field(1000, ge=1, le=10000)


class ExtractResponse(BaseModel):
    start_date: date
    end_date: date
    tickets_found: int
    new_tickets: int
    articles_fetched: int


class ProcessRequest(BaseModel):
    limit: int = Field(0, ge=0, description="0 = без лимита")
    dry_run: bool = False
    llm_delay: float | None = Field(None, ge=0)
    ignore_subjects: str | None = None
    concurrency: int | None = Field(None, ge=1, le=16, description="Параллельных воркеров LLM")
    since_date: date | None = Field(
        None, description="Обрабатывать тикеты не старше этой даты"
    )


class ProcessResponse(BaseModel):
    total: int = Field(description="Число выбранных тикетов")
    processed: int = Field(description="Завершено, включая пропуски и ошибки")
    skipped: int = 0
    by_rule: int = 0
    by_llm: int
    by_similarity: int
    by_regex: int = 0
    duplicates: int
    errors: int
    dry_run: bool
    stopped: bool = False
    taxonomy_growth: dict = Field(default_factory=dict)


class SyncRequest(BaseModel):
    limit: int = Field(100, ge=1, le=1000)
    enabled: bool | None = Field(
        None, description="Записывать категории/теги в Zammad (по умолчанию false)"
    )
    digital_products_tag: str | None = None
    duplicate_tag: str | None = None


class SyncResponse(BaseModel):
    eligible: int
    updated: int
    tags_added: int
    dry_run: bool
    stopped: bool = False
    errors: int


class MonitorRequest(BaseModel):
    alerts_enabled: bool | None = None
    bitrix_base_url: str | None = None
    bitrix_token: str | None = None
    bitrix_chat_id: str | None = None
    send_test: bool = Field(False, description="Отправить тестовый алерт в Bitrix24")


class MonitorResponse(BaseModel):
    window_hours: int
    tickets_in_window: int
    baseline_avg: float
    tech_in_window: int
    alerts_sent: int
    alerts: list[str]


class BackfillRequest(BaseModel):
    scope: Literal["all", "exam", "lk", "undelivered"] = Field(
        "all", description="all — ЛК, результаты и возвраты почты, lk — ЛК, exam — результаты, undelivered — только возвраты почты"
    )
    dry_run: bool = False
    fix_resolved: bool = Field(
        True, description="Пересчитать resolved=true, где оператор давал внешний ответ"
    )
    limit: int = Field(0, ge=0, description="Лимит на каждый проход, 0 = без лимита")


class BackfillResponse(BaseModel):
    undelivered_updated: int = 0
    undelivered_category_id: int | None = None
    undelivered_subcategory_id: int | None = None
    lk_updated: int = Field(0, description="Заявки ЛК к исправлению или уже исправленные этим запуском")
    lk_category_id: int | None = None
    lk_subcategory_id: int | None = None
    exam_skipped: bool = False
    updated: int
    resolved_updated: int
    rule_updated: int = 0
    subcategory_id: int | None
    skipped: bool
    dry_run: bool


class ReviewProposalsRequest(BaseModel):
    min_count: int = Field(1, ge=1, description="Мин. число тикетов с предложением темы")
    dry_run: bool = False
    limit: int = Field(0, ge=0, description="0 = без лимита")
    llm_delay: float | None = Field(None, ge=0)
    cluster_sample: int = Field(
        450, ge=0,
        description="Сколько тикетов хвоста «Прочее» кластеризовать (0 — не кластеризовать)",
    )


class ReviewProposalsResponse(BaseModel):
    reviewed: int
    created: int
    merged: int
    rejected: int
    skipped: int
    tickets_updated: int
    dry_run: bool
    changes: list[dict]
    cluster: dict | None = None


class StatusResponse(BaseModel):
    enabled: bool
    tickets_total: int
    classified: int
    pending: int
    spam: int
    tech: int
    duplicates: int
    taxonomy_version: int
    kb_articles: int = 0
    kb_validated: int = 0
    kb_ai_coverage: int = 0


class RefinementRequest(BaseModel):
    mode: Literal["refine", "audit", "history"] = "refine"
    dry_run: bool = True
    request_key: str | None = Field(None, min_length=1, max_length=240)
    category_id: int | None = Field(None, gt=0)
    days: int | None = Field(None, gt=0, description="По умолчанию 14 / 90 / вся история")
    limit: int = Field(0, ge=0)
    batch_size: int = Field(12, ge=1, le=25)
    min_subcategory: int = Field(20, ge=2)
    min_issue: int = Field(10, ge=2)
    min_days: int = Field(3, ge=1)
    agreement: float = Field(0.85, ge=0.5, le=1)
    weekly_limit: int = Field(10, ge=1, le=100)
    llm_delay: float | None = Field(None, ge=0)
