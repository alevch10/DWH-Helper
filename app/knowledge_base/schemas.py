"""Pydantic-модели API базы знаний."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

from app.ollama.window import WINDOW_DESCRIPTION, NightStop

ArticleStatus = Literal["draft", "validated", "archived"]


class KBArticleCreate(BaseModel):
    title: str = Field(min_length=1, max_length=300)
    slug: str | None = Field(None, max_length=120)
    question: str = ""
    category_id: int | None = None
    subcategory_id: int | None = None
    client_phrasings: list[str] = []
    operator_questions: list[str] = []
    standard_answers: list[str] = []
    instructions: str = ""
    status: ArticleStatus = "draft"


class KBArticleUpdate(BaseModel):
    title: str | None = Field(None, min_length=1, max_length=300)
    question: str | None = None
    category_id: int | None = None
    subcategory_id: int | None = None
    client_phrasings: list[str] | None = None
    operator_questions: list[str] | None = None
    standard_answers: list[str] | None = None
    instructions: str | None = None
    keep_validation: bool = Field(
        False,
        description="Не сбрасывать статус validated при правке содержимого",
    )


class KBArticleOut(BaseModel):
    id: int
    slug: str
    title: str
    question: str
    category_id: int | None
    subcategory_id: int | None
    category_name: str | None = None
    subcategory_name: str | None = None
    client_phrasings: list[str]
    operator_questions: list[str]
    standard_answers: list[str]
    instructions: str
    status: ArticleStatus
    source: Literal["manual", "ai"]
    standardness: float | None = None
    standardness_basis: int
    ai_coverage: bool
    validated_by: str | None
    validated_at: datetime | None
    version: int
    created_at: datetime
    updated_at: datetime


class KBArticleList(BaseModel):
    total: int
    items: list[KBArticleOut]


class ValidateRequest(BaseModel):
    validated: bool = True


class UpdateDocsRequest(BaseModel):
    stop_at: NightStop | None = Field(None, description=WINDOW_DESCRIPTION)
    limit: int = Field(0, ge=0, description="0 = настройка kb_update_limit")
    only_missing: bool = Field(
        True,
        description="Только темы без статьи; иначе ещё пересинтезировать существующие draft",
    )
    dry_run: bool = False
    llm_delay: float | None = Field(None, ge=0)
    min_tickets: int = Field(5, ge=1, description="Мин. число обращений по теме")


class UpdateDocsResponse(BaseModel):
    window_closed: bool = False
    topics_total: int
    candidates: int
    created: int
    updated: int
    standardness_refreshed: int
    errors: int
    dry_run: bool
    details: list[str]


class KBStats(BaseModel):
    total: int
    by_status: dict[str, int]
    ai_coverage: int
    avg_standardness: float | None
