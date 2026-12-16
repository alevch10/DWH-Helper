"""FastAPI-роутер базы знаний поддержки (/kb).

Аутентификация по образцу zammad_ai: статический service_token (Airflow)
либо OAuth Яндекс.ID; чтение — read-доступ, изменение — write.
"""

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.concurrency import run_in_threadpool

from app.auth.deps import get_current_user
from app.auth.schemas import User
from app.config.settings import settings
from app.knowledge_base import service
from app.knowledge_base.schemas import (
    KBArticleCreate,
    KBArticleList,
    KBArticleOut,
    KBArticleUpdate,
    KBStats,
    UpdateDocsRequest,
    UpdateDocsResponse,
    ValidateRequest,
)
from app.zammad_ai.db import init_schema
from app.zammad_ai.lock import pipeline_lock

router = APIRouter()
bearer_scheme = HTTPBearer()


async def require_kb_read(
    request: Request,
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
) -> User:
    token = settings.zammadai.service_token
    if token and credentials.credentials == token:
        return User(login="airflow", access="write")
    return await get_current_user(request, credentials)


async def require_kb_write(
    request: Request,
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
) -> User:
    user = await require_kb_read(request, credentials)
    if user.access != "write":
        raise HTTPException(status_code=403, detail="Write access required")
    return user


def _not_found(e: LookupError) -> HTTPException:
    return HTTPException(status_code=404, detail=str(e))


@router.post("/update-docs", response_model=UpdateDocsResponse)
async def update_docs(
    payload: UpdateDocsRequest | None = None,
    _: User = Depends(require_kb_write),
) -> dict:
    """Этап пайплайна: пересчёт стандартности + LLM-черновики документации."""
    p = payload or UpdateDocsRequest()
    with pipeline_lock("kb_update"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.update_docs,
            p.limit, p.only_missing, p.dry_run, p.llm_delay, p.min_tickets,
        )


@router.get("/articles", response_model=KBArticleList)
async def list_articles(
    status: str | None = Query(None, pattern="^(draft|validated|archived)$"),
    category_id: int | None = None,
    subcategory_id: int | None = None,
    search: str | None = Query(None, description="Поиск по названию/описанию/инструкции"),
    ai_coverage: bool | None = None,
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    _: User = Depends(require_kb_read),
) -> dict:
    await run_in_threadpool(init_schema)
    return await run_in_threadpool(
        service.list_articles,
        status, category_id, subcategory_id, search, ai_coverage, limit, offset,
    )


@router.post("/articles", response_model=KBArticleOut, status_code=201)
async def create_article(
    payload: KBArticleCreate,
    user: User = Depends(require_kb_write),
) -> dict:
    await run_in_threadpool(init_schema)
    try:
        return await run_in_threadpool(service.create_article, payload.model_dump(), user.login)
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))


@router.get("/articles/{article_id}", response_model=KBArticleOut)
async def get_article(
    article_id: int,
    _: User = Depends(require_kb_read),
) -> dict:
    await run_in_threadpool(init_schema)
    try:
        return await run_in_threadpool(service.get_article, article_id)
    except LookupError as e:
        raise _not_found(e)


@router.put("/articles/{article_id}", response_model=KBArticleOut)
async def update_article(
    article_id: int,
    payload: KBArticleUpdate,
    user: User = Depends(require_kb_write),
) -> dict:
    await run_in_threadpool(init_schema)
    try:
        return await run_in_threadpool(
            service.update_article, article_id, payload.model_dump(), user.login
        )
    except LookupError as e:
        raise _not_found(e)


@router.delete("/articles/{article_id}", response_model=KBArticleOut)
async def archive_article(
    article_id: int,
    _: User = Depends(require_kb_write),
) -> dict:
    await run_in_threadpool(init_schema)
    try:
        return await run_in_threadpool(service.archive_article, article_id)
    except LookupError as e:
        raise _not_found(e)


@router.post("/articles/{article_id}/validate", response_model=KBArticleOut)
async def validate_article(
    article_id: int,
    payload: ValidateRequest | None = None,
    user: User = Depends(require_kb_write),
) -> dict:
    """Отметить инструкцию проверенной человеком (validated) или вернуть в draft."""
    p = payload or ValidateRequest()
    await run_in_threadpool(init_schema)
    try:
        return await run_in_threadpool(
            service.validate_article, article_id, p.validated, user.login
        )
    except LookupError as e:
        raise _not_found(e)


@router.get("/articles/{article_id}/markdown", response_class=PlainTextResponse)
async def get_article_markdown(
    article_id: int,
    _: User = Depends(require_kb_read),
) -> str:
    await run_in_threadpool(init_schema)
    try:
        return await run_in_threadpool(service.article_markdown, article_id)
    except LookupError as e:
        raise _not_found(e)


@router.put("/articles/{article_id}/markdown", response_model=KBArticleOut)
async def update_article_markdown(
    article_id: int,
    request: Request,
    user: User = Depends(require_kb_write),
) -> dict:
    """Обновить статью markdown-документом (text/markdown или JSON {"markdown": ...})."""
    content_type = request.headers.get("content-type", "")
    if "application/json" in content_type:
        body = await request.json()
        text = body.get("markdown", "") if isinstance(body, dict) else ""
    else:
        text = (await request.body()).decode("utf-8")
    if not text.strip():
        raise HTTPException(status_code=400, detail="Пустой markdown-документ")
    await run_in_threadpool(init_schema)
    try:
        return await run_in_threadpool(service.update_from_markdown, article_id, text, user.login)
    except LookupError as e:
        raise _not_found(e)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("/export")
async def export_markdown(
    status: str | None = Query(None, pattern="^(draft|validated|archived)$"),
    _: User = Depends(require_kb_read),
) -> Response:
    """Выгрузка всех статей в виде zip-архива .md-файлов."""
    await run_in_threadpool(init_schema)
    data = await run_in_threadpool(service.export_markdown_zip, status)
    return Response(
        content=data,
        media_type="application/zip",
        headers={"Content-Disposition": "attachment; filename=kb_export.zip"},
    )


@router.get("/stats", response_model=KBStats)
async def kb_stats(_: User = Depends(require_kb_read)) -> dict:
    await run_in_threadpool(init_schema)
    return await run_in_threadpool(service.stats)
