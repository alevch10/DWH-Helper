"""FastAPI-роутер AI-контура Zammad (вызывается из Airflow HttpOperator)."""

from fastapi import APIRouter, Depends, HTTPException, Request
from starlette.concurrency import run_in_threadpool

from app.auth.deps import require_write
from app.auth.schemas import User
from app.config.settings import settings
from app.db.repository import get_repository
from app.zammad_ai import service
from app.zammad_ai.lock import pipeline_lock
from app.zammad_ai.db import execute, init_schema, q, taxonomy_version
from app.zammad_ai.schemas import (
    ExtractRequest,
    ExtractResponse,
    MonitorRequest,
    MonitorResponse,
    ProcessRequest,
    ProcessResponse,
    StatusResponse,
    SyncRequest,
    SyncResponse,
)

router = APIRouter()


async def require_pipeline_access(request: Request) -> User | None:
    """Пропускает Airflow по статическому service_token либо проверяет OAuth Яндекс.ID."""
    cfg = settings.zammadai
    auth = request.headers.get("Authorization", "")
    if cfg.service_token and auth == f"Bearer {cfg.service_token}":
        return User(login="airflow", access="write")
    if not cfg.enabled:
        raise HTTPException(status_code=503, detail="Zammad AI pipeline is disabled")
    return await require_write()


@router.post("/extract", response_model=ExtractResponse)
async def extract_pipeline(
    payload: ExtractRequest,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    with pipeline_lock("extract"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.extract_incremental, payload.start_date, payload.end_date
        )


@router.post("/process", response_model=ProcessResponse)
async def process_pipeline(
    payload: ProcessRequest,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    with pipeline_lock("process"):
        await run_in_threadpool(init_schema)
        limit = payload.limit or settings.zammadai.batch_limit
        return await run_in_threadpool(
            service.process_batch,
            limit,
            payload.dry_run,
            payload.llm_delay,
            payload.ignore_subjects,
            payload.since_date,
        )


@router.post("/sync-zammad", response_model=SyncResponse)
async def sync_pipeline(
    payload: SyncRequest,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    with pipeline_lock("sync_zammad"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.sync_to_zammad, payload.limit, payload.enabled
        )


@router.post("/monitor", response_model=MonitorResponse)
async def monitor_pipeline(
    payload: MonitorRequest | None = None,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    await run_in_threadpool(init_schema)
    p = payload or MonitorRequest()
    return await run_in_threadpool(
        service.monitor,
        p.alerts_enabled,
        p.bitrix_base_url,
        p.bitrix_token,
        p.bitrix_chat_id,
        p.send_test,
    )


@router.post("/taxonomy/build")
async def build_taxonomy(
    sample_size: int = 120,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    from app.zammad_ai import taxonomy

    with pipeline_lock("taxonomy"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(taxonomy.build_draft_taxonomy, sample_size)


@router.get("/status", response_model=StatusResponse)
async def status_pipeline(
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    await run_in_threadpool(init_schema)
    counts = execute(
        f"""SELECT
            (SELECT count(*) FROM {q("tickets")}) AS tickets_total,
            (SELECT count(*) FROM {q("classifications")} WHERE status='done') AS classified,
            (SELECT count(*) FROM {q("tickets")} t WHERE t.articles_fetched
              AND NOT t.is_spam AND NOT t.is_tech
              AND NOT EXISTS (SELECT 1 FROM {q("classifications")} cl WHERE cl.ticket_id=t.id)
            ) AS pending,
            (SELECT count(*) FROM {q("tickets")} WHERE is_spam) AS spam,
            (SELECT count(*) FROM {q("tickets")} WHERE is_tech) AS tech,
            (SELECT count(*) FROM {q("tickets")} WHERE is_duplicate) AS duplicates"""
    )[0]
    return {
        **counts,
        "enabled": settings.zammadai.enabled,
        "taxonomy_version": taxonomy_version(),
    }
