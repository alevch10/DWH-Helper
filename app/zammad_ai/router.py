"""FastAPI-роутер AI-контура Zammad (вызывается из Airflow HttpOperator)."""

from datetime import date

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from starlette.concurrency import run_in_threadpool

from app.auth.deps import get_current_user
from app.auth.schemas import User
from app.config.settings import settings
from app.zammad_ai import refinement, service
from app.zammad_ai.lock import pipeline_lock
from app.zammad_ai.db import execute, init_schema, q, set_meta, taxonomy_version
from app.zammad_ai.schemas import (
    BackfillRequest,
    BackfillResponse,
    ExtractRequest,
    ExtractResponse,
    MonitorRequest,
    MonitorResponse,
    ProcessRequest,
    ProcessResponse,
    RefinementRequest,
    ReviewProposalsRequest,
    ReviewProposalsResponse,
    StatusResponse,
    SyncRequest,
    SyncResponse,
)

router = APIRouter()
bearer_scheme = HTTPBearer()


async def require_pipeline_access(
    request: Request,
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
) -> User:
    """Пропускает Airflow по статическому service_token либо проверяет OAuth Яндекс.ID."""
    cfg = settings.zammadai
    if not cfg.enabled:
        raise HTTPException(status_code=503, detail="Zammad AI pipeline is disabled")
    if cfg.service_token and credentials.credentials == cfg.service_token:
        return User(login="airflow", access="write")
    user = await get_current_user(request, credentials)
    if user.access != "write":
        raise HTTPException(status_code=403, detail="Write access required")
    return user


@router.post("/extract", response_model=ExtractResponse)
async def extract_pipeline(
    payload: ExtractRequest,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    with pipeline_lock("extract"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.extract_incremental, payload.start_date, payload.end_date, payload.articles_limit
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
            concurrency=payload.concurrency,
        )



@router.post("/stop")
async def stop_pipeline(
    _: User = Depends(require_pipeline_access),
) -> dict:
    """Запрашивает мягкую остановку текущего прогона process без рестарта контейнера."""
    await run_in_threadpool(init_schema)
    await run_in_threadpool(set_meta, "stop_requested", "1")
    return {"stop_requested": True}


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


@router.post(
    "/taxonomy/review-proposals",
    response_model=ReviewProposalsResponse,
    deprecated=True,
    summary="[deprecated] Разбор накопленных предложений тем (авторасширение переехало в /process)",
)
async def review_proposals(
    payload: ReviewProposalsRequest | None = None,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    p = payload or ReviewProposalsRequest()
    with pipeline_lock("taxonomy"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.review_proposals,
            p.min_count, p.dry_run, p.limit, p.llm_delay, None, None, p.cluster_sample,
        )


@router.post(
    "/backfill-exam-subcategory",
    response_model=BackfillResponse,
    summary="Исправить разметку заявок ЛК, результатов или возвратов почты без LLM",
)
async def backfill_exam_subcategory(
    payload: BackfillRequest | None = None,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Для заявок на подключение ЛК, в том числе через ЕСИА, задаёт «Приложение и личный кабинет»
    → «Регистрация аккаунта». Только завершённая авторазметка, без дубликатов.
    Перед записью проверьте количество через {"scope": "lk", "dry_run": true}.
    scope=undelivered отдельно помечает «Undelivered Mail Returned to Sender» как спам
    и назначает одноимённую подтему в «Служебное и спам», включая письма без разметки.
    При scope=all или без scope выполняются все три прохода. fix_resolved относится только к результатам.
    """
    p = payload or BackfillRequest()
    with pipeline_lock("process"):
        if not p.dry_run:
            await run_in_threadpool(init_schema)
        try:
            return await run_in_threadpool(
                service.backfill_topics, p.dry_run, p.fix_resolved, p.limit, p.scope
            )
        except service.AmbiguousTopic as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc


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
            (SELECT count(*) FROM {q("tickets")} WHERE is_duplicate) AS duplicates,
            (SELECT count(*) FROM {q("kb_articles")}) AS kb_articles,
            (SELECT count(*) FROM {q("kb_articles")} WHERE status='validated') AS kb_validated,
            (SELECT count(*) FROM {q("kb_articles")} WHERE ai_coverage) AS kb_ai_coverage"""
    )[0]
    return {
        **counts,
        "enabled": settings.zammadai.enabled,
        "taxonomy_version": taxonomy_version(),
    }


@router.post("/taxonomy/refine", status_code=202)
def start_refinement(
    payload: RefinementRequest, background: BackgroundTasks,
    _: User = Depends(require_pipeline_access),
) -> dict:
    """Запустить уточнение новых тикетов, аудит или полный пересмотр истории."""
    init_schema()
    run = refinement.enqueue(payload)
    background.add_task(refinement.work, run)
    return refinement.status(run)


@router.get("/taxonomy/runs/{run_id}")
def refinement_status(run_id: int, _: User = Depends(require_pipeline_access)) -> dict:
    return refinement.status(run_id)


@router.get("/taxonomy/history")
def refinement_history(
    limit: int = Query(20, ge=1, le=200), _: User = Depends(require_pipeline_access),
) -> list[dict]:
    return execute(f"""SELECT id,status,options,total,processed,error,started_at,updated_at,
        report->'tickets' AS changed FROM {q('taxonomy_runs')} ORDER BY id DESC LIMIT %s""", (limit,))


@router.post("/taxonomy/runs/{run_id}/pause")
def pause_refinement(run_id: int, _: User = Depends(require_pipeline_access)) -> dict:
    execute(f"""UPDATE {q('taxonomy_runs')} SET status='paused',updated_at=now()
        WHERE id=%s AND status IN ('queued','running')""", (run_id,))
    return refinement.status(run_id)


@router.post("/taxonomy/runs/{run_id}/resume", status_code=202)
def resume_refinement(
    run_id: int, background: BackgroundTasks, recover_only: bool = False,
    _: User = Depends(require_pipeline_access),
) -> dict:
    """recover_only восстанавливает воркер после перезапуска, сохраняя ручную паузу."""
    if not recover_only:
        execute(f"""UPDATE {q('taxonomy_runs')} SET status='queued',error=NULL,updated_at=now()
            WHERE id=%s AND status IN ('paused','failed')""", (run_id,))
    result = refinement.status(run_id)
    if result["status"] in ("queued", "running"):
        background.add_task(refinement.work, run_id)
    return result


@router.post("/taxonomy/runs/{run_id}/rollback")
def rollback_refinement(run_id: int, _: User = Depends(require_pipeline_access)) -> dict:
    with pipeline_lock("process"):
        return refinement.rollback(run_id)


@router.get("/insights/weekly")
def weekly_insights(
    week: date | None = None, limit: int = Query(30, ge=1, le=500),
    _: User = Depends(require_pipeline_access),
) -> list[dict]:
    """Топ по обращениям за неделю с понедельника. По умолчанию последняя полная неделя."""
    return execute(f"""SELECT * FROM {q('v_topic_metrics_weekly')}
        WHERE week_start=date_trunc('week',coalesce(%s::date,
            (now() AT TIME ZONE 'Europe/Moscow')::date-7)::timestamp)::date
        ORDER BY tickets DESC,change_tickets DESC,category_id,subcategory_id,issue_id LIMIT %s""",
        (week, limit))
