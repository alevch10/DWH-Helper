"""FastAPI-роутер AI-контура Zammad (вызывается из Airflow)."""

from datetime import date

from fastapi import (
    APIRouter,
    BackgroundTasks,
    Path,
    Depends,
    HTTPException,
    Query,
    Request,
)
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel
from starlette.concurrency import run_in_threadpool

from app.auth.deps import get_current_user, is_pipeline_token
from app.auth.schemas import User
from app.config.settings import settings
from app.ollama.window import window_open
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

router = APIRouter(
    responses={
        401: {"description": "Не удалось подтвердить сервисный токен или токен Яндекс ID."},
        403: {"description": "Отсутствует Bearer-токен или нет прав записи."},
        503: {"description": "Zammad AI отключён либо не настроен сервисный токен для Airflow."},
    }
)
RUN_ID = Path(
    description="Номер фонового запуска из поля id ответа /taxonomy/refine или /taxonomy/history."
)
RUN_NOT_FOUND = {404: {"description": "Запуск с указанным ID не найден."}}
BUSY = {
    429: {
        "description": "Этап занят другим запуском. Повторите запрос после его завершения."
    }
}


def _body_docs(model: type[BaseModel], example: dict) -> dict:
    """Показываем описания полей прямо над JSON, не только во вкладке Schema."""
    fields = "\n".join(
        f"- `{key}` — {field.description}" for key, field in model.model_fields.items()
    )
    return {
        "requestBody": {
            "description": fields,
            "content": {"application/json": {"example": example}},
        }
    }


bearer_scheme = HTTPBearer()


async def require_pipeline_access(
    request: Request,
    credentials: HTTPAuthorizationCredentials = Depends(bearer_scheme),
) -> User:
    """Пропускает Airflow по статическому service_token либо проверяет OAuth Яндекс.ID."""
    cfg = settings.zammadai
    if not cfg.enabled:
        raise HTTPException(status_code=503, detail="Zammad AI pipeline is disabled")
    if is_pipeline_token(request, credentials.credentials):
        return User(login="airflow", access="write")
    user = await get_current_user(request, credentials)
    if user.access != "write":
        raise HTTPException(status_code=403, detail="Write access required")
    return user


@router.post(
    "/extract",
    response_model=ExtractResponse,
    summary="Загрузить тикеты и переписку из Zammad в DWH",
    responses=BUSY,
    openapi_extra=_body_docs(ExtractRequest, {"articles_limit": 1000}),
    response_description="Итоги выгрузки карточек и переписки",
)
async def extract_pipeline(
    payload: ExtractRequest,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Ищет карточки по дате **обновления** в Zammad и добавляет или обновляет их в DWH.
    Для изменённых карточек повторно загружает переписку. Обрабатывает и очередь прошлых выгрузок.
    Письма с точной темой `Undelivered Mail Returned to Sender` сразу размечает как спам.

    Передайте `{}` для инкрементальной выгрузки. В ответе `tickets_found` — найденные карточки,
    `new_tickets` — новые, `articles_fetched` — число тикетов с загруженной перепиской.
    Для классификации затем вызовите `POST /zammad-ai/process`.
    """
    with pipeline_lock("extract"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.extract_incremental,
            payload.start_date,
            payload.end_date,
            payload.articles_limit,
        )


@router.post(
    "/process",
    response_model=ProcessResponse,
    summary="Классифицировать обращения по правилам и с помощью LLM",
    responses=BUSY,
    openapi_extra=_body_docs(
        ProcessRequest, {"dry_run": True, "limit": 100, "concurrency": 2}
    ),
    response_description="Распределение тикетов по способам обработки и итог пересмотра тем",
)
async def process_pipeline(
    payload: ProcessRequest,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Выбирает тикеты с загруженной перепиской без разметки, обновлённые после обработки
    или с ошибкой при числе попыток меньше трёх. Спам и технические сообщения исключаются.
    Нужна хотя бы одна активная категория верхнего уровня.

    Сначала проверяет маски ЛК и результатов, затем список исключений, дубликаты и сходство
    с шаблонами. Если тема не определена, подключает LLM. Проверка дубликатов тоже может вызвать LLM.
    Результаты сохраняются по мере готовности. В конце штатного запуска рассматриваются предложения новых тем.

    **Запрос ждёт завершения.** `processed` включает ошибки и пропуски, `total` — размер выборки.
    Для остановки используйте `POST /zammad-ai/stop`. Для пересмотра уже размеченных тем используйте `/taxonomy/refine`.
    """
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


@router.post(
    "/stop",
    summary="Запросить остановку текущей классификации",
    response_description="Флаг остановки установлен",
)
async def stop_pipeline(
    _: User = Depends(require_pipeline_access),
) -> dict:
    """Устанавливает в DWH флаг остановки для `/process`. Основной цикл перестаёт брать новые тикеты
    после проверки флага. Уже запущенные задачи завершаются, сохранённые результаты остаются в БД.

    Ответ `{"stop_requested": true}` подтверждает установку флага. Следующий рабочий запуск его сбросит.
    Для фоновой детализации используйте `/taxonomy/runs/{run_id}/pause`. Тело не требуется.
    """
    await run_in_threadpool(init_schema)
    await run_in_threadpool(set_meta, "stop_requested", "1")
    return {"stop_requested": True}


@router.post(
    "/sync-zammad",
    response_model=SyncResponse,
    summary="Передать поля и теги классифицированных тикетов в Zammad",
    responses=BUSY,
    openapi_extra=_body_docs(SyncRequest, {"limit": 1, "enabled": False}),
    response_description="Итоги синхронизации и число ошибок",
)
async def sync_pipeline(
    payload: SyncRequest,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Выбирает тикеты со статусом разметки `done` без отметки синхронизации. По настройкам
    верхней категории заполняет тип, причину и уточнение причины, если соответствующие поля пусты
    в сохранённой карточке. Добавляет теги цифрового продукта, спама, технического письма и дубликата.

    **Важно:** при `enabled=false` запрос всё равно ставит `zammad_synced_at` в DWH.
    Эти тикеты не попадут в следующую обычную синхронизацию. В таком режиме `updated` показывает
    размер выборки. При записи в Zammad число изменений полей и число тегов учитываются отдельно.
    """
    with pipeline_lock("sync_zammad"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.sync_to_zammad, payload.limit, payload.enabled
        )


@router.post(
    "/monitor",
    response_model=MonitorResponse,
    summary="Проверить всплески обращений и технические инциденты",
    openapi_extra=_body_docs(
        MonitorRequest, {"alerts_enabled": False, "send_test": False}
    ),
    response_description="Статистика окна и зарегистрированные события",
)
async def monitor_pipeline(
    payload: MonitorRequest | None = None,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Сравнивает число обращений за настроенное окно с базовым показателем за предыдущие дни.
    Ищет массовые технические сбои за это окно и за сутки. Для повторных событий учитывает
    настроенный интервал между уведомлениями. Без тела берёт настройки сервера.

    **Важно:** при отключённой отправке события всё равно записываются в журнал и влияют
    на подавление повторов. `alerts_sent` считает зарегистрированные события, а не подтверждения
    доставки. `send_test=true` отдельно инициирует тестовую отправку.
    """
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


@router.post(
    "/taxonomy/build",
    summary="Создать первоначальный справочник категорий",
    responses=BUSY,
    response_description="Итог построения или причина пропуска",
)
async def build_taxonomy(
    sample_size: int = Query(
        120,
        description="Сколько случайных тикетов взять для построения справочника. По умолчанию 120. Укажите положительное число.",
    ),
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Применяется при первом запуске на пустом справочнике. Если уже есть хотя бы одна категория,
    возвращает `skipped=true` и количество существующих записей без перестроения дерева.

    Из случайной выборки тикетов с перепиской с 1 декабря 2026 года исключаются спам
    и технические письма. LLM формирует категории и подкатегории. Результат и версия
    справочника сохраняются в DWH. Размер выборки передаётся в URL, тело не требуется.
    """
    from app.zammad_ai import taxonomy

    with pipeline_lock("taxonomy"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(taxonomy.build_draft_taxonomy, sample_size)


@router.post(
    "/taxonomy/review-proposals",
    response_model=ReviewProposalsResponse,
    deprecated=True,
    summary="Разобрать накопленные предложения новых тем (устаревший метод)",
    responses=BUSY,
    openapi_extra=_body_docs(
        ReviewProposalsRequest,
        {"dry_run": True, "min_count": 5, "limit": 20, "cluster_sample": 0},
    ),
    response_description="Решения по предложениям и результаты группировки",
)
async def review_proposals(
    payload: ReviewProposalsRequest | None = None,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Рекомендуется штатный разбор в конце `/process`. Этот метод вручную группирует предложения
    по тикетам без категории и передаёт их LLM. Модель может создать тему, сопоставить предложение
    с существующей темой или отклонить его. Дополнительно возможен поиск повторяющихся проблем
    на случайной выборке тикетов без категории.

    **Без тела изменения применяются.** При создании тем обновляется версия справочника.
    В `changes` выводится до 50 решений, в `cluster` — итог дополнительного поиска.
    """
    p = payload or ReviewProposalsRequest()
    with pipeline_lock("taxonomy"):
        await run_in_threadpool(init_schema)
        return await run_in_threadpool(
            service.review_proposals,
            p.min_count,
            p.dry_run,
            p.limit,
            p.llm_delay,
            None,
            None,
            p.cluster_sample,
        )


@router.post(
    "/backfill-exam-subcategory",
    response_model=BackfillResponse,
    summary="Исправить историческую разметку по маскам без LLM",
    responses={
        **BUSY,
        409: {
            "description": "Нашлось несколько активных тем с одним названием для подключения ЛК."
        },
    },
    openapi_extra=_body_docs(
        BackfillRequest, {"scope": "all", "dry_run": True, "limit": 100}
    ),
    response_description="Число найденных или исправленных тикетов по каждому проходу",
)
async def backfill_exam_subcategory(
    payload: BackfillRequest | None = None,
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """**Без тела выполняются все три прохода с записью в DWH.** Для проверки сначала передайте
    `{"scope":"all","dry_run":true}`.

    - `lk` — исправляет завершённую автоматическую разметку заявок на подключение ЛК, включая ЕСИА, на «Приложение и личный кабинет → Регистрация аккаунта».
    - `exam` — заполняет пропущенную подтему запросов результатов по email и при необходимости уточняет признак решения.
    - `undelivered` — помечает точные совпадения заголовка «Undelivered Mail Returned to Sender» как спам, создаёт одноимённую подтему в «Служебное и спам». Обрабатывает и письма без разметки.

    Смотрите отдельные счётчики `lk_updated`, `updated`, `rule_updated` и `undelivered_updated`.
    `resolved_updated` входит в `updated`. При неоднозначном пути ЛК возможен ответ 409.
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


@router.get(
    "/status",
    response_model=StatusResponse,
    summary="Получить сводку по тикетам, справочнику и базе знаний",
    response_description="Текущее состояние обработки и базы знаний",
)
async def status_pipeline(
    _: User | None = Depends(require_pipeline_access),
) -> dict:
    """Возвращает количество карточек, завершённых классификаций, дубликатов, спама и технических
    писем, версию справочника и статистику статей базы знаний. При необходимости инициализирует схему DWH.

    `pending` учитывает только тикеты с перепиской без записи классификации и без признаков спама
    или технического письма. Очередь повторных попыток в него не входит. Прогресс конкретного
    фонового задания доступен через `/taxonomy/runs/{run_id}`. Параметры не требуются.
    """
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


@router.post(
    "/taxonomy/refine",
    status_code=202,
    summary="Запустить фоновую детализацию тем и пересмотр истории",
    openapi_extra=_body_docs(
        RefinementRequest,
        {
            "mode": "history",
            "dry_run": True,
            "limit": 500,
            "batch_size": 12,
            "concurrency": 4,
        },
    ),
    response_description="Задание принято или найден предыдущий запуск с тем же ключом",
    responses={
        409: {
            "description": "Ключ request_key уже занят запуском с другими параметрами."
        }
    },
)
def start_refinement(
    payload: RefinementRequest,
    background: BackgroundTasks,
    _: User = Depends(require_pipeline_access),
) -> dict:
    """Отбирает завершённые автоматические классификации LLM и совпадения с шаблонами внутри активных
    верхних категорий. Исключает ручную разметку, защищённые маски, дубликаты, спам и технические письма.

    В режиме `topics` выбирает до `topic_limit` целых подкатегорий по давности проверки,
    затем по убыванию числа подходящих тикетов. Непроверенные идут первыми. Укажите
    `limit=0`, `days=null`. Пример тела для ночной проверки двух тем
    `{"mode":"topics","topic_limit":2,"dry_run":false,"llm_delay":0}`.
    Темы проверяются строго последовательно. Для каждой модель уточняет вопрос клиента.
    При полном разделении темы крупнейшая новая группа с абсолютным большинством может
    сохранить ID с новым названием. При записи обновляется дата проверки даже без изменений.
    Пробный запуск оставляет очередь без изменений до применения.

    В остальных режимах разные категории обрабатываются параллельно в пределах `concurrency`.
    Внутри каждой категории модель последовательно анализирует краткие описания обращений пачками и вторым запросом
    проверяет предложения. Прогресс сохраняется после каждой пачки. При достаточной поддержке
    могут появиться новые подкатегории и конкретные проблемы третьего уровня.
    Изменившиеся за время анализа тикеты исключаются из применения.

    **HTTP 202** означает постановку в очередь. Если ключ не задан, сервер создаёт UUID в
    `request_key`. Для повтора без нового запуска передайте этот ключ с такими же параметрами.
    Сохраните `id` и проверяйте `GET /zammad-ai/taxonomy/runs/{run_id}`.
    Для применения готового пробного отчёта используйте `POST /zammad-ai/taxonomy/runs/{run_id}/apply`.
    Даже пробный запуск вызывает LLM. При `dry_run=false` запись разметки выполняется одной транзакцией в конце.
    """
    init_schema()
    run = refinement.enqueue(payload)
    background.add_task(refinement.work, run)
    return refinement.status(run)


@router.get(
    "/taxonomy/runs/{run_id}",
    summary="Проверить прогресс и результат детализации",
    response_description="Состояние задания и отчёт, если он готов",
    responses=RUN_NOT_FOUND,
)
def refinement_status(
    run_id: int = RUN_ID, _: User = Depends(require_pipeline_access)
) -> dict:
    """Показывает параметры запуска, даты, количество рассмотренных тикетов `processed` из `total`,
    ошибку и итоговый отчёт. Состояния задания:

    - `queued` — в очереди, `running` — выполняется, `paused` — на паузе.
    - `window_paused` — закончилось окно Ollama. Сохранённые пачки готовы к продолжению.
    - `failed` — проверьте `error`. При исчерпании попыток Ollama указаны категория, пачка,
      этап и причина последней ошибки. Сохраните диагностику перед `resume`, он очищает `error`.
    - `done` — завершено, `rolled_back` — изменения отменены.

    В режиме `topics` поле `topics` показывает порядок, исходные названия, предыдущие даты
    и число тикетов. В `report.renames` указаны переименования, в `report.checked_at` — дата
    применённой проверки.

    В `report.changes` перечислены темы и число затронутых тикетов. Для пробного запуска это прогноз до применения. После применения `report.applied=true`. При откате ориентируйтесь на статус `rolled_back`.
    При неизвестном номере возвращается 404.
    """
    return refinement.status(run_id)


@router.get(
    "/taxonomy/history",
    summary="Получить историю запусков детализации",
    response_description="Последние запуски от новых к старым",
)
def refinement_history(
    nightly_pending: bool = Query(False, description="Только незавершённые ночные задания Airflow, сначала самое старое. Ручная пауза и ошибки исключены."),
    limit: int = Query(
        20,
        ge=1,
        le=200,
        description="Максимум последних запусков в ответе, от 1 до 200. По умолчанию 20.",
    ),
    _: User = Depends(require_pipeline_access),
) -> list[dict]:
    """Возвращает последние запуски в порядке убывания ID с параметрами, состоянием,
    счётчиками и временем обновления. Поле `changed` показывает число изменений по отчёту,
    включая предполагаемые изменения в пробном режиме. До завершения оно может быть пустым.
    Поле `applied` показывает, был ли результат применён и не отменён.
    Для подробностей запросите `/taxonomy/runs/{run_id}`.
    """
    if nightly_pending:
        init_schema()
    return execute(
        f"""SELECT id,request_key,status,options,total,processed,error,started_at,updated_at,
        report->'tickets' AS changed,
        (status='done' AND coalesce((report->>'applied')::boolean,report->>'version' IS NOT NULL)) AS applied
        FROM {q("taxonomy_runs")}
        WHERE NOT %s OR (starts_with(request_key,'airflow:nightly:')
            AND status IN ('queued','running','window_paused'))
        ORDER BY id {"ASC" if nightly_pending else "DESC"} LIMIT %s""",
        (nightly_pending, limit),
    )


@router.post(
    "/taxonomy/runs/{run_id}/pause",
    summary="Приостановить фоновую детализацию",
    response_description="Текущее состояние задания",
    responses=RUN_NOT_FOUND,
)
def pause_refinement(
    run_id: int = RUN_ID, _: User = Depends(require_pipeline_access)
) -> dict:
    """Переводит ожидающее или выполняющееся задание в `paused`. Текущая пачка может завершиться
    и сохранить промежуточный результат. Обработанные пачки сохраняются для продолжения через `resume`.
    Завершённый запуск не отменяется. Возвращает состояние задания, при неизвестном ID — 404.
    Для window_paused заменяет автоматическую паузу ручной. Тело не требуется.
    """
    execute(
        f"""UPDATE {q("taxonomy_runs")} SET status='paused',updated_at=now()
        WHERE id=%s AND status IN ('queued','running','window_paused')""",
        (run_id,),
    )
    return refinement.status(run_id)


@router.post(
    "/taxonomy/runs/{run_id}/resume",
    status_code=202,
    summary="Продолжить анализ с последней сохранённой пачки",
    response_description="Состояние задания после запроса на продолжение",
    responses=RUN_NOT_FOUND,
)
def resume_refinement(
    background: BackgroundTasks,
    run_id: int = RUN_ID,
    recover_only: bool = Query(
        False,
        description="При true восстановить queued и running, а также window_paused в открытом окне. При false (по умолчанию) также снять паузу или повторить задание после ошибки.",
    ),
    _: User = Depends(require_pipeline_access),
) -> dict:
    """По умолчанию возвращает задания `paused` и `failed` в очередь. Для ожидающего или выполняющегося
    задания инициирует запуск фонового обработчика, если он отсутствует. Завершённые пачки повторно
    не анализируются. Завершённое или отменённое задание не перезапускается.

    Ответ 202 содержит текущее состояние. При неизвестном ID возвращается 404. Тело не требуется.
    """
    current = refinement.status(run_id)
    if current["status"] == "window_paused" and window_open(current["options"].get("stop_at")):
        execute(
            f"""UPDATE {q("taxonomy_runs")} SET status='queued',updated_at=now()
                WHERE id=%s AND status='window_paused'""", (run_id,),
        )
    elif not recover_only:
        execute(
            f"""UPDATE {q("taxonomy_runs")} SET status='queued',error=NULL,updated_at=now()
            WHERE id=%s AND status IN ('paused','failed')""",
            (run_id,),
        )
    result = refinement.status(run_id)
    if result["status"] in ("queued", "running"):
        background.add_task(refinement.work, run_id)
    return result


@router.post(
    "/taxonomy/runs/{run_id}/apply",
    summary="Применить пробную детализацию без повторных вызовов LLM",
    response_description="Исходный запуск с результатами записи в report и признаком applied",
    responses={
        **BUSY,
        **RUN_NOT_FOUND,
        409: {
            "description": "Запуск не готов, не был пробным, отменён или план изменился."
        },
    },
)
def apply_refinement(
    run_id: int = RUN_ID, _: User = Depends(require_pipeline_access)
) -> dict:
    """Применяет сохранённые предложения завершённого запуска с `dry_run=true`. Тело не требуется.

    **Записывает темы и разметку в DWH.** Перед записью проверяет актуальность тикетов,
    каталога и недельного лимита. При расхождении с отчётом возвращает 409 без частичной записи.
    Повторный вызов после успеха возвращает результат без повторной записи.

    В `options` сохраняются исходные параметры, включая `dry_run=true`. Проверяйте
    `report.applied` и `report.tickets`. Для отката используйте тот же ID в `/rollback`.
    """
    with pipeline_lock("process"):
        return refinement.apply_preview(run_id)


@router.post(
    "/taxonomy/runs/{run_id}/rollback",
    summary="Отменить изменения завершённой детализации",
    responses={
        **BUSY,
        409: {
            "description": "Нет применённой разметки для отката или тикеты уже изменились."
        },
    },
    response_description="Число тикетов с восстановленной разметкой",
)
def rollback_refinement(
    run_id: int = RUN_ID, _: User = Depends(require_pipeline_access)
) -> dict:
    """Восстанавливает прежние подкатегории, конкретные проблемы и версии разметки.
    Неиспользуемые проблемы деактивируются, новые подкатегории без связей архивируются.
    Статьи базы знаний сохраняются. В ответе `restored` — число восстановленных тикетов.

    **Откат выполняется сразу.** Если нет применённых изменений или часть разметки уже изменилась,
    возвращается 409 и весь откат отменяется. При пересечении запусков начните с последнего.
    Тело не требуется.
    """
    with pipeline_lock("process"):
        return refinement.rollback(run_id)


@router.get(
    "/insights/weekly",
    summary="Получить самые частые проблемы за неделю",
    response_description="Список проблем за выбранную неделю",
)
def weekly_insights(
    week: date | None = Query(
        None,
        description="Любая дата нужной недели (ГГГГ-ММ-ДД). Если не указана, берётся последняя полная неделя по Москве.",
    ),
    limit: int = Query(
        30,
        ge=1,
        le=500,
        description="Максимум строк рейтинга от 1 до 500. По умолчанию 30.",
    ),
    _: User = Depends(require_pipeline_access),
) -> list[dict]:
    """Группирует завершённые классификации по категории, подкатегории и конкретной проблеме.
    Неделя начинается в понедельник по Москве. Спам, технические письма и дубликаты исключаются.
    Строки упорядочены по числу обращений, затем по абсолютному приросту к предыдущей неделе.

    `tickets` и `previous_tickets` — объём за две недели, `change_tickets` — разница.
    `standard_pct` — доля решённых обращений без уточняющих вопросов.
    `kb_status` относится к статье по теме. Тип улучшения и рекомендация модели требуют проверки.
    """
    return execute(
        f"""SELECT * FROM {q("v_topic_metrics_weekly")}
        WHERE week_start=date_trunc('week',coalesce(%s::date,
            (now() AT TIME ZONE 'Europe/Moscow')::date-7)::timestamp)::date
        ORDER BY tickets DESC,change_tickets DESC,category_id,subcategory_id,issue_id LIMIT %s""",
        (week, limit),
    )
