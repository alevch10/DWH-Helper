from fastapi import FastAPI

from app.config.logger import configure_logging, get_logger
from app.config.settings import settings

from app.bitrix import polling, kb
from app.bitrix.router import router as bitrix_router
from app.db.router import router as db_router
from app.appmetrica.router import router as appmetrica_router
from app.s3.router import router as s3_router
from app.amplitude.router import router as amplitude_router
from app.etl.router import router as etl_router
from app.yandex_metrika.router import router as yandex_metrika_router
from app.data_scout.router import router as data_scout_router
from app.zammad_ai.router import router as zammad_ai_router
from app.knowledge_base.router import router as knowledge_base_router
from app.db.repository import close_repository

configure_logging(level=settings.logging.level)
logger = get_logger(__name__)

app = FastAPI(
    title=settings.title,
    openapi_tags=[{
        "name": "Zammad AI",
        "description": (
            "Обработка обращений поддержки. В **Authorize** укажите сервисный токен или токен "
            "Яндекс ID с правом записи. Введите сам токен без префикса Bearer. "
            "Основной порядок работы — `/extract`, затем `/process` и при необходимости `/sync-zammad`. "
            "Для пересмотра истории используйте `/taxonomy/refine`. Во всех примерах пути "
            "указаны относительно `/zammad-ai`."
        ),
    }],
    description=(
        f"{settings.description}\n\n"
        f"[Получить API-токен](https://oauth.yandex.ru/authorize?response_type=token&client_id={settings.yandex.client_id})"
    ),
    version=settings.version,
    debug=settings.debug,
)


@app.on_event("startup")
async def startup_event():
    if settings.bitrix.kb_sync_enabled:
        app.state.kb_stop = kb.start()
    if settings.bitrix.polling_enabled:
        app.state.bitrix_worker = polling.start()
    logger.info("Starting %s v%s", settings.title, settings.version)


@app.get("/health", tags=["Main"])
async def root():
    return {"app": settings.title, "version": settings.version, "status": "running"}


app.include_router(bitrix_router, prefix="/bitrix", tags=["Bitrix24"])
app.include_router(amplitude_router, prefix="/amplitude", tags=["Amplitude"])
app.include_router(appmetrica_router, prefix="/appmetrica", tags=["AppMetrica"])
app.include_router(
    yandex_metrika_router, prefix="/yandex_metrika", tags=["Yandex.Metrika"]
)
app.include_router(data_scout_router, prefix="/scout", tags=["Scout"])
app.include_router(zammad_ai_router, prefix="/zammad-ai", tags=["Zammad AI"])
app.include_router(
    knowledge_base_router, prefix="/kb", tags=["Knowledge Base"]
)
app.include_router(etl_router, prefix="/etl", tags=["ETL"])
app.include_router(db_router, prefix="/db", tags=["DB"])
app.include_router(s3_router, prefix="/s3", tags=["S3"])


@app.on_event("shutdown")
async def shutdown_event():
    if hasattr(app.state, "kb_stop"):
        app.state.kb_stop.set()
    if hasattr(app.state, "bitrix_worker"):
        stop, worker = app.state.bitrix_worker
        stop.set()
        worker.join(timeout=8)
    close_repository()
    logger.info("Application shutdown, DB connection pool closed")
