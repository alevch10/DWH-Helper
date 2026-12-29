from urllib.parse import parse_qsl

from contextlib import closing
from pydantic import BaseModel, Field
from app.auth.deps import require_write
from app.bitrix import polling, kb, tickets, robot
from fastapi import Depends, APIRouter, Request, Response
from starlette.concurrency import run_in_threadpool

from app.bitrix.relay import relay
from app.config.logger import get_logger
from app.config.settings import settings

router = APIRouter(
    dependencies=[Depends(require_write)],
    responses={
        401: {"description": "Требуется Bearer"},
        403: {"description": "Требуется write"},
        502: {"description": "Ошибка Битрикса"},
        503: {"description": "Проверьте настройки"},
    },
)
logger = get_logger(__name__)

example = {
    "event": "ONIMBOTMESSAGEADD",
    "auth[application_token]": "",
    "data[BOT][123][BOT_ID]": "123",
    "data[PARAMS][FROM_USER_ID]": "42",
    "data[PARAMS][DIALOG_ID]": "42",
    "data[PARAMS][MESSAGE_ID]": "101",
    "data[PARAMS][MESSAGE_TYPE]": "P",
    "data[PARAMS][CHAT_TYPE]": "P",
    "data[PARAMS][MESSAGE]": "Проверка",
    "data[USER][IS_BOT]": "N",
    "data[USER][IS_EXTRANET]": "N",
}


def result(code, reason):
    log = logger.warning if code >= 400 else logger.info
    log("Bitrix bot status=%s reason=%s", code, reason)
    return Response(status_code=code)


@router.post(
    "/events",
    response_class=Response,
    summary="Проверить старый обработчик v1 вручную (write)",
    responses={
        code: {"description": description}
        for code, description in {
            200: "Переслано или повторная доставка",
            204: "Событие пропущено",
            400: "Неверные поля",
            403: "Токен или ID бота не совпадает",
            413: "Более 512 КиБ",
            415: "Ожидается URL-encoded форма",
            502: "Ошибка пересылки или хранилища",
            503: "Бот не настроен",
        }.items()
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/x-www-form-urlencoded": {
                    "schema": {
                        "type": "object",
                        "properties": {
                            key: {"type": "string", "example": value}
                            for key, value in example.items()
                        },
                        "required": ["event", "auth[application_token]"],
                        "additionalProperties": {"type": "string"},
                    }
                }
            },
        }
    },
)
async def events(request: Request):
    """Помимо Bearer с write нужен auth[application_token] в теле формы. Замените 123 в имени и значении поля BOT на ID вашего бота. Реальный запрос отправит сообщение получателю. Используйте только обезличенный текст."""
    if (
        request.headers.get("content-type", "").split(";")[0].strip().lower()
        != "application/x-www-form-urlencoded"
    ):
        return result(415, "unsupported_content_type")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > 524288:
            return result(413, "too_large")
        body.extend(chunk)
    try:
        form = dict(parse_qsl(body.decode(), errors="strict", max_num_fields=4096))
    except ValueError:
        return result(400, "invalid_form")
    try:
        code, reason = await run_in_threadpool(relay, form, settings.bitrix)
    except Exception as exc:
        return result(502, type(exc).__name__)
    return result(code, reason)


class Registration(BaseModel):
    code: str = Field(pattern=r"^[a-zA-Z0-9_]{3,40}$", examples=["clinic_support_test"])
    name: str = Field(min_length=1, max_length=60, examples=["Поддержка (тест)"])


class Message(BaseModel):
    text: str = Field(min_length=1, max_length=1500, examples=["Проверка связи"])


@router.post("/register", summary="Создать нового бота в режиме fetch")
def register(body: Registration) -> dict[str, int]:
    """Создаёт бота на портале. Укажите полученный botId в BITRIX_BOT_ID и пересоздайте контейнер."""
    result = polling.call(
        "imbot.v2.Bot.register",
        fields={
            "code": body.code,
            "properties": {"name": body.name},
            "type": "bot",
            "eventMode": "fetch",
            "botToken": polling.token(),
        },
    )
    return {"botId": int(result["bot"]["id"])}


@router.post("/send", summary="Отправить тестовое ЛС настроенному получателю")
def send(body: Message) -> dict[str, int]:
    return {"messageId": polling.send(body.text)}


@router.post(
    "/poll",
    summary="Забрать и обработать до 10 событий сейчас",
    responses={409: {"description": "Опрос уже идёт"}},
)
def poll() -> dict[str, int]:
    """Реальная пересылка с сохранением позиции. Работает и при отключённом автоматическом опросе."""
    return polling.poll(manual=True)


class PollStatus(BaseModel):
    enabled: bool
    intervalSeconds: int
    botId: str
    offset: int
    lastAttemptUnix: float | None
    lastSuccessUnix: float | None


@router.get("/status", summary="Настройки и последняя активность опроса без секретов")
def status() -> PollStatus:
    cfg = settings.bitrix
    with closing(polling.state()) as db:
        row = db.execute(
            "SELECT pos,attempt,success FROM queue WHERE bot=?", (cfg.bot_id,)
        ).fetchone()
    pos, attempt, success = row or (0, 0, 0)
    return PollStatus(
        enabled=cfg.polling_enabled,
        intervalSeconds=polling.INTERVAL,
        botId=cfg.bot_id,
        offset=pos,
        lastAttemptUnix=attempt or None,
        lastSuccessUnix=success or None,
    )


@router.get("/check", summary="Проверить доступность методов v2 на портале")
def check() -> dict[str, bool]:
    return {
        method: bool(polling.call("method.get", name=method)["isAvailable"])
        for method in (
            "imbot.v2.Bot.register",
            "imbot.v2.Event.get",
            "imbot.v2.Chat.Message.send",
        )
    }


@router.get("/stages", summary="Стадии проекта и их ID")
def project_stages() -> dict[str, int]:
    return tickets.stages()


@router.get("/kb/sites", summary="Доступные базы знаний групп")
def sites() -> list[dict]:
    return kb.listing("landing.site.getList", DELETED="N")


@router.get("/kb/pages", summary="Проверить страницы базы, включая пустые")
def kb_pages(site_id: int = 0) -> list[dict]:
    return kb.pages(site_id or settings.bitrix.kb_site_id)


@router.get("/kb/vector", summary="Состояние локального индекса")
def vector() -> dict:
    return kb.vector_status()


@router.post("/kb/sync", summary="Обновить только векторы опубликованных страниц")
def kb_sync() -> dict[str, int]:
    return kb.sync()


class KBQuery(BaseModel):
    question: str = Field(min_length=2, max_length=3000)


class Scenario(KBQuery):
    history: list[str] = Field(default_factory=list, max_length=5)


@router.post("/rag/search", summary="Найти до четырёх опубликованных фрагментов")
def search(body: KBQuery) -> list[dict]:
    return kb.search(body.question)


@router.post(
    "/ai/test", summary="Проверить решение без отправки сообщений и изменения задач"
)
def simulate(body: Scenario) -> dict:
    return robot.decide(
        "\n".join([*body.history, body.question]), len(body.history) // 2
    )
