from urllib.parse import parse_qsl

from fastapi import APIRouter, Request, Response
from starlette.concurrency import run_in_threadpool

from app.bitrix.relay import relay
from app.config.logger import get_logger
from app.config.settings import settings

router = APIRouter()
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
    summary="Принять личное сообщение бота Битрикс24",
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
    """Авторизация через auth[application_token] в теле формы. Замените 123 в имени и значении поля BOT на ID вашего бота. Реальный запрос отправит сообщение получателю. Используйте только обезличенный текст."""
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
