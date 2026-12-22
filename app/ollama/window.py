"""Ежедневное окно ночных задач. Ручные запросы без stop_at не ограничены."""

from datetime import datetime
from typing import Annotated
from zoneinfo import ZoneInfo

from pydantic import Field

NightStop = Annotated[
    str,
    Field(
        pattern=r"^(?:01:(?:0[1-9]|[1-5][0-9])|(?:0[2-9]|1[0-9]|2[0-3]):[0-5][0-9])$"
    ),
]
WINDOW_DESCRIPTION = (
    "Конец окна работы Ollama в Москве (ЧЧ:ММ, с 01:01 до 23:59). "
    "При указании запросы начинаются с 01:00 до указанного времени, без него ограничений нет."
)


class WindowClosed(Exception):
    """Время для новых запросов закончилось."""


def window_open(stop_at: str | None, now: datetime | None = None) -> bool:
    if stop_at is None:
        return True
    zone = ZoneInfo("Europe/Moscow")
    current = (now.astimezone(zone) if now else datetime.now(zone)).strftime("%H:%M")
    return "01:00" <= current < stop_at
