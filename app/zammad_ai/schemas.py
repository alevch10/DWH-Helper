"""Pydantic-модели API модуля Zammad AI."""

from datetime import date
from typing import Literal

from pydantic import BaseModel, Field, model_validator

from app.ollama.window import WINDOW_DESCRIPTION, NightStop


class ExtractRequest(BaseModel):
    start_date: date | None = Field(
        None,
        description="Первый день поиска по дате обновления тикета, включительно (ГГГГ-ММ-ДД). По умолчанию берётся дата последней выгрузки, но не позднее дня перед end_date. При первом запуске берётся день перед end_date.",
    )
    end_date: date | None = Field(
        None,
        description="Последний день поиска включительно (ГГГГ-ММ-ДД). По умолчанию сегодня по UTC.",
    )
    articles_limit: int = Field(
        1000,
        ge=1,
        le=10000,
        description="Для скольких тикетов загрузить переписку за вызов (1–10 000, по умолчанию 1000). Сначала берутся новые по дате создания из всей очереди DWH. Число загружаемых карточек этим параметром не ограничивается.",
    )


class ExtractResponse(BaseModel):
    start_date: date
    end_date: date
    tickets_found: int
    new_tickets: int
    articles_fetched: int


class ProcessRequest(BaseModel):
    limit: int = Field(
        0,
        ge=0,
        description="Максимум тикетов на запуск, начиная с самых новых. При 0 или пропуске берётся ZAMMADAI_BATCH_LIMIT. Если и он равен 0, ограничения нет.",
    )
    dry_run: bool = Field(
        False,
        description="При true оценивает распределение по правилам и потребность в LLM без вызовов модели и записи классификаций. Проверка дубликатов пропускается. По умолчанию false — сохранять результаты.",
    )
    llm_delay: float | None = Field(
        None,
        ge=0,
        description="Минимальный интервал между началами запросов к Ollama в секундах. 0 отключает задержку для этого запуска. При пропуске используется OLLAMA_DELAY.",
    )
    ignore_subjects: str | None = Field(
        None,
        description="Список регулярных выражений через запятую для поиска в заголовке без учёта регистра. Совпадение после встроенных масок даёт разметку rule без темы и без LLM. Заменяет список сервера только на этот запуск. Пустая строка отключает список, null оставляет настройки сервера.",
    )
    concurrency: int | None = Field(
        None,
        ge=1,
        le=16,
        description="Число параллельных задач классификации LLM от 1 до 16. При пропуске берётся OLLAMA_CONCURRENCY. Интервал llm_delay продолжает действовать.",
    )
    since_date: date | None = Field(
        None,
        description="Нижняя граница по дате создания тикета включительно (ГГГГ-ММ-ДД). При пропуске используется ZAMMADAI_CLASSIFY_SINCE_DATE. Если настройка пустая, фильтра по дате нет.",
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
    limit: int = Field(
        100,
        ge=1,
        le=1000,
        description="Максимум ещё не синхронизированных тикетов, от 1 до 1000, по умолчанию 100. Выборка по возрастанию ID.",
    )
    enabled: bool | None = Field(
        None,
        description="true разрешает запись во внешний Zammad, false отключает внешние вызовы. При пропуске используется ZAMMADAI_WRITE_ENABLED. В обоих режимах выставляется zammad_synced_at в DWH.",
    )
    digital_products_tag: str | None = Field(
        None,
        description="Поле принимается для совместимости, но обработчик его не использует. Тег цифрового продукта берётся из настроек сервера.",
    )
    duplicate_tag: str | None = Field(
        None,
        description="Поле принимается для совместимости, но обработчик его не использует. Тег дубликата берётся из настроек сервера.",
    )


class SyncResponse(BaseModel):
    eligible: int
    updated: int
    tags_added: int
    dry_run: bool
    stopped: bool = False
    errors: int


class MonitorRequest(BaseModel):
    alerts_enabled: bool | None = Field(
        None,
        description="Разрешить отправку обычных уведомлений в Bitrix24 для этого запуска. При пропуске используется BITRIX_ALERTS_ENABLED. Отключение не отменяет запись в журнал и не блокирует send_test.",
    )
    bitrix_base_url: str | None = Field(
        None,
        description="Базовый URL портала Bitrix24 без пути вебхука. При пропуске используется BITRIX_BASE_URL.",
    )
    bitrix_token: str | None = Field(
        None,
        description="Секрет входящего вебхука или пара ID владельца и секрета через косую черту. Лучше не передавать параметр и использовать BITRIX_TOKEN на сервере.",
    )
    bitrix_chat_id: str | None = Field(
        None,
        description="Адресат Bitrix24. Формат chat123 задаёт групповой чат, числовая строка — ID пользователя, пустая строка — владельца вебхука. При пропуске используется BITRIX_CHAT_ID.",
    )
    send_test: bool = Field(
        False,
        description="При true дополнительно запрашивает отправку тестового сообщения до анализа, даже если alerts_enabled=false. По умолчанию false.",
    )


class MonitorResponse(BaseModel):
    window_hours: int
    tickets_in_window: int
    baseline_avg: float
    tech_in_window: int
    alerts_sent: int
    alerts: list[str]


class BackfillRequest(BaseModel):
    scope: Literal["all", "exam", "lk", "undelivered"] = Field(
        "all",
        description="Выбор проходов. all (по умолчанию) — все три, lk — подключение ЛК, включая ЕСИА, exam — запросы результатов по email, undelivered — только Undelivered Mail Returned to Sender.",
    )
    dry_run: bool = Field(
        False,
        description="При true только подсчитать изменения без записи и создания тем. При false (по умолчанию) применить их в DWH.",
    )
    fix_resolved: bool = Field(
        True,
        description="Только для exam. При true (по умолчанию) отметить запрос решённым при наличии внешнего ответа оператора. Уже установленное true не сбрасывается.",
    )
    limit: int = Field(
        0,
        ge=0,
        description="Максимум кандидатов отдельно в каждой выборке. 0 — без ограничения. Суммарное число исправлений может превышать лимит.",
    )


class BackfillResponse(BaseModel):
    undelivered_updated: int = 0
    undelivered_category_id: int | None = None
    undelivered_subcategory_id: int | None = None
    lk_updated: int = Field(
        0, description="Заявки ЛК к исправлению или уже исправленные этим запуском"
    )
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
    min_count: int = Field(
        1,
        ge=1,
        description="Минимум тикетов с одним предложением для отправки темы на проверку LLM. По умолчанию 1. Не относится к дополнительной выборке cluster_sample.",
    )
    dry_run: bool = Field(
        False,
        description="При true вызвать LLM и показать решения без изменения разметки и справочника. По умолчанию false — применить решения.",
    )
    limit: int = Field(
        0,
        ge=0,
        description="Максимум групп предложений по убыванию частоты. 0 — без ограничения. Дополнительная выборка cluster_sample обрабатывается отдельно.",
    )
    llm_delay: float | None = Field(
        None,
        ge=0,
        description="Минимальный интервал между началами запросов к Ollama в секундах. 0 отключает задержку для этого запуска. При пропуске используется OLLAMA_DELAY.",
    )
    cluster_sample: int = Field(
        450,
        ge=0,
        description="Количество случайных тикетов после LLM без категории для дополнительного поиска повторяющихся тем. По умолчанию 450. При 0 этот этап пропускается.",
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
    stop_at: NightStop | None = Field(None, description=WINDOW_DESCRIPTION)
    mode: Literal["refine", "audit", "history", "topics"] = Field(
        "refine",
        description="refine (по умолчанию) — обращения без конкретной проблемы за 14 дней. audit — пересмотр в том числе уже детализированных за 90 дней. history — вся подходящая история. topics — последовательная проверка целых подкатегорий за всю историю, сначала непроверенные, затем давно проверенные, при равной дате сначала крупные.",
    )
    topic_limit: int = Field(
        1, ge=1, le=100,
        description="Только topics. Сколько подкатегорий разобрать последовательно за запуск (1–100). По умолчанию одну.",
    )
    revisit_days: int = Field(
        7, ge=0,
        description="Только topics. Сколько суток после создания или проверки пропускать тему. По умолчанию 7. При 0 остаётся сортировка по давности.",
    )

    @model_validator(mode="after")
    def check_topic_scope(self):
        if self.mode == "topics" and (self.days is not None or self.limit):
            raise ValueError("Для topics нужны days=null и limit=0. Используйте topic_limit.")
        return self

    dry_run: bool = Field(
        True,
        description="По умолчанию true. Модель вызывается, прогресс и отчёт сохраняются в DWH, разметка и темы не меняются. При false изменения применяются в конце анализа. Для записи после просмотра вызовите POST /zammad-ai/taxonomy/runs/{run_id}/apply без повторного вызова LLM.",
    )
    request_key: str | None = Field(
        None,
        min_length=1,
        max_length=240,
        description="Ключ повторного запроса (1–240 символов). С теми же параметрами возвращает прежний запуск. При других параметрах с тем же ключом — HTTP 409. При пропуске или null каждый вызов создаёт новое задание и возвращает сгенерированный UUID.",
    )
    category_id: int | None = Field(
        None,
        gt=0,
        description="Положительный ID одной активной верхнеуровневой категории. При пропуске рассматриваются все активные категории верхнего уровня.",
    )
    days: int | None = Field(
        None,
        gt=0,
        description="Сколько последних суток учитывать по времени создания тикета. Положительное число заменяет период режима, в том числе ограничивает history.",
    )
    limit: int = Field(
        0,
        ge=0,
        description="Максимум тикетов на всё задание после фильтрации. Первыми отбираются самые новые. 0 — все подходящие.",
    )
    batch_size: int = Field(
        12,
        ge=1,
        le=25,
        description="Максимум тикетов одной категории на пачку (1–25, по умолчанию 12). На пачку приходится запрос к LLM и при наличии предложений ещё один запрос на проверку. При повторе номера, выходе за границы пачки, нарушении схемы ответа или нечитаемом JSON после трёх попыток пачка делится пополам вплоть до одного тикета. Если один тикет обработать не удалось, запуск останавливается с ошибкой.",
    )
    concurrency: int = Field(
        2, ge=1, le=16,
        description="Сколько верхнеуровневых категорий обрабатывать одновременно (1–16, по умолчанию 2). Внутри категории пачки идут последовательно. Число потоков ограничено размером пула БД и числом категорий. Общая задержка llm_delay сохраняется. В topics всегда один поток для строгого порядка тем.",
    )
    min_subcategory: int = Field(
        20,
        ge=2,
        description="Минимум одобренных обращений для создания новой подкатегории внутри одной категории. По умолчанию 20, не меньше 2.",
    )
    min_issue: int = Field(
        10,
        ge=2,
        description="Минимум одобренных обращений для создания конкретной проблемы третьего уровня внутри подкатегории. По умолчанию 10, не меньше 2.",
    )
    min_days: int = Field(
        3,
        ge=1,
        description="Минимум разных дат создания одобренных обращений по Москве для новой темы. По умолчанию 3, минимум 1.",
    )
    agreement: float = Field(
        0.85,
        ge=0.5,
        le=1,
        description="Минимальная доля предложений одной группы, одобренных вторым проходом модели. От 0,5 до 1, по умолчанию 0,85 (85%). Это не оценка точности модели.",
    )
    weekly_limit: int = Field(
        10,
        ge=1,
        le=100,
        description="Бюджет новых подкатегорий за последние 7 суток для всех запусков детализации. От 1 до 100, по умолчанию 10. Уже созданные за период вычитаются. Проблемы третьего уровня в лимит не входят.",
    )
    llm_delay: float | None = Field(
        None,
        ge=0,
        description="Минимальный интервал между началами запросов к Ollama в секундах. 0 отключает задержку для этого запуска. При пропуске используется OLLAMA_DELAY.",
    )
