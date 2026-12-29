# DWH Helper

Python-приложение для работы с данными продуктовой аналитики.
Цель приложения: собирать данные из разных систем (Amplitude, AppMetrica, Яндекс.Метрика, Zammad) и приводить их в удобный формат для хранения внутри DWH компании.

Название: DWH Helper
Создатель: Андрей Левченко aa.levchenko@severmed.com

## Стек

- Python 3.13
- FastAPI + uvicorn
- httpx (HTTP-клиенты)
- Pydantic v2 / pydantic-settings
- psycopg2 (PostgreSQL)
- boto3 (S3)

## Структура проекта

```
app/
├── amplitude/             # Интеграция с Amplitude API
│   ├── client.py          # Асинхронный клиент для выгрузки событий из Amplitude
│   ├── router.py          # Эндпоинты для экспорта данных Amplitude
│   └── export_utils.py    # Сбор данных за период в .ndjson
│
├── appmetrica/            # Интеграция с AppMetrica API
│   ├── client.py          # Асинхронный клиент для AppMetrica
│   └── router.py          # Эндпоинты для работы с AppMetrica
│
├── auth/                  # Аутентификация и авторизация
│   ├── deps.py            # Зависимости FastAPI (require_read, require_write)
│   └── schemas.py         # Pydantic-модели пользователя
│
├── bitrix/                # Клиент уведомлений Bitrix24
│   └── client.py          # send_notification(): системное уведомление / сообщение в чат
│
├── config/                # Конфигурация приложения
│   ├── settings.py        # Pydantic BaseSettings с вложенными блоками (DB, S3, Zammad, Ollama…)
│   └── logger.py          # Настройка логирования
│
├── data_scout/            # Профилирование структуры данных в S3
│   ├── service.py
│   └── router.py          # GET /scout/data_analysis
│
├── db/                    # Работа с PostgreSQL DWH
│   ├── repository.py      # DBRepository — пул соединений, батчинг, execute/upsert
│   ├── router.py          # FastAPI-эндпоинты GET/POST для таблиц DWH
│   └── schemas.py         # Pydantic-модели таблиц DWH
│
├── etl/                   # ETL-процессор: трансформация и загрузка в DB
│   ├── field_mappings.yaml# Конфиг маппинга полей (permanent + changeable)
│   ├── transformer.py
│   ├── utils.py
│   └── router.py          # POST /etl/transform/user-properties
│
├── knowledge_base/        # База знаний поддержки (markdown-документы по темам обращений)
│   ├── db.py              # DDL таблицы kb_articles (схема zammad_ai)
│   ├── markdown.py        # Сериализация статьи в markdown и обратно (round-trip)
│   ├── service.py         # CRUD, коэффициент стандартности, этап update-docs (LLM-черновики)
│   ├── schemas.py         # Pydantic-модели API
│   └── router.py          # FastAPI-эндпоинты /kb/*
│
├── ollama/                # Универсальный клиент LLM Ollama
│   └── client.py          # OllamaClient с rate limiter (локальный или через БД)
│
├── s3/                    # Операции с S3-совместимым хранилищем
│   ├── client.py          # Boto3 S3-клиент (upload, download, list, delete, patch)
│   └── router.py          # Эндпоинты для работы с объектами S3
│
├── yandex_metrika/        # Интеграция с Яндекс.Метрикой
│   ├── client.py
│   ├── schemas.py
│   ├── services.py
│   ├── ad_efficiency.py
│   └── router.py
│
├── zammad_ai/             # AI-контур поддержки Zammad
│   ├── zammad.py          # Клиент Zammad API (поиск, статьи, обновление полей, теги)
│   ├── db.py              # Схема zammad_ai в DWH и SQL-хелперы
│   ├── text_utils.py      # Очистка HTML, парсинг шапок, метрики жизненного цикла, FCR
│   ├── rules.py           # Ignore-лист, спам, техсообщения, regex-парсер результатов, сходство ≥70%
│   ├── lock.py            # Распределённая блокировка стадий (pg_try_advisory_lock → HTTP 429)
│   ├── taxonomy.py        # Построение таксономии категорий с нуля через LLM
│   ├── service.py         # Оркестрация: extract → process → sync → monitor
│   ├── schemas.py         # Pydantic-модели запросов и ответов API
│   └── router.py          # FastAPI-эндпоинты /zammad-ai/*
│
└── main.py                # Точка входа: создание FastAPI, подключение роутеров
```

## Конфигурация

Переменные задаются в `.env` (пример — в `.env.example`). Используется вложенный
разделитель `_` (`env_nested_delimiter="_"`), поэтому блоки настроек не содержат
подчёркиваний в имени (`db`, `s3`, `appmetrica`, `zammad`, `ollama`, `zammadai`, `bitrix`).

### Основные блоки

| Блок в `settings` | Префикс переменных | Назначение |
|---|---|---|
| `settings.db` | `DB_*` | Подключение к PostgreSQL DWH |
| `settings.s3` | `S3_*` | S3-хранилище |
| `settings.appmetrica` | `APPMETRICA_*` | AppMetrica API |
| `settings.amplitude` | `AMPLITUDE_*` | Amplitude API (web/mobile) |
| `settings.yandexmetrica` | `YANDEXMETRICA_*` | Яндекс.Метрика |
| `settings.yandex` | `YANDEX_CLIENT_*` | OAuth Яндекс.ID |
| `settings.zammad` | `ZAMMAD_*` | Подключение к Zammad API |
| `settings.ollama` | `OLLAMA_*` | LLM Ollama и rate limiter |
| `settings.zammadai` | `ZAMMADAI_*` | Параметры пайплайна классификации Zammad |
| `settings.bitrix` | `BITRIX_*` | Уведомления в Bitrix24 |

### Настройки Zammad AI, Ollama и Bitrix24

```env
# --- Zammad ---
ZAMMAD_BASE_URL=
ZAMMAD_API_TOKEN=change-me
ZAMMAD_VERIFY_SSL=false

# --- Ollama ---
OLLAMA_BASE_URL=
OLLAMA_MODEL=qwen3.8:27b
# минимальная пауза между вызовами LLM в секундах (дефолт 15)
OLLAMA_DELAY=15
OLLAMA_CONCURRENCY=2
OLLAMA_TIMEOUT=600
OLLAMA_NUM_CTX=16384
OLLAMA_MAX_CONV_CHARS=8000

# --- Zammad AI pipeline ---
ZAMMADAI_ENABLED=false
# статический токен для Airflow (принимается как Bearer вместо OAuth Яндекс.ID)
ZAMMADAI_SERVICE_TOKEN=
ZAMMADAI_SCHEMA_NAME=zammad_ai
ZAMMADAI_DEDUP_WINDOW_DAYS=1
ZAMMADAI_BATCH_LIMIT=0
ZAMMADAI_IGNORE_SUBJECTS=Undelivered Mail.*,Недоставленное сообщение,mailer-daemon,Delivery Status Notification,Your mailbox is almost full,Запрос отправки обследования по email,Запрос отправки анализа по email,Запрос отправки заключения врача по email,Обратная связь по функционалу FAQ.*
ZAMMADAI_SPAM_SUBJECTS=
# запись обратно в Zammad (по умолчанию выключена — dry-run)
ZAMMADAI_WRITE_ENABLED=false
ZAMMADAI_DIGITAL_PRODUCTS_TAG=Вопрос по цифровым продуктам
ZAMMADAI_TECH_MESSAGES_TAG=Технические сообщения
ZAMMADAI_SPAM_TAG=spam
ZAMMADAI_DUPLICATE_TAG=Дубликат
# база знаний: покрытие ИИ и генерация документации
ZAMMADAI_KB_COVERAGE_THRESHOLD=0.8
ZAMMADAI_KB_MIN_BASIS=10
ZAMMADAI_KB_SAMPLE_TICKETS=30
ZAMMADAI_KB_UPDATE_LIMIT=5
# авторасширение таксономии в конце /process: мин. число тикетов с предложением темы
ZAMMADAI_TAXONOMY_AUTOGROW_MIN_COUNT=5

# --- Bitrix24 alerts ---
BITRIX_ALERTS_ENABLED=false
BITRIX_BASE_URL=https://tasks.avaclinic.ru
BITRIX_TOKEN=
BITRIX_USER_ID=
BITRIX_CHAT_ID=
BITRIX_SPIKE_RATIO=2.0
BITRIX_SPIKE_MIN_COUNT=15
BITRIX_WINDOW_HOURS=3
BITRIX_COOLDOWN_HOURS=6
```

## Модули приложения

### Amplitude Integration (`/amplitude`)

Интеграция с сервисом [Amplitude](http://app.amplitude.com/): выгружает сырые исторические данные посуточно в единый `.ndjson` и архивирует в `.zip` для скачивания.

```bash
GET /amplitude/export?start=YYYYMMDD&end=YYYYMMDD&source=web|mobile
```

- `start` — начальная дата (YYYYMMDD), час по умолчанию `00`
- `end` — конечная дата (YYYYMMDD), час по умолчанию `23`
- `source` — `web` или `mobile`

Пример:
```bash
curl -OJ "http://localhost:8000/amplitude/export?start=20240201&end=20240207&source=web"
```

### AppMetrica Integration (`/appmetrica`)

Интеграция с [AppMetrica](https://appmetrica.yandex.ru/): выгрузка сырых данных посуточно в `.json` / `.csv` и архивация в `.zip`.

```bash
GET /appmetrica/ping
GET /appmetrica/export?skip_unavailable_shards=false&date_since=2026-02-12%2000%3A00%3A00&date_until=2026-02-12%2018%3A00%3A00&date_dimension=default&use_utf8_bom=true
```

### YandexMetrica Integration (`/yandex_metrika`)

Интеграция с [Яндекс.Метрикой](https://metrika.yandex.ru/): выгрузка данных по частям в `.csv` и архивация в `.zip`.

### Data Scout (`/scout`)

Профилирование структуры данных, лежащих в S3 (поиск `.zip`-архивов по префиксу и построение YAML-профиля схемы):

```bash
GET /scout/data_analysis?path=amplitude_exports/2024/
```

### Auth

Сервис аутентификации:
- Проверка личности через OAuth-токен Яндекс.ID: `https://oauth.yandex.ru/authorize?response_type=token&client_id={CLIENT_ID}`.
- `require_read` — доступ на чтение, `require_write` — доступ на запись/изменение.
- Права выдаются через переменные `AUTH_READ_ACCESS` и `AUTH_WRITE_ACCESS` (логины через запятую).
- Для стадий пайплайна Zammad AI дополнительно поддерживается статический токен `ZAMMADAI_SERVICE_TOKEN` (используется Airflow).

### Config

Пакет конфигурации приложения (`app/config/settings.py`) и логирования (`app/config/logger.py`). Новые интеграции описываются отдельным `BaseModel`-классом с простыми дефолтами и добавляются в `Settings`.

### DB (`/db`)

Модуль для работы с таблицами PostgreSQL DWH:
- Подключение через `psycopg2.pool.ThreadedConnectionPool` (`autocommit=True`, `RealDictCursor`).
- Единый репозиторий `DBRepository`: общие методы (`insert_batch`, `select`, `execute`, `upsert_batch`, `get_raw_connection`) + специфические методы модулей.
- Динамический расчёт лимита строк в INSERT с учётом лимита PostgreSQL (65 535 параметров) и `DB_SAFETY_FACTOR`.
- Автоматическое чанкование, возврат ID через `RETURNING`, строгая валидация дат ISO 8601, `ON CONFLICT` для permanent/changeable свойств.

**Таблицы:**
- `events_part` — события пользователей с устройством и сессией
- `mobile_devices` — метаданные мобильных устройств
- `permanent_user_properties` — статические свойства пользователя
- `changeable_user_properties` — изменяемые свойства с историей
- `technical_data` — техническая информация Amplitude
- `tmp_event_properties` — свойства событий (JSONB)
- `tmp_user_properties` — сырые свойства пользователей (JSONB) с флагом `migrated`
- `user_locations` — геолокационные данные
- Схемы `yandex_metrika.*`, `amplitude_web.*`, `zammad_ai.*`

**GET Endpoints** (фильтрация по `pk`, `limit`, `sort_by`, `sort_dir`, `migrated`):
```bash
GET /db/events-part
GET /db/mobile-devices
GET /db/permanent-user-properties
GET /db/changeable-user-properties
GET /db/technical-data
GET /db/event-properties
GET /db/user-properties
GET /db/user-locations
```

**POST Endpoints** — пакетная вставка (`{"data": [{...}, ...]}`):
```bash
POST /db/events-part
POST /db/mobile-devices
POST /db/permanent-user-properties
POST /db/changeable-user-properties
POST /db/technical-data
POST /db/event-properties
POST /db/user-properties
POST /db/user-locations
```

### ETL (`/etl`)

Трансформация данных систем аналитики в формат таблиц DWH по конфигу `field_mappings.yaml`.

### S3 (`/s3`)

Операции с S3-совместимым хранилищем (AWS S3 / Selectel / MinIO):

```bash
GET    /s3/objects?prefix=folder/
GET    /s3/object-info?key=object-key
GET    /s3/download?key=object-key
POST   /s3/upload?key=path/to/file      # multipart/form-data
PUT    /s3/update?key=path/to/file      # multipart/form-data
PATCH  /s3/patch?key=path/to/file&offset=0
DELETE /s3/delete?key=path/to/file
```

### Ollama (`app/ollama`)

Универсальный синхронный клиент `OllamaClient` (`app/ollama/client.py`):
- Вызов `chat(system, user, schema=None)` со structured output (JSON Schema) и ретраями.
- Rate limiter с паузой `OLLAMA_DELAY` (дефолт 15 сек):
  - если передана `rate_limit_table` (например, `"zammad_ai.meta"`), время последнего вызова хранится в БД под `FOR UPDATE` — пауза соблюдается между всеми uvicorn-воркерами и контейнерами;
  - иначе используется локальный потокобезопасный rate limiter.

### Bitrix24 (`app/bitrix`)

Клиент `send_notification(message, cfg=None)` (`app/bitrix/client.py`) через входящий вебхук со скоупом `im`:
- Если `BITRIX_CHAT_ID` пустой или числовой — отправляет системное уведомление (`im.notify.system.add`) пользователю `USER_ID` (по умолчанию — владельцу вебхука из URL `/rest/{user_id}/{token}/`).
- Если `BITRIX_CHAT_ID=chatNNN` — отправляет сообщение (`im.message.add`) в групповой чат.

### Zammad AI (`/zammad-ai`)

AI-контур поддержки Zammad:
- **Выгрузка:** инкрементальная загрузка тикетов и статей в схему `zammad_ai` DWH, парсинг шапок (`ФИО`, `ЭМК`, `Город`, `Телефон`, `Почта`, `Версия приложения`).
- **Метрики:** `first_agent_response_at`, ответ клиента на уточняющий вопрос, FCR (реплики «Спасибо!» не считаются переоткрытием; автоответы клиники исключаются).
- **Обработка без LLM:** ignore-лист тем, спам, технические уведомления, regex-парсер шаблона «Запрос отправки обследования по email» (включая детерминированный дедуп по ЭМК + исследованию), классификатор сходства ≥70%.
- **LLM (Ollama):** классификация остальных обращений по таксономии, ярлык проблемы, `exam_name`, уточняющие вопросы и итоговый ответ оператора; дедупликация по ЭМК + сверка текстов через LLM; построение таксономии с нуля.
- **Запись в Zammad:** обновление `type`, `root_cause`, `root_cause_subitem` (без перезаписи ручных правок оператора) и тегов «Вопрос по цифровым продуктам», «Технические сообщения», `spam`, `Дубликат`. По умолчанию выключено (`ZAMMADAI_WRITE_ENABLED=false` и `enabled=false` в запросе).
- **Мониторинг:** детектор всплесков общего потока и технических писем с антифлудом и отправкой алертов в Bitrix24.
- **Защита от параллельных запусков:** PostgreSQL advisory lock (`app/zammad_ai/lock.py`) — при повторном вызове занятой стадии возвращается `HTTP 429`.

**Endpoints (вызываются из Airflow HttpOperator):**

| Метод | Описание | Основные параметры тела |
|---|---|---|
| `POST /zammad-ai/extract` | Выгрузка тикетов и статей | `start_date`, `end_date` |
| `POST /zammad-ai/process` | Парсинг, дедуп, правила и LLM-классификация | `limit` (0 = без лимита), `dry_run`, `llm_delay`, `ignore_subjects`, `since_date` |
| `POST /zammad-ai/sync-zammad` | Запись полей и тегов в Zammad | `limit`, `enabled` (дефолт `false`) |
| `POST /zammad-ai/monitor` | Проверка аномалий и алерты | `alerts_enabled`, `bitrix_base_url, bitrix_token`, `bitrix_chat_id`, `send_test` |
| `POST /zammad-ai/taxonomy/build` | Построение таксономии с нуля | query: `sample_size` (дефолт 120) |
| `GET /zammad-ai/status` | Статистика по обработанным тикетам | — |

Авторизация: OAuth Яндекс.ID (`require_write`) или `Authorization: Bearer <ZAMMADAI_SERVICE_TOKEN>`.
DAG: `zammad_ai_dag.py` в репозитории `dag/dag/zammad`.

Пример вызова статуса:
```bash
TOKEN=$(grep '^ZAMMADAI_SERVICE_TOKEN=' .env | cut -d= -f2)
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8000/zammad-ai/status
```

## API Documentation

- **Swagger UI:** http://localhost:8000/docs
- **ReDoc:** http://localhost:8000/redoc
- **OpenAPI JSON:** http://localhost:8000/openapi.json

---

## Development

### Тесты
```bash
.venv/bin/python -m pytest tests/ -q
```

### Проверка синтаксиса
```bash
poetry run python -m py_compile app/**/*.py
```

### Просмотр конфигурации
```bash
poetry run python -c "from app.config.settings import settings; print(settings)"
```

## Запуск

### Локально

1. Установите Poetry и зависимости:
```bash
pip install poetry
poetry install
cp .env.example .env # Отредактируйте .env под свои ключи и параметры
poetry run uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

### Локально в Docker

```bash
docker compose -f docker-compose.local.yml up -d --build
```

### Локальный стенд с тестовым DWH (PostgreSQL на порту 5434)

`docker-compose.dwh-local.yml` подключает приложение к локальному контейнеру `dwh_local_postgres` (`localhost:5434`, БД `dwh`), не затрагивая боевой DWH:

```bash
docker compose -f docker-compose.local.yml -f docker-compose.dwh-local.yml up -d --build
```

Приложение будет доступно на `http://localhost:8001`.

## Бот Битрикс24 — polling v2

Все операции /bitrix требуют Bearer пользователя с правом write. Используйте /docs → Authorize через HTTPS или защищённый туннель. Не передавайте токены по открытому HTTP. Сам Swagger остаётся общим.

1. В .env заполните BITRIX_BOT_WEBHOOK_URL (HTTPS REST-вебхук с imbot), BITRIX_RECIPIENT_ID и новый независимый BITRIX_BOT_TOKEN (сгенерируйте локально командой openssl rand -hex 20). Сохраните токен для всех будущих вызовов. BITRIX_POLLING_ENABLED=false. Пересоздайте контейнер.
2. GET /bitrix/check проверяет доступность методов. POST /bitrix/register создаёт реального бота fetch по code и name. Выполните один раз. Запишите botId в BITRIX_BOT_ID, пересоздайте контейнер. Для v2 BITRIX_CLIENT_ID и BITRIX_EVENT_TOKEN не нужны.
3. POST /bitrix/send отправляет текст настроенному получателю. Напишите новому боту в ЛС, вызовите POST /bitrix/poll для реальной обработки до 10 событий. GET /bitrix/status показывает состояние очереди и время последнего успешного запроса в Unix-секундах.
4. Установите BITRIX_POLLING_ENABLED=true и пересоздайте контейнер. Автоматический опрос раз в 10 секунд. Ручной вызов может выполняться чаще. Старая ручка POST /bitrix/events требует одновременно write и токен события v1. Прямой webhook из Битрикса без Bearer больше не работает.

Один сервер Linux с общим постоянным томом /app/data для воркеров. Файловая блокировка исключает параллельный опрос. SQLite bitrix_v2.db хранит позицию очереди и идентификаторы пересланных сообщений. Не запускайте других потребителей того же бота. После ошибки очередь повторится, при неоднозначном результате отправки возможен дубль. Длительная ошибка на одном сообщении задерживает очередь. Используйте обезличенный текст.

## Проект 351 — пилот

Оба режима выключены по умолчанию. Сначала проверьте через Swagger с write:

* GET /bitrix/stages — нужны «Создано», «В работе», «Закрыто». ID определяются по названию. Проверьте, что «Создано» — первая стадия.
* GET /bitrix/kb/sites и GET /bitrix/kb/pages?site_id=... — выбрать сайт именно группы 351 по названию и страницам. ID сайта не равен автоматически номеру проекта.
* GET /bitrix/kb/vector — модель, размерность, число фрагментов и распределение по страницам.


BITRIX_WORK_WEBHOOK_URL — отдельный HTTPS-вебхук с task, im, landing от участника проекта с правами на задачи, чаты и БЗ. Без него используется BITRIX_BOT_WEBHOOK_URL. Сохраните существующие настройки polling. Не используйте вебхук администратора без необходимости.

Для задач задайте BITRIX_TICKETS_ENABLED=true, BITRIX_PROJECT_ID=351 и BITRIX_OPERATOR_ID (числовой ID оператора). При BITRIX_EMPLOYEE_CREATOR=true постановщиком указываем отправителя, что может открыть ему чат, команды и служебные данные. Проверьте права на тестовой задаче. По умолчанию постановщик — владелец вебхука. Один сотрудник — одна текущая задача. Перевод в «В работе» разрешает пересылку обычного текста ответственного оператора при ближайшем чтении. Стадия проверяется в момент опроса, не отправки. Не пишите внутренние заметки в этом чате. Дождитесь ответа в боте до закрытия. «Закрыто» или завершение прекращает маршрутизацию. Сама колонка не завершает задачу в Bitrix. Вложения и редактирование не поддерживаются. Тестировать с другого аккаунта. Потеря ./data разрывает связи, при сбое между отправкой и записью курсора возможны повторы. Сканирование последовательное, рассчитано на малый поток.

### Поиск и пробный ответ

1. Задайте BITRIX_KB_SITE_ID=28. Проверьте OLLAMA_BASE_URL, OLLAMA_MODEL и доступ к landing через BITRIX_WORK_WEBHOOK_URL. Не меняйте модель остальных сервисов без необходимости. Для первого запуска оставьте BITRIX_AI_ENABLED=false.
2. GET /bitrix/kb/pages показывает ID статей. Нужна опубликованная страница ACTIVE=Y с текстом. Служебные страницы 304–306 базы 28 исключены. POST /bitrix/kb/sync без тела обновляет data/kb-28.sqlite3 на постоянном томе. В индексе только ID, номер фрагмента, хеш и нормированный float32-вектор qwen3-embedding:latest. Неизменённые фрагменты не векторизуются повторно. При смене весов под тем же тегом требуется пересборка с чистым индексом. BITRIX_KB_SYNC_ENABLED=true включает ежедневное обновление. Модуль knowledge_base и PostgreSQL для индекса не используются.
3. POST /bitrix/rag/search с JSON {"question":"Как проверить фото врача?"} возвращает до четырёх совпадений с точной косинусной близостью. Текст перечитывается из Битрикса при поиске. Изменённые и снятые с публикации фрагменты не выдаются. После правки статьи вызовите sync.
4. POST /bitrix/ai/test принимает тот же JSON и необязательную историю, например {"history":["Не отображается фото","В каком разделе?"],"question":"В карточке врача"}. Тест без записи в задачи, видит все опубликованные статьи. Проверьте известный вопрос, неполный и заведомо посторонний. Порог BITRIX_AI_MIN_SCORE=0.55 — стартовое значение для проверки, не вероятность правильности.
5. Для автоматической работы включите polling, заявки и BITRIX_AI_ENABLED=true, заполните BITRIX_AI_PAGES списком ID проверенных страниц для сотрудников через запятую. Пустой список приводит к эскалации. Пересоздайте контейнер. Отключение AI возвращает ручной режим. Поддерживаются только новые события. Отдельный поток проверяет задания каждые 5 секунд. Стадии должны называться Создано, Обработка роботом, Ожидание ответа, Передано оператору, В работе, Закрыто. Для завершения нужны права tasks.task.complete и tasks.task.update. Текст ответа должен быть прямой цитатой опубликованной инструкции. После двух уточнений дальнейшие вопросы эскалируются. Проверяйте сигналы о сбоях, отправка сообщений и обновление задач не атомарны. Используйте обезличенные обращения, их текст передаётся в корпоративную Ollama без автоматического удаления персональных данных.

### Следующий этап — инструменты робота

Общий реестр разрешённых функций для /help, команд оператора и Ollama. /find-doctor ФИО — поиск кандидатов, при совпадениях уточнить ID, получить разрешённую карточку и проверить фото по ID (наличие, доступность, реальный MIME, размеры и соответствие формату приложения). Нужны контракт источника и критерии формата. Никаких произвольных SQL/URL от модели. Ответ с внутренними полями только оператору в закрытом канале. Пока команда возвращает справку, автоответы регулирует BITRIX_AI_ENABLED.

Для коробок с доступным task.item.add включите BITRIX_LEGACY_TASK_ADD=true после проверки создания тестовой задачи. Меняется только создание, чтение остаётся через tasks.task.get. По умолчанию используется tasks.task.add. Повторного запроса другим методом при ошибке нет.

### Диалог и обратная связь

В режиме заявок приветствие приходит при первом ONIMBOTV2JOINCHAT личного диалога или по /start. Повторное открытие существующего чата может не создавать событие. Имя и отчество берутся из отдельных полей события при наличии. До закрытия в SQLite временно сохраняется обращение по имени. После создания бот сообщает номер задачи. На стадии «Закрыто» или при завершении задачи приходит опрос. Ответьте «Да 5 Спасибо» либо сначала «Нет», затем «2 Нужна помощь». Оценка без да/нет сразу уходит BITRIX_RECIPIENT_ID (резервный адресат BITRIX_OPERATOR_ID). После оценки можно написать /comment и текст до нового обращения. Комментарии и оценки не архивируются в DWH. /skip завершает опрос, /new и текст начинает вопрос после закрытия. Чтобы проверить старый диалог, используйте /start.
