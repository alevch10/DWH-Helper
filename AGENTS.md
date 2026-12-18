# dwh_helper — карта проекта

FastAPI, Python 3.13, Poetry. Начинать с app/main.py (регистрация роутеров), app/config/settings.py (настройки из окружения), app/auth/deps.py (права API). Секреты из .env не выводить.

## Где искать изменения

- ETL: app/etl/router.py → transformer.py: process_universal_etl выбирает обработчик S3, Яндекс Метрики или AppMetrica. Преобразование — _transform_record, буферы — deduplicate_buffer и flush_table_buffer, запись — _insert_or_update_batch. Конфигурация — config_models.py и field_mappings.yaml. Примеры запросов — docs/etl/examples/.
- PostgreSQL: app/db/repository.py (пул psycopg2, ограничения размера батча), router.py и schemas.py (API). У Zammad AI и базы знаний свои db.py.
- Клиенты и маршруты выгрузок — app/amplitude, app/appmetrica, app/yandex_metrika, app/s3. Рекламная эффективность — yandex_metrika/ad_efficiency.py. Документация Метрики — docs/yandex_metrica/ (другое написание).
- /scout — app/data_scout/service.py. /kb — app/knowledge_base/service.py и markdown.py.
- /zammad-ai — app/zammad_ai/router.py → service.py. Правила и категории — rules.py и taxonomy.py, инциденты — incidents.py, блокировки — lock.py, API Zammad — zammad.py. Внешние клиенты — app/ollama и app/bitrix.

## Проверки из корня

- git status --short перед правками. Тесты — .venv/bin/python -m pytest -q (tests/ содержит ETL, KB и Zammad AI).
- Локальная сборка с отдельной DWH на хосте: docker compose -f docker-compose.local.yml -f docker-compose.dwh-local.yml up -d --build
- Локальный API — http://localhost:8001/health. Проверяет только приложение. PostgreSQL в Compose отсутствует. Дополнительный файл направляет контейнер на host.docker.internal:5434. При прямом запуске Python используются DB_* из окружения или .env. localhost внутри контейнера указывает на сам контейнер.
- Для проверки БД отдельно открыть read-only соединение с коротким таймаутом, проверить SELECT 1 и выборку из разрешённой таблицы без персональных полей.
- docker-compose.yml использует образ GHCR, порт 8000 и проверяет / вместо /health. Перед изменением деплоя сверить docs/devops/deploy.md, .github/workflows/deploy.yaml и .gitlab-ci.yml.

## Уточнения по локальной разработке (18.12.2026)

- Здесь уже есть отдельный контейнер dwh_local_postgres. Если остановлен, запустить через docker start dwh_local_postgres. Проверенный адрес с хоста — 127.0.0.1:5434. Для Python перед импортом app.config.settings взять DB_* из services.app.environment файла docker-compose.dwh-local.yml и заменить DB_HOST на 127.0.0.1 в окружении процесса. Одной замены порта при текущем .env недостаточно.
- В локальной DWH на момент проверки видны 7 базовых таблиц zammad_ai. Для проверки чтения подходит SELECT count(*) FROM zammad_ai.categories. Таблиц kb_* и целей ETL среди видимых таблиц нет.
- Обработчики /kb и /zammad-ai вызывают app/zammad_ai/db.py → init_schema, который выполняет DDL обоих модулей через общий get_repository(). Для строго read-only диагностики использовать прямое соединение. KB_DDL определён в app/knowledge_base/db.py, имя общей схемы — settings.zammadai.schema_name.
- POST /etl/transformer принимает application/x-yaml, требует require_write. Возобновление S3 — start_after_file и start_after_line, Метрики и AppMetrica — start_date. Тесты по источникам — tests/test_etl_*.py.
