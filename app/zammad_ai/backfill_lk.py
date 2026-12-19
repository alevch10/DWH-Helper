"""Исправление разметки ЛК. Запуск из корня: python -m app.zammad_ai.backfill_lk."""

import argparse
import json

from app.zammad_ai.db import init_schema
from app.zammad_ai.lock import pipeline_lock
from app.zammad_ai.service import backfill_lk


def main() -> None:
    parser = argparse.ArgumentParser(description="Исправить авторазметку заявок на подключение ЛК")
    parser.add_argument("--apply", action="store_true", help="Записать изменения вместо предпросмотра")
    parser.add_argument("--limit", type=int, default=0, help="Лимит исправлений, 0 — без лимита")
    args = parser.parse_args()
    if args.limit < 0:
        parser.error("--limit не может быть отрицательным")
    with pipeline_lock("process"):
        if args.apply:
            init_schema()
        result = backfill_lk(dry_run=not args.apply, limit=args.limit)
    print(json.dumps({"dry_run": not args.apply, **result}))


if __name__ == "__main__":
    main()
