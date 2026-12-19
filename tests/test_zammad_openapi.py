"""Проверка документации без подключения к DWH и внешним API."""

import re

from fastapi import FastAPI

from app.zammad_ai import router, schemas


def test_zammad_operations_documented_in_russian():
    app = FastAPI()
    app.include_router(router.router)
    spec = app.openapi()
    for path, methods in spec["paths"].items():
        for operation in methods.values():
            for field in ("summary", "description"):
                assert re.search("[А-Яа-я]", operation[field]), (path, field)
            for param in operation.get("parameters", []):
                assert re.search("[А-Яа-я]", param["description"]), (path, param["name"])
            body = operation.get("requestBody")
            if not body:
                continue
            media = body["content"]["application/json"]
            schema = media["schema"]
            ref = next(s["$ref"] for s in schema.get("anyOf", [schema]) if "$ref" in s)
            name = ref.split("/")[-1]
            getattr(schemas, name).model_validate(media["example"])
            for key, field in spec["components"]["schemas"][name]["properties"].items():
                assert re.search("[А-Яа-я]", field["description"]), (path, key)
                assert f"`{key}`" in body["description"]
