"""Клиент Zammad API для AI-контура."""

from datetime import date, timedelta

import httpx

from app.config.settings import settings
from app.config.logger import get_logger

logger = get_logger(__name__)


class ZammadClient:
    def __init__(self) -> None:
        cfg = settings.zammad
        self.base_url = cfg.base_url.rstrip("/")
        self.client = httpx.Client(
            base_url=self.base_url,
            headers={"Authorization": f"Token token={cfg.api_token}"},
            verify=cfg.verify_ssl,
            follow_redirects=True,
            timeout=120,
        )

    def _get(self, path: str, **params):
        r = self.client.get(path, params=params)
        r.raise_for_status()
        return r.json()

    def search_tickets_for_date(
        self, target_date: date, field: str = "created_at"
    ) -> list[dict]:
        tickets: list[dict] = []
        page = 1
        while True:
            batch = self._get(
                "/api/v1/tickets/search",
                query=f"{field}:{target_date.isoformat()}",
                expand="true",
                limit=500,
                page=page,
                with_total_count="true",
            )
            if not batch:
                break
            tickets.extend(batch)
            page += 1
        return tickets

    def search_tickets_range(
        self, start: date, end: date, field: str = "created_at"
    ) -> list[dict]:
        tickets: list[dict] = []
        day = start
        while day <= end:
            batch = self.search_tickets_for_date(day, field=field)
            tickets.extend(batch)
            day += timedelta(days=1)
        return tickets

    def articles_by_ticket(self, ticket_id: int) -> list[dict]:
        return self._get(f"/api/v1/ticket_articles/by_ticket/{ticket_id}")

    def update_ticket_fields(self, ticket_id: int, fields: dict) -> dict:
        r = self.client.put(f"/api/v1/tickets/{ticket_id}", json=fields)
        r.raise_for_status()
        return r.json()

    def add_tag(self, ticket_id: int, tag: str) -> None:
        r = self.client.post(
            "/api/v1/tags/add",
            json={"object": "Ticket", "o_id": ticket_id, "tag": tag},
        )
        if r.status_code not in (200, 201):
            logger.warning(
                "Не удалось добавить тег %s к тикету %s: %s",
                tag,
                ticket_id,
                r.text[:200],
            )

    def list_tags(self, ticket_id: int) -> list[str]:
        r = self.client.get(
            "/api/v1/tags", params={"object": "Ticket", "o_id": ticket_id}
        )
        if r.status_code != 200:
            return []
        return r.json()
