"""Project KB: rebuild only page references and vectors. No local article copies."""

import fcntl
import logging
import re
import threading
import time
from html import unescape

import httpx
from fastapi import HTTPException
from app.config.settings import settings
from app.db.repository import get_repository
from .polling import call, DATA

MODEL = "qwen3-embedding:latest"
log = logging.getLogger(__name__)


def listing(method, **filters):
    out = []
    while True:
        batch = call(
            method,
            scope="GROUP",
            params={"filter": filters, "order": {"ID": "ASC"}},
            start=len(out),
        )
        if not batch:
            break
        if "SITE_ID" in filters and any(
            str(row.get("SITE_ID")) != str(filters["SITE_ID"]) for row in batch
        ):
            raise HTTPException(502, "Bitrix returned pages outside the selected site")
        if out and int(batch[0]["ID"]) <= out[-1]["id"]:
            raise HTTPException(502, "Landing pagination failed")
        out.extend(
            dict(id=int(r["ID"]), title=r["TITLE"], active=r.get("ACTIVE"))
            for r in batch
        )
        if len(batch) < 50:
            break
    return out


def pages(site):
    if not site:
        raise HTTPException(503, "Set BITRIX_KB_SITE_ID")
    return listing("landing.landing.getList", SITE_ID=site, DELETED="N")


def chunks(page):
    blocks = call(
        "landing.block.getlist",
        scope="GROUP",
        lid=page["id"],
        params={"edit_mode": False},
    )
    texts = []
    for b in blocks:
        if b.get("active") in (False, "N", 0):
            continue
        html = b.get("content")
        if html is None:
            html = call(
                "landing.block.getcontent",
                scope="GROUP",
                lid=page["id"],
                block=b["id"],
                editMode=False,
            )["content"]
        clean = re.sub(r"<(style|script)\b[^>]*>.*?</\1>", " ", html, flags=re.I | re.S)
        texts.append(unescape(re.sub("<[^>]+>", " ", clean)))
    text = " ".join(" ".join(texts).split())
    for i in range(0, len(text), 1600):
        yield page["title"] + "\n" + text[i : i + 1800]


def embed(text):
    res = httpx.post(
        settings.ollama.base_url.rstrip("/") + "/api/embed",
        json=dict(model=MODEL, input=text),
        timeout=120,
    )
    res.raise_for_status()
    vector = res.json()["embeddings"][0]
    if len(vector) != 4096:
        raise HTTPException(502, "Unexpected embedding dimension")
    return vector


def vector_status():
    return get_repository().execute(
        "SELECT default_version,installed_version FROM pg_available_extensions WHERE name='vector'"
    )


def sync():
    site = settings.bitrix.kb_site_id
    if not site:
        raise HTTPException(503, "Set BITRIX_KB_SITE_ID")
    DATA.mkdir(exist_ok=True)
    with (DATA / "kb.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise HTTPException(409, "Sync already running")
        available = vector_status()
        if not available or not available[0]["installed_version"]:
            raise HTTPException(503, "Enable pgvector in DWH")
        articles = pages(site)
        if not articles or not any(page["active"] == "Y" for page in articles):
            raise HTTPException(409, "No published pages; previous index preserved")
        rows = []
        for page in articles:
            if page["active"] != "Y":
                continue
            for n, text in enumerate(chunks(page)):
                rows.append((site, page["id"], n, MODEL, str(embed(text))))
        repo = get_repository()
        conn = repo.get_raw_connection()
        try:
            with conn.cursor() as c:
                c.execute("CREATE SCHEMA IF NOT EXISTS bitrix_kb")
                c.execute(
                    "CREATE TABLE IF NOT EXISTS bitrix_kb.chunks(site bigint,page bigint,part int,model text,embedding vector(4096),PRIMARY KEY(site,page,part))"
                )
                c.execute("DELETE FROM bitrix_kb.chunks WHERE site=%s", (site,))
                c.executemany(
                    "INSERT INTO bitrix_kb.chunks VALUES (%s,%s,%s,%s,%s::vector)", rows
                )
        except Exception:
            repo.rollback(conn)
            raise
        repo.commit(conn)
        (DATA / f"kb-{site}.last").touch()
        log.info("Bitrix KB sync pages=%s chunks=%s", len(articles), len(rows))
        return dict(pages=len(articles), chunks=len(rows))


def start():
    stop = threading.Event()

    def run():
        stamp = DATA / f"kb-{settings.bitrix.kb_site_id}.last"
        while not stop.is_set():
            try:
                if not stamp.exists() or time.time() - stamp.stat().st_mtime >= 86400:
                    sync()
            except Exception as exc:
                log.warning("Bitrix KB sync failed: %s", type(exc).__name__)
            stop.wait(900)

    threading.Thread(target=run, daemon=True, name="kb-sync").start()
    return stop
