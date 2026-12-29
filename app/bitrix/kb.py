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
import sqlite3
import hashlib
import math
from array import array
from contextlib import closing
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
        params={"edit_mode": False, "get_content": True},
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


def index_path():
    return DATA / f"kb-{settings.bitrix.kb_site_id}.sqlite3"


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def unit(vector):
    norm = math.hypot(*vector)
    if not math.isfinite(norm) or norm == 0:
        raise HTTPException(502, "Invalid embedding")
    return array("f", (v / norm for v in vector))


def vector_status():
    path = index_path()
    counts = {}
    if path.exists():
        with closing(sqlite3.connect(path)) as db:
            counts = dict(
                db.execute(
                    "SELECT page,count(*) FROM chunks WHERE model=? GROUP BY page",
                    (MODEL,),
                )
            )
    return dict(
        backend="sqlite-cosine",
        model=MODEL,
        site=settings.bitrix.kb_site_id,
        dimensions=4096,
        pages=counts,
        chunks=sum(counts.values()),
    )


def published(site):
    return {
        p["id"]: p
        for p in pages(site)
        if p["active"] == "Y" and not (site == 28 and p["id"] in (304, 305, 306))
    }


def sync():
    site = settings.bitrix.kb_site_id
    DATA.mkdir(exist_ok=True)
    with (DATA / "kb.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise HTTPException(409, "Sync already running")
        articles = published(site)
        if not articles:
            raise HTTPException(409, "No published articles; previous index preserved")
        with closing(sqlite3.connect(index_path())) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS chunks(page INTEGER,part INTEGER,model TEXT,hash TEXT,vector BLOB,PRIMARY KEY(page,part))"
            )
            rows = []
            created = 0
            for page in articles.values():
                for n, text in enumerate(chunks(page)):
                    h = digest(text)
                    old = db.execute(
                        "SELECT vector FROM chunks WHERE model=? AND hash=?", (MODEL, h)
                    ).fetchone()
                    if not old:
                        created += 1
                    rows.append(
                        (
                            page["id"],
                            n,
                            MODEL,
                            h,
                            old[0] if old else unit(embed(text)).tobytes(),
                        )
                    )
            if not rows:
                raise HTTPException(409, "Published pages contain no text")
            with db:
                db.execute("DELETE FROM chunks")
                db.executemany("INSERT INTO chunks VALUES(?,?,?,?,?)", rows)
        (DATA / f"kb-{site}.last").touch()
        return dict(
            pages=len(set(r[0] for r in rows)), chunks=len(rows), embedded=created
        )


def search(query, limit=4):
    if not index_path().exists():
        raise HTTPException(409, "Run /bitrix/kb/sync first")
    q = unit(embed(query))
    with closing(sqlite3.connect(index_path())) as db:
        ranked = sorted(
            (
                (math.sumprod(q, array("f", vec)), pid, n, h)
                for pid, n, h, vec in db.execute(
                    "SELECT page,part,hash,vector FROM chunks WHERE model=?", (MODEL,)
                )
            ),
            reverse=True,
        )
    articles = published(settings.bitrix.kb_site_id)
    cache = {}
    hits = []
    for score, pid, n, h in ranked[:limit]:
        if pid not in articles:
            continue
        if pid not in cache:
            cache[pid] = list(chunks(articles[pid]))
        parts = cache[pid]
        if n < len(parts) and digest(parts[n]) == h:
            hits.append(
                dict(
                    page=pid,
                    part=n,
                    title=articles[pid]["title"],
                    score=round(score, 5),
                    text=parts[n],
                )
            )
    return hits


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
