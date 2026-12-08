"""The same file again -> the task that already exists (owner 2026-12-08).

«у нас должны быть хеши всех загруженных моделей, чтобы такие задачи автоматически перенаправлялись на уже
существующую, а не создавали новую». Every upload of /api/task/create is hashed (sha256 of the bytes as sent) and
kept in a small SQLite index beside the task DB. A second upload of the same bytes by the same person, for the same
kind of task, answers with the existing task instead of a new one.

Only the same owner is redirected: files of a task are downloadable by its owner alone, so a stranger sent to someone
else's task could not download the rig of their own model. The index holds every upload, so that rule can change.
The owner is stored as a hash, never as an e-mail. AUTORIG_UPLOAD_DEDUP=0 switches the redirect off.
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, List, Optional

DB_PATH = Path(os.environ.get("AUTORIG_UPLOAD_HASH_DB", "/srv/autorig/data/var/upload-hashes.sqlite3"))
ALIVE = ("created", "processing", "done")          # a failed task is not an answer: the upload becomes a new task
_lock = threading.Lock()
_conn: Optional[sqlite3.Connection] = None


def enabled() -> bool:
    return os.environ.get("AUTORIG_UPLOAD_DEDUP", "1").strip().lower() not in ("0", "false", "off", "no")


def owner_key(owner_type: str, owner_id: str) -> str:
    return hashlib.sha256(f"{owner_type}\0{owner_id}".encode("utf-8")).hexdigest()[:32]


def _db() -> sqlite3.Connection:
    global _conn
    if _conn is None:
        DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        c = sqlite3.connect(str(DB_PATH), check_same_thread=False, timeout=5)
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("CREATE TABLE IF NOT EXISTS uploads (sha256 TEXT NOT NULL, task_id TEXT NOT NULL, owner TEXT NOT NULL, "
                  "input_type TEXT NOT NULL, intent TEXT NOT NULL, bytes INTEGER, at REAL NOT NULL, "
                  "PRIMARY KEY (sha256, task_id))")
        c.execute("CREATE INDEX IF NOT EXISTS uploads_task ON uploads(task_id)")
        c.execute("CREATE TABLE IF NOT EXISTS hits (at REAL NOT NULL, sha256 TEXT NOT NULL, task_id TEXT NOT NULL, "
                  "owner TEXT NOT NULL, task_status TEXT)")
        c.commit()
        _conn = c
    return _conn


def remember(sha256: Optional[str], task_id: str, owner_type: str, owner_id: str, input_type: str, intent: str,
             size: Optional[int] = None, at: Optional[float] = None) -> None:
    """Never raises: the index must not break task creation."""
    if not sha256 or not task_id:
        return
    try:
        with _lock:
            _db().execute("INSERT OR IGNORE INTO uploads(sha256,task_id,owner,input_type,intent,bytes,at) "
                          "VALUES (?,?,?,?,?,?,?)", (sha256, task_id, owner_key(owner_type, owner_id),
                                                     str(input_type or ""), str(intent or "rig"), size,
                                                     at if at is not None else time.time()))
            _db().commit()
    except Exception as exc:                                       # noqa: BLE001
        print(f"[Upload dedup] index write failed: {exc}")


def candidates(sha256: str, owner_type: str, owner_id: str, input_type: str, intent: str) -> List[str]:
    with _lock:
        rows = _db().execute("SELECT task_id FROM uploads WHERE sha256=? AND owner=? AND input_type=? AND intent=? "
                             "ORDER BY at DESC LIMIT 20", (sha256, owner_key(owner_type, owner_id),
                                                           str(input_type or ""), str(intent or "rig"))).fetchall()
    return [r[0] for r in rows]


def _hit(sha256: str, task_id: str, owner_type: str, owner_id: str, status: str) -> None:
    try:
        with _lock:
            _db().execute("INSERT INTO hits(at,sha256,task_id,owner,task_status) VALUES (?,?,?,?,?)",
                          (time.time(), sha256, task_id, owner_key(owner_type, owner_id), status))
            _db().commit()
    except Exception:                                              # noqa: BLE001
        pass


async def existing_task(db: Any, Task: Any, *, sha256: str, owner_type: str, owner_id: str, input_type: str,
                        intent: str) -> Any:
    """The newest live task this owner already has for these bytes, or None. Never raises."""
    if not enabled() or not sha256:
        return None
    try:
        ids = candidates(sha256, owner_type, owner_id, input_type, intent)
        if not ids:
            return None
        from sqlalchemy import select

        rows = (await db.execute(select(Task).where(Task.id.in_(ids)))).scalars().all()
        by_id = {t.id: t for t in rows}
        for task_id in ids:                                       # newest first
            t = by_id.get(task_id)
            if t is None or t.status not in ALIVE:
                continue
            if t.owner_type != owner_type or t.owner_id != owner_id:
                continue
            _hit(sha256, t.id, owner_type, owner_id, t.status)
            return t
    except Exception as exc:                                       # noqa: BLE001
        print(f"[Upload dedup] lookup failed, a new task is created: {exc}")
    return None
