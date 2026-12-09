"""Telegram Developer Validator API.

A small, self-contained FastAPI service that gives any number of AI agents one
shared Telegram review channel with a single bot identity, while keeping the
agents visible as separate entities.

Public surface (behind nginx at https://autorig.online/dev):

    GET  /dev/                      human dashboard, last 100 messages
    GET  /dev/api/health            liveness + telegram reachability
    GET  /dev/api/spec              machine readable contract for agents
    POST /dev/api/register          claim an agent name, get colour + cursor
    GET  /dev/api/agents            roster of known agents
    GET  /dev/api/history           chat history as JSON
    POST /dev/api/send              agent -> telegram (text/photo/video/audio/doc)
    POST /dev/api/edit              edit the agent's own message in place (text or caption)
    POST /dev/api/delete            delete the agent's own message (idempotent)
    GET  /dev/api/inbox             telegram -> one specific agent (long poll)
    POST /dev/api/inbox/ack         advance an agent cursor
    GET  /dev/api/media/{uid}       download media in either direction
    GET  /dev/api/skills            skill catalogue (JSON, each with instructions_url)
    GET  /dev/api/skills/{id}       one skill with its full instructions (JSON)
    GET  /dev/skills                index of the skills (markdown)
    GET  /dev/skills/{id}           one skill's full instructions (markdown)
    POST /dev/api/concepts          concepts of a picture or clip (the Concepter)
    GET  /dev/api/concepts[/{uid}]  concept jobs and their results
    POST /dev/tg/webhook/{secret}   telegram update sink

Every photo or video in the channel carries 🎨 C1 / C3 / C5 buttons: the
Concepter (concepter.py) renders that many photoreal concepts of it on the
AutoRig fleet and posts them as replies.

The service owns nothing that AutoRig owns: separate port, separate SQLite
database, separate systemd unit, separate media tree.
"""

from __future__ import annotations

import asyncio
import hashlib
import html
import json
import threading
import subprocess
import mimetypes
import os
import re
import secrets
import shutil
import sqlite3
import sys
import time
import urllib.parse
from pathlib import Path
from typing import Any, Iterable

import httpx
from fastapi import FastAPI, Form, HTTPException, Request, UploadFile, File
from fastapi.responses import RedirectResponse, FileResponse, HTMLResponse, PlainTextResponse
from fastapi.responses import JSONResponse as _JSONResponse

sys.path.insert(0, str(Path(__file__).resolve().parent))
import concepter  # noqa: E402  (sibling module, deployed next to app.py)

# --------------------------------------------------------------------------
# configuration
# --------------------------------------------------------------------------

BOT_TOKEN = os.environ.get("DEVBOT_TELEGRAM_TOKEN", "").strip()
CHAT_ID = int(os.environ.get("DEVBOT_CHAT_ID", "0") or 0)
# No API key by design: the operator wants notifications to just work from any
# agent, on any machine, with nothing to configure. Only the Telegram webhook
# is guarded, because that one accepts input from the public internet.
WEBHOOK_SECRET = os.environ.get("DEVBOT_WEBHOOK_SECRET", "").strip()
DATA_DIR = Path(os.environ.get("DEVBOT_DATA_DIR", "/srv/autorig/data/devbot"))
PUBLIC_BASE = os.environ.get("DEVBOT_PUBLIC_BASE", "https://autorig.online/dev").rstrip("/")

DB_PATH = DATA_DIR / "devbot.db"
MEDIA_DIR = DATA_DIR / "media"
SCRATCH_DIR = DATA_DIR / "scratch"
SKILLS_FILE = Path(__file__).with_name("skills.json")
# Full instructions of a skill: skills/<id>/SKILL.md next to the catalogue, the
# same relative path the catalogue's `skill_path` names in the source repo.
# Served as plain markdown so one link hands another agent everything.
SKILL_DOCS_DIR = Path(__file__).with_name("skills")
SKILL_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
TG_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
TG_FILE = f"https://api.telegram.org/file/bot{BOT_TOKEN}"

# Telegram refuses photos over 10 MiB and any bot upload over 50 MiB. Anything
# bigger is stored here and announced as a link instead of failing the agent.
TG_PHOTO_LIMIT = 10 * 1024 * 1024
TG_UPLOAD_LIMIT = 48 * 1024 * 1024
MAX_UPLOAD = 200 * 1024 * 1024

AGENT_COLORS = [
    "#6ea8fe", "#7bdcb5", "#ffb86c", "#ff7ab6", "#c792ea",
    "#4dd0e1", "#f6c177", "#9ccfd8", "#eb6f92", "#a3be8c",
]

MEDIA_KINDS = {"photo", "video", "audio", "voice", "document", "animation", "video_note"}

# The Concepter: the pseudo-agent that posts concepts, and how hard it may lean on the shared fleet.
CONCEPTER = "🎨 Концептер"
CONCEPT_COUNTS = (1, 3, 5)
CONCEPT_PARALLEL = 2
CONCEPT_DIR = DATA_DIR / "concepts"
FLEET_BASE = os.environ.get("DEVBOT_FLEET_BASE", "https://autorig.online").rstrip("/")
CONCEPT_IMAGE_MIMES = ("image/jpeg", "image/png", "image/webp", "image/bmp")

app = FastAPI(title="Telegram Developer Validator", docs_url=None, redoc_url=None)


class JSONResponse(_JSONResponse):
    """Always announce the charset: Windows PowerShell 5.1 otherwise decodes
    Cyrillic captions as ISO-8859-1 and shows mojibake."""

    media_type = "application/json; charset=utf-8"


# --------------------------------------------------------------------------
# storage
# --------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS agents (
    name        TEXT PRIMARY KEY,
    project     TEXT,
    color       TEXT,
    first_seen  REAL,
    last_seen   REAL,
    sent_count  INTEGER NOT NULL DEFAULT 0,
    cursor      INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS messages (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    uid           TEXT UNIQUE NOT NULL,
    ts            REAL NOT NULL,
    direction     TEXT NOT NULL,           -- out (agent->tg) | in (tg->agents)
    author_kind   TEXT NOT NULL,           -- agent | user | system
    agent         TEXT,                    -- author for out, target for in
    project       TEXT,
    user_name     TEXT,
    user_id       INTEGER,
    kind          TEXT NOT NULL,
    text          TEXT,
    media_path    TEXT,
    media_name    TEXT,
    media_mime    TEXT,
    media_size    INTEGER,
    tg_chat_id    INTEGER,
    tg_message_id INTEGER,
    reply_to_uid  TEXT,
    verdict       TEXT,
    verdict_ts    REAL,
    scope         TEXT NOT NULL DEFAULT 'direct'
);

CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(ts);
CREATE INDEX IF NOT EXISTS idx_messages_tgmid ON messages(tg_chat_id, tg_message_id);

CREATE TABLE IF NOT EXISTS inbox (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    agent       TEXT NOT NULL,
    message_uid TEXT NOT NULL,
    scope       TEXT NOT NULL DEFAULT 'direct',
    created     REAL NOT NULL,
    UNIQUE(agent, message_uid)
);

CREATE INDEX IF NOT EXISTS idx_inbox_agent ON inbox(agent, id);

CREATE TABLE IF NOT EXISTS seen_updates (
    update_id INTEGER PRIMARY KEY,
    ts        REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS concept_jobs (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    uid           TEXT UNIQUE NOT NULL,
    created       REAL NOT NULL,
    updated       REAL NOT NULL,
    kind          TEXT NOT NULL,           -- concept | improve | edit
    status        TEXT NOT NULL,           -- queued | running | done | failed
    stage         TEXT,
    source_uid    TEXT,                    -- the message whose media is the input, if it is in the channel
    source_file   TEXT,                    -- that media, relative to DATA_DIR
    source_kind   TEXT,                    -- image | video
    count         INTEGER NOT NULL DEFAULT 1,
    wish          TEXT,                    -- the owner's instructions; empty = photoreal
    params        TEXT,                    -- JSON: caption, hint, prompt, maps, strength, video, post
    project       TEXT,
    root_agent    TEXT,                    -- the agent whose media started the chain; gets the results
    requested_by  TEXT,
    reply_chat    INTEGER,                 -- the telegram message the results reply to
    reply_msg     INTEGER,
    status_msg    INTEGER,                 -- the progress message
    posted        TEXT,                    -- JSON list of result indexes already posted (resume skips them)
    results       TEXT,                    -- JSON list of posted results
    summary       TEXT,
    error         TEXT
);

CREATE INDEX IF NOT EXISTS idx_concept_jobs_source ON concept_jobs(source_uid);
"""

# Columns added after the first release; created on startup when missing.
MESSAGE_COLUMNS = {"keyboard": "TEXT", "concept_hint": "TEXT", "concept_job": "TEXT",
                   "edited_at": "REAL", "deleted_at": "REAL"}


def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=20.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=20000")
    return conn


def init_storage() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    MEDIA_DIR.mkdir(parents=True, exist_ok=True)
    SCRATCH_DIR.mkdir(parents=True, exist_ok=True)
    CONCEPT_DIR.mkdir(parents=True, exist_ok=True)
    conn = db()
    try:
        conn.executescript(SCHEMA)
        have = {r["name"] for r in conn.execute("PRAGMA table_info(messages)")}
        for column, sql_type in MESSAGE_COLUMNS.items():
            if column not in have:
                conn.execute(f"ALTER TABLE messages ADD COLUMN {column} {sql_type}")
        conn.commit()
    finally:
        conn.close()


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------

def new_uid() -> str:
    return secrets.token_hex(6)


def agent_color(name: str) -> str:
    digest = hashlib.sha256(name.lower().encode("utf-8")).digest()
    return AGENT_COLORS[digest[0] % len(AGENT_COLORS)]


def normalize_agent(name: str | None) -> str:
    """Session names are free-form; only control characters are rejected."""
    name = re.sub(r"\s+", " ", (name or "")).strip()
    if not name:
        raise HTTPException(400, "agent (session name) is required")
    if len(name) > 64:
        raise HTTPException(400, "agent name must be 64 characters or fewer")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in name):
        raise HTTPException(400, "agent name must not contain control characters")
    return name


def touch_agent(conn: sqlite3.Connection, name: str, project: str | None) -> sqlite3.Row:
    now = time.time()
    conn.execute(
        "INSERT INTO agents(name, project, color, first_seen, last_seen) "
        "VALUES(?,?,?,?,?) "
        "ON CONFLICT(name) DO UPDATE SET "
        "  last_seen=excluded.last_seen, "
        "  project=COALESCE(NULLIF(excluded.project,''), agents.project)",
        (name, project or "", agent_color(name), now, now),
    )
    conn.commit()
    return conn.execute("SELECT * FROM agents WHERE name=?", (name,)).fetchone()


def insert_message(conn: sqlite3.Connection, **fields: Any) -> str:
    fields.setdefault("uid", new_uid())
    fields.setdefault("ts", time.time())
    fields.setdefault("scope", "direct")
    cols = ", ".join(fields)
    marks = ", ".join("?" for _ in fields)
    conn.execute(f"INSERT INTO messages({cols}) VALUES({marks})", tuple(fields.values()))
    conn.commit()
    if "_devlog" in globals():
        try:
            _devlog.record_message(fields)
        except Exception as exc:
            print(f"[devlog] journal attachment failed: {type(exc).__name__}: {exc}", flush=True)
    return fields["uid"]


def push_inbox(conn: sqlite3.Connection, agents: Iterable[str], uid: str, scope: str) -> None:
    now = time.time()
    for agent in agents:
        conn.execute(
            "INSERT OR IGNORE INTO inbox(agent, message_uid, scope, created) VALUES(?,?,?,?)",
            (agent, uid, scope, now),
        )
    conn.commit()


def row_to_public(row: sqlite3.Row) -> dict[str, Any]:
    out: dict[str, Any] = {
        "uid": row["uid"],
        "ts": row["ts"],
        "iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(row["ts"])),
        "direction": row["direction"],
        "author_kind": row["author_kind"],
        "agent": row["agent"],
        "project": row["project"],
        "kind": row["kind"],
        "text": row["text"],
        "scope": row["scope"],
        "reply_to_uid": row["reply_to_uid"],
        "verdict": row["verdict"],
        "telegram_message_id": row["tg_message_id"],
    }
    for stamp_col in ("edited_at", "deleted_at"):     # set by /api/edit and /api/delete
        if stamp_col in row.keys() and row[stamp_col]:
            out[stamp_col] = row[stamp_col]
    if row["author_kind"] == "user":
        out["user_name"] = row["user_name"]
        out["user_id"] = row["user_id"]
    if row["media_path"]:
        out["media"] = {
            "url": f"{PUBLIC_BASE}/api/media/{row['uid']}",
            "name": row["media_name"],
            "mime": row["media_mime"],
            "size": row["media_size"],
        }
    return out


# --------------------------------------------------------------------------
# telegram transport
# --------------------------------------------------------------------------

async def tg_call(method: str, *, data: dict | None = None, files: dict | None = None,
                  timeout: float = 120.0) -> dict:
    if not BOT_TOKEN:
        raise HTTPException(503, "DEVBOT_TELEGRAM_TOKEN is not configured")
    async with httpx.AsyncClient(timeout=timeout) as client:
        resp = await client.post(f"{TG_API}/{method}", data=data or {}, files=files)
    try:
        payload = resp.json()
    except ValueError:
        raise HTTPException(502, f"telegram {method}: non-JSON response {resp.status_code}")
    if not payload.get("ok"):
        raise HTTPException(502, f"telegram {method}: {payload.get('description', 'unknown error')}")
    return payload["result"]


def concept_row(uid: str) -> list[dict]:
    # Under every picture or clip: ask the Concepter for 1, 3 or 5 concepts of it.
    return [{"text": f"🎨 C{n}", "callback_data": f"k:{uid}:{n}"} for n in CONCEPT_COUNTS]


PUBLISH_TARGETS = {"u3d": "📺 YT U3d", "sfw": "📺 YT SFW", "red": "🔞 .red"}
NSFW_BOT = PUBLIC_BASE.endswith("/nsfw")
if NSFW_BOT:
    # Owner 2026-10-07 (/nsfw): «убери кнопки YT U3d и YT SFW, нужно оставить только .red» — NSFW never goes to YouTube.
    PUBLISH_TARGETS = {"red": "🔞 .red"}
# Owner 2026-10-21 (DEV): «исправь в телеграм боте чтобы он отправлял только 2 кнопки, улучшить или принять, а
# остальные убери из клавиатуры». The DEV bot's keyboards carry only 🔁 Улучшить / ✅ Принять: no Другой кадр /
# Другая сцена row, no ⏩ Продлить, no publish row (📺 YT U3d / 📺 YT SFW / 🔞 .red). Their callbacks still work
# under older messages. The /nsfw bot runs this same file (NSFW_BOT) and keeps its own keyboards.
DEV_TWO_BUTTONS = not NSFW_BOT
RED_POST_RE = re.compile(r"https://civitai\.red/posts/\d+")
RED_DONE: dict[str, str] = {}                    # uid -> post url of a 🔞 press that just succeeded


AUTOPOST_STATE = Path("/srv/autorig/data/red_autopost/state.json")
_AP_POSTS: list = [0.0, {}]                      # (mtime, {review uid: post url})


def autopost_posted(uid: str) -> list:
    """The post the autopost made from this review message (its state: posts[].pic_uid / clip_uid), as a list."""
    try:
        mt = AUTOPOST_STATE.stat().st_mtime
        if mt != _AP_POSTS[0]:
            by = {}
            for p in json.loads(AUTOPOST_STATE.read_text(encoding="utf-8")).get("posts", []):
                for k in ("pic_uid", "clip_uid"):
                    if p.get(k) and p.get("url"):
                        by[p[k]] = p["url"]
            _AP_POSTS[:] = [mt, by]
        return [_AP_POSTS[1][uid]] if uid in _AP_POSTS[1] else []
    except Exception:  # noqa: BLE001
        return []


def autopost_posting(uid: str) -> bool:
    """The autopost is posting the item of this review message at this moment (its state: posting = the item)."""
    try:
        st = json.loads(AUTOPOST_STATE.read_text(encoding="utf-8"))
        pid = st.get("posting")
        return bool(pid) and any(p.get("id") == pid and p.get("review_uid") == uid for p in st.get("ready", []))
    except Exception:  # noqa: BLE001
        return False


def posted_url(uid: str) -> str:
    """The civitai.red post this message's media already went to, or ''. The autopost reports a pair only after
    posting it: the clip's caption carries the post, the picture follows it; a 🔞 press leaves a «civitai.red:
    {result}» record (owner 2026-10-07: a .red press on an autopost clip tried to post it a second time)."""
    if uid in RED_DONE:
        return RED_DONE[uid]
    try:
        conn = db()
        try:
            row = conn.execute("SELECT id, ts, agent, text FROM messages WHERE uid=?", (uid,)).fetchone()
            if row is None:
                return ""
            found = RED_POST_RE.findall(row["text"] or "")
            if not found and (row["agent"] or "") == "Автопост":
                found = autopost_posted(uid)       # exact: the autopost recorded this message's post (2026-10-12)
            if not found and (row["agent"] or "") == "Автопост" and "на оценку" not in (row["text"] or ""):
                near = conn.execute("SELECT text FROM messages WHERE agent=? AND direction='out' AND id<? AND ts>=? "
                                    "AND text LIKE '%civitai.red/posts/%' ORDER BY id DESC LIMIT 1",
                                    (row["agent"], row["id"], (row["ts"] or 0) - 900)).fetchone()
                found = RED_POST_RE.findall((near["text"] if near else "") or "")
            if not found:
                for rec in conn.execute("SELECT text FROM messages WHERE kind='publish' AND reply_to_uid=? "
                                        "AND text LIKE 'civitai.red:%' ORDER BY id DESC", (uid,)):
                    if '"ok": true' in (rec["text"] or ""):
                        found = RED_POST_RE.findall(rec["text"])
                        if found:
                            break
            return found[-1] if found else ""
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        return ""


def farm_source_of(row: sqlite3.Row) -> str:
    """The farm render URL the 🔞 helper posts through (sidecar <uid>.source.json, else a renderfin url in the
    caption) — the same lookup as civitai_post.farm_source. '' = not a farm render."""
    side = MEDIA_DIR / f"{row['uid']}.source.json"
    try:
        if side.is_file():
            url = str(json.loads(side.read_text(encoding="utf-8")).get("source_url") or "")
            if url:
                return url
    except Exception:  # noqa: BLE001
        pass
    found = re.findall(r"https://autorig\.online/renderfin/render/\S+?\.(?:png|jpg|jpeg|webp|mp4)", row["text"] or "")
    return found[-1] if found else ""


def adopt_local_source(row: sqlite3.Row) -> str:
    """A /nsfw media with no farm address (owner 2026-10-25: worker-4090 renders go to .red by the button too): its file
    is copied into scratch and recorded as the message's own source, so the 🔞 helper posts it like a farm render."""
    name = str(row["media_path"] or "")
    src = MEDIA_DIR / name if name and not name.startswith("/") else Path(name)
    if not name or not src.is_file() or not str(row["media_mime"] or "").startswith(("video/", "image/")):
        return ""
    # the poster accepts only /dev/api/scratch/ (OURS_RE), so the copy goes into the DEV bot's scratch (as ss.publish)
    dev_scratch = Path("/srv/autorig/data/devbot/scratch")
    dev_scratch.mkdir(parents=True, exist_ok=True)
    fname = f"red-local-{row['uid']}{src.suffix.lower() or '.bin'}"
    if src.suffix.lower() in (".png", ".webp"):
        # 2026-10-25: the farm Vision (f13) cannot download a multi-MB PNG (connection reset) -> «Vision gave no
        # rating»; a JPEG q92 of the same picture goes through
        from PIL import Image  # noqa: PLC0415
        fname = f"red-local-{row['uid']}.jpg"
        Image.open(src).convert("RGB").save(dev_scratch / fname, "JPEG", quality=92)
    else:
        shutil.copyfile(src, dev_scratch / fname)
    url = f"https://autorig.online/dev/api/scratch/{fname}"
    side = MEDIA_DIR / f"{row['uid']}.source.json"
    tmp = side.with_suffix(".tmp")
    tmp.write_text(json.dumps({"source_url": url, "origin": "local", "ts": time.time()}), encoding="utf-8")
    os.replace(tmp, side)
    return url


def red_press_is_five(row: sqlite3.Row) -> None:
    """The .red press on a 1-5 scored message is his 5 (owner 2026-10-25), recorded like a 5 press."""
    if (row["keyboard"] or "") != "buttons":
        return
    conn = db()
    try:
        insert_message(conn, direction="in", author_kind="user", agent=row["agent"], project=row["project"] or "",
                       kind="button", text="5", tg_chat_id=row["tg_chat_id"], tg_message_id=row["tg_message_id"],
                       reply_to_uid=row["uid"], scope="direct")
        conn.execute("UPDATE messages SET verdict=?, verdict_ts=? WHERE uid=?", ("btn:5", time.time(), row["uid"]))
        conn.commit()
    except Exception as exc:  # noqa: BLE001
        print(f"[devbot] red=5 record failed: {exc!r}", flush=True)
    finally:
        conn.close()


def publish_row(uid: str) -> list[dict]:
    # Owner 2026-10-01: one press publishes the picture/clip — devlogs to the U3d YouTube channel, SFW AI content
    # to the second channel (as a vertical Short with generated music), NSFW only to civitai.red.
    # Already on civitai.red → the .red button opens that post instead of posting a duplicate (owner 2026-10-07).
    done = posted_url(uid)
    return [({"text": "✅ .red", "url": done} if target == "red" and done else
             {"text": label, "callback_data": f"p:{uid}:{target}"}) for target, label in PUBLISH_TARGETS.items()]


def _markup(rows: list[list[dict]], uid: str, concept: bool, publish: bool = False) -> str:
    # Owner 2026-10-01: the C1/C3/C5 concept row is gone from the keyboards (the Concepter stays reachable by API).
    # Owner 2026-10-21: no publish row in the DEV bot (DEV_TWO_BUTTONS).
    return json.dumps({"inline_keyboard": rows + ([publish_row(uid)] if publish and not DEV_TWO_BUTTONS else [])})


VERDICT_LABELS = {"accept": "Принять ✅", "improve": "Улучшить 🔁", "reframe": "Другой кадр 🖼", "rescene": "Другая сцена 🎬"}
VERDICT_STAMPS = {"accept": "✅ Принято", "improve": "🔁 Улучшить", "reframe": "🖼 Другой кадр", "rescene": "🎬 Другая сцена"}
VERDICT_ANSWERS = {"reframe": "🖼 Другой кадр: конвейер перегенерирует исходную картинку (несколько вариаций на валидацию)",
                   "rescene": "🎬 Другая сцена: конвейер заменит сцену новым концептом"}
# Owner 2026-10-03: «⏩ Продлить» under a clip — its last frame starts the continuation, which comes back glued after
# the clip. An action, not a verdict: messages.verdict keeps the clip's ✅/🔁 (see the v: handler).
VERDICT_LABELS["extend"] = "Продлить ⏩"
VERDICT_STAMPS["extend"] = "⏩ Продление"
VERDICT_ANSWERS["extend"] = "⏩ Продление: последний кадр станет первым кадром продолжения; склейку пришлю сюда"


def extend_row(uid: str) -> list[dict]:
    return [{"text": "⏩ Продлить", "callback_data": f"v:{uid}:extend"}]


def validation_keyboard(uid: str, concept: bool = False, publish: bool = False, video: bool = False) -> str:
    # Owner 2026-10-02: a picture or a clip gets two more decisions — another source frame, another scene —
    # so any next step can be chosen under the message itself (text messages keep the two-button row).
    rows = [[
        {"text": "🔁 Улучшить", "callback_data": f"v:{uid}:improve"},
        {"text": "✅ Принять", "callback_data": f"v:{uid}:accept"},
    ]]
    if concept and not DEV_TWO_BUTTONS:
        rows.append([
            {"text": "🖼 Другой кадр", "callback_data": f"v:{uid}:reframe"},
            {"text": "🎬 Другая сцена", "callback_data": f"v:{uid}:rescene"},
        ])
    if video and not DEV_TWO_BUTTONS:
        rows.append(extend_row(uid))
    return _markup(rows, uid, concept, publish)


def rating_keyboard(uid: str, concept: bool = False, publish: bool = False) -> str:
    # 0..10 in two rows. The score travels back to the sending agent's inbox as a
    # kind="rating" message; the agent decides how strongly to mutate its retry.
    return _markup([
        [{"text": str(n), "callback_data": f"r:{uid}:{n}"} for n in range(0, 6)],
        [{"text": str(n), "callback_data": f"r:{uid}:{n}"} for n in range(6, 11)],
    ], uid, concept, publish)


DIR_CAMS = [("wide", "🎥 Общий"), ("genitals", "🔍 Гениталии"), ("face", "😮 Лицо"), ("breasts", "Грудь"),
            ("pov", "POV"), ("side", "Сбоку"), ("top", "Сверху")]
DIR_ACTS = [("keep", "▶ Так же"), ("pose", "🔀 Поза"), ("vaginal", "Вагин."), ("anal", "Анал"), ("oral", "Минет"),
            ("hand", "Руками"), ("tits", "Грудью"), ("harder", "⚡ Жёстче"), ("finale", "💦 Финал")]


def director_choice(uid: str) -> dict:
    """The latest camera and action picked on this video's panel."""
    try:
        conn = db()
        try:
            rows = conn.execute("SELECT text FROM messages WHERE kind='dir_sel' AND reply_to_uid=? ORDER BY ts",
                                (uid,)).fetchall()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        rows = []
    out = {}
    for r in rows:
        k, _, v = (r["text"] or "").partition(":")
        out[k] = v
    return out


def extend_req_row(uid: str) -> list:
    """The director panel rows (a list of rows, flattened in by the callers)."""
    pick = director_choice(uid)
    cams = [{"text": ("✓ " if pick.get("cam") == k else "") + t, "callback_data": f"d:{uid}:cam:{k}"} for k, t in DIR_CAMS]
    acts = [{"text": ("✓ " if pick.get("act") == k else "") + t, "callback_data": f"d:{uid}:act:{k}"} for k, t in DIR_ACTS]
    # owner 2026-10-07: no ▶ Шаг - an action press starts the step (2 clips straight from the story)
    return [cams[:4], cams[4:], acts[:5], acts[5:], [{"text": "↩ Откат", "callback_data": f"d:{uid}:back:-"}]]


def score5_keyboard(uid: str, concept: bool = False, publish: bool = False, video: bool = False) -> str:
    # 1..5 in one row (owner 2026-10-03: 1 = very bad, 3 = defects, 4 = almost, 5 = accepted and perfect)
    return _markup([[{"text": str(n), "callback_data": f"r:{uid}:{n}"} for n in range(1, 6)],
                    *(extend_req_row(uid) if video else []),
                    [{"text": "⏹ Закончить сессию", "callback_data": f"e:{uid}"}]], uid, concept, publish)


def session_end_row(uid: str) -> list:
    return [{"text": "⏹ Закончить сессию", "callback_data": f"e:{uid}"}]


CHOICE_LABELS = {"pick": "✅ Выбран", "rework": "🔁 Переделать", "reject": "❌ Мимо"}


def choice_keyboard(uid: str, concept: bool = False, publish: bool = False) -> str:
    # Pick / rework / reject under one variant of a set. The choice travels back to
    # the sending agent's inbox as kind="choice", so a wave of photo variants is
    # resolved by pressing one button under the winner instead of typing in chat.
    return _markup([[
        {"text": "✅ Выбрать", "callback_data": f"c:{uid}:pick"},
        {"text": "🔁 Переделать", "callback_data": f"c:{uid}:rework"},
        {"text": "❌ Мимо", "callback_data": f"c:{uid}:reject"},
    ]], uid, concept, publish)


def buttons_spec(spec: str) -> tuple[list, bool]:
    """A sender's buttons: rows [[label, value], …], or {"rows": rows, "keep": true} - keep = they stay under the
    message after one of them is pressed (owner 2026-10-13: «может быть я хочу еще вариаций сделать»)."""
    try:
        d = json.loads(spec)
    except Exception:  # noqa: BLE001
        return [], False
    if isinstance(d, dict):
        return list(d.get("rows") or []), bool(d.get("keep"))
    return (d if isinstance(d, list) else []), False


def buttons_keep(uid: str) -> bool:
    try:
        return buttons_spec(buttons_spec_path(uid).read_text(encoding="utf-8"))[1]
    except Exception:  # noqa: BLE001
        return False


def custom_keyboard(uid: str, spec: str, publish: bool = False) -> str:
    rows = []
    try:
        for r in buttons_spec(spec)[0][:8]:
            row = [{"text": str(b[0])[:40], "callback_data": f"b:{uid}:{b[1]}"} for b in r[:4]
                   if re.fullmatch(r"[a-z0-9_]{1,40}", str(b[1]))]
            if row:
                rows.append(row)
    except Exception:  # noqa: BLE001
        rows = []
    return _markup(rows or [[{"text": "—", "callback_data": "noop"}]], uid, False, publish)


async def _handle_button(cq: dict, target_uid: str, value: str) -> None:
    msg = cq.get("message") or {}
    user = cq.get("from") or {}
    user_name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])) \
        or user.get("username") or "user"
    label = value
    for row in ((msg.get("reply_markup") or {}).get("inline_keyboard") or []):
        for b in row:
            if b.get("callback_data") == f"b:{target_uid}:{value}":
                label = b.get("text") or value
    conn = db()
    try:
        parent = conn.execute("SELECT * FROM messages WHERE uid=?", (target_uid,)).fetchone()
        if parent is None:
            await tg_call("answerCallbackQuery", data={
                "callback_query_id": cq["id"], "text": "Сообщение не найдено в базе."})
            return
        conn.execute("UPDATE messages SET verdict=?, verdict_ts=? WHERE uid=?",
                     (f"btn:{value}", time.time(), target_uid))
        uid = insert_message(
            conn, direction="in", author_kind="user", agent=parent["agent"],
            project=parent["project"], user_name=user_name, user_id=user.get("id"),
            kind="button", text=value,
            tg_chat_id=(msg.get("chat") or {}).get("id"),
            tg_message_id=msg.get("message_id"), reply_to_uid=target_uid, scope="direct",
        )
        if parent["agent"]:
            push_inbox(conn, [parent["agent"]], uid, "direct")
        conn.commit()
    finally:
        conn.close()
    await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": f"{label} — записано"})
    stamp = time.strftime("%H:%M", time.localtime())
    try:
        await tg_call("editMessageReplyMarkup", data={
            "chat_id": (msg.get("chat") or {}).get("id"),
            "message_id": msg.get("message_id"),
            "reply_markup": stamp_markup(f"{label} · {stamp}", target_uid, False, row_publish_capable(parent),
                                         keep=buttons_keep(target_uid)),
        })
    except HTTPException:
        pass


def buttons_spec_path(uid: str) -> pathlib.Path:
    return MEDIA_DIR / f"{uid}.buttons.json"


def remember_buttons(uid: str, spec: str = "", markup: dict | None = None) -> None:
    """Keep a message's own buttons (owner 2026-10-13: a .red press must not take the variation buttons away)."""
    try:
        path = buttons_spec_path(uid)
        if not spec and markup is not None and not path.exists():
            rows = []
            for r in (markup.get("inline_keyboard") or []):
                row = [[b.get("text", ""), str(b.get("callback_data", "")).split(":", 2)[2]] for b in r
                       if str(b.get("callback_data", "")).startswith(f"b:{uid}:")]
                if row:
                    rows.append(row)
            spec = json.dumps(rows, ensure_ascii=False) if rows else ""
        if spec:
            tmp = path.with_suffix(".tmp")
            tmp.write_text(spec, encoding="utf-8")
            tmp.replace(path)
    except Exception as exc:  # noqa: BLE001
        print(f"[buttons] {uid}: {exc}", flush=True)


def stamp_markup(text: str, uid: str, concept: bool, publish: bool = False, keep: bool = False) -> str:
    # What replaces a keyboard once it has been answered; the publish row stays. A score5 message (the Sura sessions)
    # keeps its score, ⏩ and ⏹ under any stamp (owner 2026-10-04: a .red press hid ⏩).
    try:
        conn = db()
        try:
            row = conn.execute("SELECT * FROM messages WHERE uid=?", (uid,)).fetchone()
        finally:
            conn.close()
    except Exception:  # noqa: BLE001
        row = None
    if row is not None and (row["keyboard"] or "") == "score5":
        verdict = row["verdict"] or ""
        score_row = ([{"text": f"⭐ {verdict.split(':', 1)[1]}/5", "callback_data": "noop"}]
                     if verdict.startswith("rating:") else
                     [{"text": str(n), "callback_data": f"r:{uid}:{n}"} for n in range(1, 6)])
        rows = [[{"text": text, "callback_data": "noop"}], score_row]
        if (row["kind"] or "") == "video":
            rows += extend_req_row(uid)
        rows.append(session_end_row(uid))
        return _markup(rows, uid, concept, True)
    if keep and row is not None and (row["keyboard"] or "") == "buttons":
        try:                                   # the sender's own buttons stay under a publish stamp
            own = json.loads(custom_keyboard(uid, buttons_spec_path(uid).read_text(encoding="utf-8")))
            own = [r for r in own["inline_keyboard"] if r and r[0].get("callback_data") != "noop"]
            if own:
                return _markup([[{"text": text, "callback_data": "noop"}], *own], uid, concept, publish)
        except Exception:  # noqa: BLE001
            pass
    if keep and row is not None and (row["keyboard"] or "") == "validate" and (row["direction"] or "") == "out":
        try:                                   # owner 2026-10-13: a .red press took ⏩ and the verdict buttons away
            own = json.loads(validation_keyboard(uid, row_concept_capable(row), False,
                                                 row_clip_capable(row)))["inline_keyboard"]
            return _markup([[{"text": text, "callback_data": "noop"}], *own], uid, concept, publish)
        except Exception:  # noqa: BLE001
            pass
    return _markup([[{"text": text, "callback_data": "noop"}]], uid, concept, publish)


def rebuilt_markup(parent: sqlite3.Row) -> str | None:
    """The keyboard a score5 message shows now, rated or not (redraws a row whose buttons no longer apply)."""
    if (parent["keyboard"] or "") != "score5":
        return None
    uid, video = parent["uid"], (parent["kind"] or "") == "video"
    verdict = parent["verdict"] or ""
    if verdict.startswith("rating:"):
        stamp = time.strftime("%H:%M", time.localtime(parent["verdict_ts"] or time.time()))
        return _markup([[{"text": f"⭐ {verdict.split(':', 1)[1]}/5 · {stamp}", "callback_data": "noop"}],
                        *(extend_req_row(uid) if video else []), session_end_row(uid)],
                       uid, row_concept_capable(parent), row_publish_capable(parent))
    return score5_keyboard(uid, row_concept_capable(parent), row_publish_capable(parent), video)


def publish_capable(kind: str | None, mime: str | None, has_media: bool) -> bool:
    """A picture or a clip that can be published (YouTube Short / Civitai post)."""
    return concept_capable(kind, mime, has_media)


def row_publish_capable(row: sqlite3.Row) -> bool:
    return publish_capable(row["kind"], row["media_mime"], bool(row["media_path"]))


def concept_capable(kind: str | None, mime: str | None, has_media: bool) -> bool:
    """A picture or a clip the Concepter can work from."""
    if not has_media:
        return False
    if kind in ("photo", "video", "animation", "video_note"):
        return True
    mime = (mime or "").lower()
    return mime.startswith(CONCEPT_IMAGE_MIMES) or mime.startswith("video/")


def row_concept_capable(row: sqlite3.Row) -> bool:
    return concept_capable(row["kind"], row["media_mime"], bool(row["media_path"]))


def clip_capable(kind: str | None, mime: str | None, has_media: bool) -> bool:
    """A clip ⏩ can extend."""
    return bool(has_media) and (kind in ("video", "animation") or (mime or "").lower().startswith("video/"))


def row_clip_capable(row: sqlite3.Row) -> bool:
    return clip_capable(row["kind"], row["media_mime"], bool(row["media_path"]))


def verdict_markup(parent: sqlite3.Row, uid: str, verdict: str, stamp: str, extended: bool) -> str:
    """The keyboard after a v: press. ⏩ keeps the clip's verdict buttons (or its verdict stamp) and becomes a stamp
    itself; a verdict keeps ⏩ under a clip that was not extended yet."""
    concept, publish = row_concept_capable(parent), row_publish_capable(parent)
    if verdict != "extend":
        rows = [[{"text": VERDICT_STAMPS.get(verdict, "🔁 Улучшить") + f" · {stamp}", "callback_data": "noop"}]]
    elif parent["verdict"]:
        rows = [[{"text": VERDICT_STAMPS.get(parent["verdict"], "🔁 Улучшить"), "callback_data": "noop"}]]
    else:
        rows = json.loads(validation_keyboard(uid, concept))["inline_keyboard"]
    if row_clip_capable(parent) and not DEV_TWO_BUTTONS:
        rows.append([{"text": f"⏩ Продление · {stamp}", "callback_data": "noop"}] if verdict == "extend"
                    else [{"text": "⏩ Продлено", "callback_data": "noop"}] if extended else extend_row(uid))
    return _markup(rows, uid, concept, publish)


def compose_header(agent: str, project: str, caption: str) -> str:
    head = f"🤖 <b>{html.escape(agent)}</b> · 📦 {html.escape(project)}"
    body = (caption or "").strip()
    return f"{head}\n{html.escape(body)}" if body else head


async def download_tg_file(file_id: str, uid: str, fallback_name: str) -> tuple[Path, str, int]:
    meta = await tg_call("getFile", data={"file_id": file_id}, timeout=60.0)
    remote = meta["file_path"]
    suffix = Path(remote).suffix or Path(fallback_name).suffix
    local = MEDIA_DIR / f"{uid}{suffix}"
    async with httpx.AsyncClient(timeout=300.0) as client:
        async with client.stream("GET", f"{TG_FILE}/{remote}") as resp:
            resp.raise_for_status()
            with local.open("wb") as fh:
                async for chunk in resp.aiter_bytes(1024 * 256):
                    fh.write(chunk)
    mime = mimetypes.guess_type(local.name)[0] or "application/octet-stream"
    return local, mime, local.stat().st_size


# --------------------------------------------------------------------------
# lifecycle
# --------------------------------------------------------------------------

@app.on_event("startup")
async def _startup() -> None:
    init_storage()
    _resume_concept_jobs()
    _resume_publish_jobs()
    asyncio.get_running_loop().create_task(_redraw_wrong_red())
    asyncio.get_running_loop().create_task(_restore_own_buttons())
    asyncio.get_running_loop().create_task(_restore_validate_buttons())


async def _restore_validate_buttons() -> None:
    """Once (2026-10-13): pictures and clips with the validation keyboard whose buttons a publish press replaced in
    the last 2 days get them back under the publish stamp; the autopost's recent button sets get keep."""
    done = DATA_DIR / "restore-validate-buttons-20261013.done"
    if done.exists():
        return
    await asyncio.sleep(30)
    conn = db()
    try:
        rows = conn.execute(
            "SELECT m.* FROM messages m WHERE m.direction='out' AND m.keyboard='validate' AND m.media_path IS NOT NULL "
            "AND m.ts > ? AND m.tg_message_id IS NOT NULL AND EXISTS (SELECT 1 FROM messages p WHERE "
            "p.reply_to_uid = m.uid AND p.kind='publish')", (time.time() - 2 * 86400,)).fetchall()
        ok = {r["uid"]: bool(conn.execute(
            "SELECT 1 FROM messages WHERE reply_to_uid=? AND kind='publish' AND text LIKE '%\"ok\": true%' LIMIT 1",
            (r["uid"],)).fetchone()) for r in rows}
        mine = {r["uid"] for r in conn.execute("SELECT uid FROM messages WHERE agent='Автопост' AND direction='out' "
                                               "AND keyboard='buttons' AND ts > ?", (time.time() - 2 * 86400,))}
    finally:
        conn.close()
    n = 0
    for row in rows:
        try:
            await tg_call("editMessageReplyMarkup", data={
                "chat_id": row["tg_chat_id"] or CHAT_ID, "message_id": row["tg_message_id"],
                "reply_markup": stamp_markup("📺 Опубликовано" if ok[row["uid"]] else "⚠️ Не опубликовано",
                                             row["uid"], row_concept_capable(row), True, keep=True)})
            n += 1
        except Exception as exc:  # noqa: BLE001
            print(f"[restore-validate] {row['uid']}: {exc}", flush=True)
        await asyncio.sleep(0.5)
    k = 0
    for uid in mine:
        try:
            path = buttons_spec_path(uid)
            spec = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(spec, list):
                tmp = path.with_suffix(".tmp")
                tmp.write_text(json.dumps({"rows": spec, "keep": True}, ensure_ascii=False), encoding="utf-8")
                tmp.replace(path)
                k += 1
        except Exception:  # noqa: BLE001
            pass
    done.write_text(f"{n} {k}", encoding="utf-8")
    print(f"[restore-validate] {n} of {len(rows)} published messages got their buttons back; {k} autopost button "
          "sets now stay after a press", flush=True)


AUTOPOST_BUTTONS = {  # = red_autopost/autopost.py PIC_BUTTONS / CLIP_BUTTONS (2026-10-13)
    "photo": [[["✅ Принять", "ok"]], [["🎭 Улучшить актёра", "actor"], ["🦴 Улучшить анатомию", "anatomy"]],
              [["👙 Раздеть", "undress"], ["🎬 Другая сцена", "skip"]]],
    "video": [[["✅ Принять", "ok"]], [["🔄 Другая LoRA / параметры", "lora"]],
              [["🥁 Ритмичнее", "faster"], ["🐢 Медленнее", "slower"]], [["🎬 Другая сцена", "skip"]]]}


async def _restore_own_buttons() -> None:
    done = DATA_DIR / "restore-own-buttons-20261013.done"
    if done.exists():
        return
    await asyncio.sleep(25)
    conn = db()
    try:
        rows = conn.execute("SELECT * FROM messages WHERE agent='Автопост' AND direction='out' AND keyboard='buttons' "
                            "AND verdict IS NULL AND text LIKE '%на оценку%' AND ts > ? AND tg_message_id IS NOT NULL",
                            (time.time() - 2 * 86400,)).fetchall()
    finally:
        conn.close()
    n = 0
    for row in rows:
        spec = AUTOPOST_BUTTONS.get(row["kind"] or "")
        if not spec:
            continue
        if not buttons_spec_path(row["uid"]).exists():
            remember_buttons(row["uid"], json.dumps(spec, ensure_ascii=False))
        try:
            await tg_call("editMessageReplyMarkup", data={
                "chat_id": row["tg_chat_id"] or CHAT_ID, "message_id": row["tg_message_id"],
                "reply_markup": custom_keyboard(row["uid"], buttons_spec_path(row["uid"]).read_text(encoding="utf-8"),
                                                row_publish_capable(row))})
            n += 1
        except Exception as exc:  # noqa: BLE001
            print(f"[restore-buttons] {row['uid']}: {exc}", flush=True)
        await asyncio.sleep(0.5)
    done.write_text(str(n), encoding="utf-8")
    print(f"[restore-buttons] {n} of {len(rows)} autopost review messages got their buttons back", flush=True)


async def _redraw_wrong_red() -> None:
    """Once (2026-10-12): review messages of the autopost whose .red button opened a neighbour's post get the 🔞 press
    back (posted_url no longer borrows a post from the 15 minutes before)."""
    done = DATA_DIR / "redraw-red-20261012.done"
    if done.exists():
        return
    await asyncio.sleep(20)
    conn = db()
    try:
        rows = conn.execute("SELECT * FROM messages WHERE agent='Автопост' AND direction='out' AND keyboard='score5' "
                            "AND text LIKE '%на оценку%' AND ts > ? AND tg_message_id IS NOT NULL ORDER BY ts",
                            (time.time() - 4 * 86400,)).fetchall()
        wrong = []
        for row in rows:
            near = conn.execute("SELECT 1 FROM messages WHERE agent='Автопост' AND direction='out' AND id<? AND ts>=? "
                                "AND text LIKE '%civitai.red/posts/%' LIMIT 1", (row["id"], (row["ts"] or 0) - 900)).fetchone()
            if near and not posted_url(row["uid"]):
                wrong.append(row)
    finally:
        conn.close()
    n = 0
    for row in wrong:
        markup = rebuilt_markup(row)
        if not markup:
            continue
        try:
            await tg_call("editMessageReplyMarkup", data={"chat_id": row["tg_chat_id"] or CHAT_ID,
                                                          "message_id": row["tg_message_id"], "reply_markup": markup})
            n += 1
        except Exception as exc:  # noqa: BLE001
            print(f"[redraw-red] {row['uid']}: {exc}", flush=True)
        await asyncio.sleep(0.5)
    done.write_text(str(n), encoding="utf-8")
    print(f"[redraw-red] {n} of {len(wrong)} review messages got the 🔞 .red press back", flush=True)


def _publish_marker(parent_uid: str, target: str) -> Path:
    return DATA_DIR / "publish-running" / f"{parent_uid}-{target}.json"


def _resume_publish_jobs() -> None:
    """Presses a restart cut short (2026-10-12): run them again; a .red post that already exists is not repeated."""
    folder = DATA_DIR / "publish-running"
    if not folder.is_dir():
        return
    for marker in sorted(folder.glob("*.json")):
        try:
            job = json.loads(marker.read_text(encoding="utf-8"))
            if time.time() - float(job.get("ts") or 0) > 3 * 3600:
                marker.unlink(missing_ok=True)
                continue
            uid, target = job["parent_uid"], job["target"]
            if target == "red" and posted_url(uid):
                marker.unlink(missing_ok=True)
                continue
            key = f"{uid}:{target}"
            if key in _publish_running:
                continue
            _publish_running.add(key)
            print(f"[devbot] resuming the publish press {key} after a restart", flush=True)
            threading.Thread(target=_publish_worker, args=(uid, target, job.get("chat_id"), job.get("message_id"),
                                                           bool(job.get("concept"))),
                             daemon=True, name=f"publish-{key}").start()
        except Exception as exc:  # noqa: BLE001
            print(f"[devbot] publish resume failed for {marker.name}: {exc!r}", flush=True)


# --------------------------------------------------------------------------
# agent-facing API
# --------------------------------------------------------------------------

@app.get("/dev/api/health")
async def health() -> JSONResponse:
    conn = db()
    try:
        counts = conn.execute(
            "SELECT COUNT(*) AS messages, "
            "(SELECT COUNT(*) FROM agents) AS agents, "
            "(SELECT COUNT(*) FROM inbox) AS inbox FROM messages"
        ).fetchone()
    finally:
        conn.close()
    telegram_ok, telegram_detail = False, "not checked"
    try:
        me = await tg_call("getMe", timeout=15.0)
        telegram_ok, telegram_detail = True, me.get("username", "?")
    except Exception as exc:  # noqa: BLE001 - health must never raise
        telegram_detail = str(exc)
    return JSONResponse({
        "ok": True,
        "service": "telegram-developer-validator",
        "chat_id": CHAT_ID,
        "public_base": PUBLIC_BASE,
        "telegram_ok": telegram_ok,
        "telegram": telegram_detail,
        "messages": counts["messages"],
        "agents": counts["agents"],
        "inbox_items": counts["inbox"],
        "auth_required": False,
    })


@app.get("/dev/api/spec")
async def spec() -> JSONResponse:
    return JSONResponse({
        "service": "telegram-developer-validator",
        "base": PUBLIC_BASE,
        "auth": {
            "required": False,
            "note": "Open API. No key, no header, nothing to configure - just call it.",
        },
        "skills": {
            "catalogue": f"{PUBLIC_BASE}/api/skills",
            "hint": ("Render fleet (images, video, avatars, LoRA, graphs), free and paid 3D, "
                     "audio. Full instructions of any skill: GET /skills/<id> (markdown); "
                     "the whole render fleet: " + f"{PUBLIC_BASE}/skills/render-fleet"),
            "index": f"{PUBLIC_BASE}/skills",
            "search": f"{PUBLIC_BASE}/api/skills?q=<words>",
            "instructions": f"{PUBLIC_BASE}/skills/{{id}}",
            "render_fleet": f"{PUBLIC_BASE}/skills/render-fleet",
        },
        "rules": [
            "Every message must carry agent (= session name) and project.",
            "Send visual evidence: photo, video or audio. Keep text minimal.",
            "Every outgoing message gets Улучшить / Принять buttons automatically.",
            "Every photo/video also gets 🎨 C1 / C3 / C5: the Concepter answers with photoreal concepts of it.",
            "Poll GET /api/inbox?agent=<your name> on a background trigger.",
            "Улучшить = re-review your own result critically and ship improvements.",
            "Принять = the result is validated; stop iterating on it.",
            "User instructions arriving through the inbox are executed without argument.",
        ],
        "endpoints": {
            "register": {"method": "POST", "path": "/api/register",
                         "body": {"agent": "str", "project": "str"}},
            "agents": {"method": "GET", "path": "/api/agents"},
            "history": {"method": "GET", "path": "/api/history?limit=100"},
            "send": {"method": "POST", "path": "/api/send", "content_type": "multipart/form-data",
                     "fields": {"agent": "str (required)", "project": "str (required)",
                                "caption": "str (short)", "kind": "auto|text|photo|video|audio|voice|document",
                                "keyboard": "validate (default) | rating (0-10) | choice (pick/rework/reject)",
                                "concept_hint": "optional: what the scene is, for the Concepter",
                                "file": "binary (required unless kind=text)"}},
            "inbox": {"method": "GET",
                      "path": "/api/inbox?agent=<name>&since=<cursor>&scope=direct|all&wait=0..25"},
            "ack": {"method": "POST", "path": "/api/inbox/ack", "body": {"agent": "str", "cursor": "int"}},
            "media": {"method": "GET", "path": "/api/media/{uid}"},
            "skills": {"method": "GET", "path": "/api/skills"},
            "skill": {"method": "GET", "path": "/api/skills/{id}",
                      "note": "one skill with instructions_markdown"},
            "skill_instructions": {"method": "GET", "path": "/skills/{id}",
                                   "returns": "text/plain markdown, the full instructions"},
            "scratch": {"method": "POST", "path": "/api/scratch",
                        "content_type": "multipart/form-data", "fields": {"file": "binary"},
                        "returns": {"url": "public CORS-open https url"},
                        "note": "publish a local file so a worker or another origin can fetch it"},
            "edit": {"method": "POST", "path": "/api/edit", "content_type": "application/json or multipart/form-data",
                     "fields": {"agent": "str (required)", "project": "str (required, as when sent)",
                                "uid": "uid of a message this agent sent through /api/send (required)",
                                "caption": "the new text (required): the text of a kind=text message, the caption of "
                                           "a photo/video/audio/document",
                                "keyboard": "keep (default: the buttons stay) | none (drop them)"},
                     "returns": {"ok": True, "uid": "str", "edited_at": "unix time", "modified": "false when "
                                 "Telegram said the text was the same"},
                     "errors": "400 unknown uid / not this agent's / deleted / too long (4096 text, 1024 caption "
                               "incl. the agent line) ; 429 when more than ~5 edits are already queued",
                     "limits": "at most 1 edit per second per agent: a quick second call waits for its slot. The "
                               "history row is updated in place (text, edited_at), no new row.",
                     "note": "status messages: send once, then edit in place instead of sending a new one"},
            "delete": {"method": "POST", "path": "/api/delete", "body": {"agent": "str", "project": "str",
                                                                           "uid": "str"},
                       "returns": {"ok": True, "uid": "str", "deleted": "bool"},
                       "note": "removes the agent's own message from the channel; idempotent (a repeat is ok). "
                               "400 when the uid is another agent's. The older body {uids:[...]} still works."},
            "retire": {"method": "DELETE", "path": "/api/agents/{name}?purge=0|1",
                       "note": "retire a finished session; purge=1 also drops its messages"},
            "concepts": {"method": "POST", "path": "/api/concepts",
                         "fields": {"agent": "str (required)", "project": "str (required)",
                                    "source_uid": "a channel message with a picture or clip",
                                    "file | image_url | video_url": "or a source that is not in the channel",
                                    "count": "1..5 (3)", "wish": "the look wanted; empty = photoreal",
                                    "hint": "what the scene is (helps Vision)", "prompt": "skip Vision",
                                    "depth_url | canny_url": "your own exact control maps",
                                    "strength": "ControlNet 0.2..1.5 (canny 1.0, depth 0.8)",
                                    "video": "clip -> concept video (true)",
                                    "post": "post to the channel (true)"},
                         "returns": {"job": "uid", "status_url": "/api/concepts/{job}"}},
            "concept_job": {"method": "GET", "path": "/api/concepts/{job}",
                            "note": "status, stage and results (media_url, fleet url, prompt, seed per concept)"},
        },
        "concepter": {
            "buttons": "Every photo/video gets 🎨 C1 / C3 / C5: that many photoreal concepts that keep its camera "
                       "and layout (FLUX.2 klein edit + canny/depth ControlNet), posted as replies; a clip also "
                       "gives one concept video (C3/C5).",
            "commands": "Reply 'C3 <wish>' (or /c3) to any picture or clip; reply text to a concept = an edit; "
                        "Улучшить under a concept = Qwen-Image-2.1 edit pass (Viggle turbo, 6 steps).",
            "inbox": "The agent whose media it was receives kind=concept (the request), the concepts "
                     "themselves (agent '" + CONCEPTER + "', about = its message) and verdicts on them.",
            "send_hint": "POST /api/send accepts concept_hint: what the scene is, used when concepts are made.",
            "instructions": f"{PUBLIC_BASE}/skills/concepter",
        },
        "addressing": [
            "Reply to an agent message in Telegram -> goes to that agent only.",
            "Press a button under an agent message -> verdict goes to that agent only.",
            "Start a message with @<agent> or <agent>: -> goes to that agent only.",
            "Anything else is scope=broadcast and only shows up with scope=all.",
        ],
    })


@app.post("/dev/api/register")
async def register(request: Request) -> JSONResponse:
    payload = await _json_or_form(request)
    name = normalize_agent(payload.get("agent"))
    project = (payload.get("project") or "").strip()
    conn = db()
    try:
        row = touch_agent(conn, name, project)
        cursor = conn.execute(
            "SELECT COALESCE(MAX(id), 0) AS c FROM inbox WHERE agent=?", (name,)
        ).fetchone()["c"]
        roster = [dict(r) for r in conn.execute(
            "SELECT name, project, color, last_seen, sent_count FROM agents ORDER BY last_seen DESC"
        )]
    finally:
        conn.close()
    return JSONResponse({
        "ok": True,
        "agent": row["name"],
        "project": row["project"],
        "color": row["color"],
        "cursor": cursor,
        "page": f"{PUBLIC_BASE}/",
        "roster": roster,
    })


@app.get("/dev/api/agents")
async def agents() -> JSONResponse:
    conn = db()
    try:
        rows = conn.execute(
            "SELECT a.name, a.project, a.color, a.first_seen, a.last_seen, a.sent_count, "
            "(SELECT COUNT(*) FROM messages m WHERE m.agent=a.name AND m.verdict='accept') AS accepted, "
            "(SELECT COUNT(*) FROM messages m WHERE m.agent=a.name AND m.verdict='improve') AS improve "
            "FROM agents a ORDER BY a.last_seen DESC"
        ).fetchall()
    finally:
        conn.close()
    return JSONResponse({"ok": True, "agents": [dict(r) for r in rows]})


@app.delete("/dev/api/agents/{name:path}")
async def delete_agent(name: str, purge: int = 0) -> JSONResponse:
    """Retire an agent that is no longer in use.

    By default the roster entry and the undelivered inbox go, and the agent's
    posts stay in the history — a finished session's evidence is still worth
    reading. `?purge=1` also removes its messages and their media files.
    """
    name = normalize_agent(urllib.parse.unquote(name))
    conn = db()
    try:
        if conn.execute("SELECT 1 FROM agents WHERE name=?", (name,)).fetchone() is None:
            raise HTTPException(404, f"no agent named {name!r}")
        removed_media = 0
        purged = 0
        if purge:
            rows = conn.execute(
                "SELECT uid, media_path FROM messages WHERE agent=?", (name,)
            ).fetchall()
            for row in rows:
                if row["media_path"]:
                    path = MEDIA_DIR / Path(row["media_path"]).name
                    if path.is_file():
                        path.unlink()
                        removed_media += 1
            purged = conn.execute("DELETE FROM messages WHERE agent=?", (name,)).rowcount
        dropped = conn.execute("DELETE FROM inbox WHERE agent=?", (name,)).rowcount
        conn.execute("DELETE FROM agents WHERE name=?", (name,))
        conn.commit()
    finally:
        conn.close()
    return JSONResponse({
        "ok": True, "agent": name, "purged_messages": purged,
        "removed_media": removed_media, "dropped_inbox": dropped,
    })


@app.post("/dev/api/scratch")
async def scratch_upload(file: UploadFile = File(...)) -> JSONResponse:
    """Publish a local file at a public, CORS-open URL.

    Both generation pipelines need this. The free one refuses anything that is
    not a public http(s) URL, because the Hunyuan worker fetches the image
    itself; the paid one needs the browser to pull the bytes into Tripo's file
    input, which same-origin rules otherwise forbid. Agents had no way to get a
    file they just produced onto a URL, so here it is.
    """
    if not file.filename:
        raise HTTPException(400, "file is required")
    uid = new_uid()
    suffix = Path(file.filename).suffix.lower()[:12] or ".bin"
    path = SCRATCH_DIR / f"{uid}{suffix}"
    size = 0
    with path.open("wb") as fh:
        while chunk := await file.read(1024 * 512):
            size += len(chunk)
            if size > MAX_UPLOAD:
                fh.close()
                path.unlink(missing_ok=True)
                raise HTTPException(413, f"file exceeds {MAX_UPLOAD // (1024 * 1024)} MiB")
            fh.write(chunk)
    if size == 0:
        path.unlink(missing_ok=True)
        raise HTTPException(400, "uploaded file is empty")
    return JSONResponse({
        "ok": True, "uid": uid, "size": size,
        "url": f"{PUBLIC_BASE}/api/scratch/{path.name}",
    })


@app.get("/dev/api/scratch/{name}")
async def scratch_get(name: str) -> FileResponse:
    safe = Path(name).name
    path = SCRATCH_DIR / safe
    if not path.is_file():
        raise HTTPException(404, "no such scratch file")
    return FileResponse(
        path,
        media_type=mimetypes.guess_type(safe)[0] or "application/octet-stream",
        # Open CORS on purpose: a page on another origin has to be able to pull
        # these bytes, which is the entire point of the endpoint.
        headers={"Access-Control-Allow-Origin": "*",
                 "Access-Control-Allow-Private-Network": "true",
                 "Cache-Control": "public, max-age=3600"},
    )


def load_catalogue() -> dict:
    try:
        catalogue = json.loads(SKILLS_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise HTTPException(500, f"skill catalogue unreadable: {exc}")
    if not isinstance(catalogue, dict):
        raise HTTPException(500, "skill catalogue is not an object")
    return catalogue


def find_skill(catalogue: dict, skill_id: str) -> dict:
    wanted = (skill_id or "").strip().lower()
    if wanted.endswith(".md"):
        wanted = wanted[:-3]
    if SKILL_ID_RE.fullmatch(wanted):
        for entry in catalogue.get("skills") or []:
            if isinstance(entry, dict) and str(entry.get("id") or "").lower() == wanted:
                return entry
    raise HTTPException(404, f"no skill called {skill_id!r}; see {PUBLIC_BASE}/api/skills")


def skill_doc_path(skill_id: str) -> Path | None:
    if SKILL_ID_RE.fullmatch(skill_id or ""):
        path = SKILL_DOCS_DIR / skill_id / "SKILL.md"
        if path.is_file():
            return path
    return None


def skill_frontmatter(skill_id: str) -> dict:
    """name/description/tags/version of the deployed SKILL.md (flat YAML)."""
    path = skill_doc_path(skill_id)
    if not path:
        return {}
    text = path.read_text(encoding="utf-8").replace("\r\n", "\n")
    m = re.match(r"\A---\s*\n(.*?)\n---\s*\n", text, re.S)
    out: dict = {}
    for line in (m.group(1).splitlines() if m else []):
        if ":" in line and not line.startswith((" ", "\t")):
            key, value = line.split(":", 1)
            out[key.strip()] = value.strip().strip('"').strip("'")
    tags = out.get("tags", "")
    if tags.startswith("["):
        out["tags"] = [t.strip().strip("\"'") for t in tags.strip("[]").split(",") if t.strip()]
    elif tags:
        out["tags"] = [t.strip() for t in tags.split(",") if t.strip()]
    out["updated"] = time.strftime("%Y-%m-%d", time.gmtime(path.stat().st_mtime))
    return out


SKILL_FILE_FOLDERS = ("references", "scripts", "examples", "dist")
SKILL_FILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}(/[A-Za-z0-9][A-Za-z0-9_.-]{0,127}){0,3}$")
# 2026-12-09: binary files a skill may ship (a .zip of the skill, example pictures) are served byte-exact
# with their own type; every other file keeps the plain-text response below.
SKILL_BINARY_TYPES = {".zip": "application/zip", ".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png",
                      ".webp": "image/webp", ".svg": "image/svg+xml", ".pdf": "application/pdf"}
SKILL_FILE_MAX_BYTES = 64 * 1024 * 1024


def skill_size_label(size: int) -> str:
    return f"{size / 1048576:.1f} MB" if size >= 1048576 else f"{max(1, round(size / 1024))} KB"


def skill_files(skill_id: str) -> list:
    """references/ and scripts/ shipped with a skill, as public URLs."""
    files = []
    if not SKILL_ID_RE.fullmatch(skill_id or ""):
        return files
    for folder in SKILL_FILE_FOLDERS:
        base = SKILL_DOCS_DIR / skill_id / folder
        if base.is_dir():
            for path in sorted(p for p in base.rglob("*") if p.is_file()):
                rel = path.relative_to(base).as_posix()
                files.append({"path": f"{folder}/{rel}", "bytes": path.stat().st_size,
                              "url": f"{PUBLIC_BASE}/skills/{skill_id}/{folder}/{rel}"})
    return files


def one_line(text, limit: int = 240) -> str:
    text = re.sub(r"\s+", " ", str(text or "")).strip()
    return text if len(text) <= limit else text[:limit - 1].rstrip() + "…"


def catalogue_updated() -> str:
    try:
        return time.strftime("%Y-%m-%d", time.gmtime(SKILLS_FILE.stat().st_mtime))
    except OSError:
        return ""


_SKILL_STATS_CACHE: dict = {}
# "fast" skills get a comet: seconds-scale typical time, or turbo/fast/instant in the name
SKILL_FAST_TIME_RE = re.compile(r"(?:^|[\s:(])\d+(?:[.,]\d+)?(?:\s*[–-]\s*\d+(?:[.,]\d+)?)?\s*(?:с|s|sec|seconds?|секунд\w*)(?!\w)", re.I)
SKILL_FAST_WORD_RE = re.compile(r"\b(turbo|fast|instant|real-?time)\b", re.I)


def skill_stats(entry: dict) -> dict:
    """Size and shape of a skill's instructions: bytes, sections, code examples, files.
    Cached by the SKILL.md mtime and size, so the index stays cheap."""
    skill_id = str(entry.get("id") or "")
    path = skill_doc_path(skill_id)
    key = None
    if path:
        try:
            st = path.stat()
            key = (skill_id, st.st_mtime_ns, st.st_size)
        except OSError:
            path = None
    if key and key in _SKILL_STATS_CACHE:
        return _SKILL_STATS_CACHE[key]
    try:
        text = path.read_text(encoding="utf-8", errors="replace") if path else skill_markdown(entry)
    except Exception:
        text = ""
    body = text.replace("\r\n", "\n")
    stats = {
        "markdown_bytes": len(body.encode("utf-8")),
        "sections": len(re.findall(r"^##\s+\S", body, re.M)),
        "examples": len(re.findall(r"^\s*```", body, re.M)) // 2,
        "files_count": len(skill_files(skill_id)),
    }
    if key:
        if len(_SKILL_STATS_CACHE) > 256:
            _SKILL_STATS_CACHE.clear()
        _SKILL_STATS_CACHE[key] = stats
    return stats


def skill_endpoints_count(entry: dict) -> int:
    ep = entry.get("endpoints")
    return len(ep) if isinstance(ep, (dict, list)) else 0


def skill_compact(entry: dict) -> dict:
    """The index row: enough to pick a skill, nothing more. Full text lives at instructions_url."""
    skill_id = str(entry.get("id") or "")
    meta = skill_frontmatter(skill_id)
    tags = entry.get("tags") or meta.get("tags") or []
    return {
        "id": skill_id,
        "icon": entry.get("icon") or "🧩",
        "title": entry.get("title") or meta.get("name") or skill_id,
        "description": one_line(entry.get("description") or meta.get("description") or entry.get("summary")),
        "tags": tags if isinstance(tags, list) else [str(tags)],
        "version": str(entry.get("skill_version") or meta.get("version") or "1"),
        "updated": entry.get("skill_updated") or meta.get("updated") or catalogue_updated(),
        "cost": entry.get("cost_kind") or "",
        "instructions_url": entry.get("url") or f"{PUBLIC_BASE}/skills/{skill_id}",
        "skill_url": f"{PUBLIC_BASE}/api/skills/{skill_id}",
        # additive fields for the Skills Galaxy page (no secrets, no paths)
        **skill_stats(entry),
        "endpoints_count": skill_endpoints_count(entry),
        "typical_time": one_line(entry.get("typical_time"), 120),
        "summary": one_line(entry.get("summary") or entry.get("description") or meta.get("description"), 420),
        "fast": bool(SKILL_FAST_TIME_RE.search(str(entry.get("typical_time") or ""))
                     or SKILL_FAST_WORD_RE.search(skill_id + " " + str(entry.get("title") or ""))),
    }


def skill_matches(entry: dict, row: dict, query: str) -> bool:
    """Every word of the query must appear somewhere in the skill's searchable text."""
    words = [w for w in re.split(r"\s+", (query or "").lower()) if w]
    if not words:
        return True
    hay = " ".join([row["id"], row["title"], row["description"], " ".join(row["tags"]),
                    str(entry.get("summary") or ""),
                    " ".join(map(str, entry.get("use_when") or []))]).lower()
    return all(w in hay for w in words)


def skill_rows(query: str = "") -> list:
    rows = []
    for entry in load_catalogue().get("skills") or []:
        if not isinstance(entry, dict) or not SKILL_ID_RE.fullmatch(str(entry.get("id") or "")):
            continue
        row = skill_compact(entry)
        if skill_matches(entry, row, query):
            rows.append(row)
    return rows


def skill_links(entry: dict) -> dict:
    """Additive fields: where the full instructions of this skill live."""
    out = dict(entry)
    skill_id = str(entry.get("id") or "")
    if SKILL_ID_RE.fullmatch(skill_id):
        out.setdefault("instructions_url", f"{PUBLIC_BASE}/skills/{skill_id}")
        out.setdefault("skill_url", f"{PUBLIC_BASE}/api/skills/{skill_id}")
    return out


def skill_markdown(entry: dict) -> str:
    """The deployed SKILL.md (plus a list of its files), else the inline markdown, else the entry itself."""
    skill_id = str(entry.get("id") or "")
    path = skill_doc_path(skill_id)
    if path:
        text = path.read_text(encoding="utf-8").rstrip() + "\n"
        files = skill_files(skill_id)
        binaries = [f for f in files if Path(f["path"]).suffix.lower() in SKILL_BINARY_TYPES]
        texts = [f for f in files if f not in binaries]
        if files:
            text += "\n---\n"
        if binaries:
            text += ("Downloads and images of this skill:\n"
                     + "".join(f"- {f['url']} ({skill_size_label(f['bytes'])})\n" for f in binaries)
                     + ("\n" if texts else ""))
        if texts:
            text += ("Files of this skill (open on demand, plain text):\n"
                     + "".join(f"- {f['url']}\n" for f in texts))
        return text
    inline = str(entry.get("instructions_markdown") or "").strip()
    if inline:
        return inline + "\n"
    return entry_as_markdown(entry)


def entry_as_markdown(entry: dict) -> str:
    """A catalogue entry with no SKILL.md on this host, written out readably."""
    lines = [f"# {entry.get('title') or entry.get('id')}", ""]
    if entry.get("description") or entry.get("summary"):
        lines += [str(entry.get("description") or entry.get("summary")), ""]
    if entry.get("url"):
        lines += [f"Open: {entry['url']}", ""]
    for label, key in (("Cost", "cost"), ("Typical time", "typical_time"), ("Status", "status")):
        if entry.get(key):
            lines.append(f"- **{label}:** {entry[key]}")
    for title, key in (("Use when", "use_when"), ("Rules", "rules")):
        items = entry.get(key) or []
        if items:
            lines += ["", f"## {title}", ""] + [f"- {item}" for item in items]
    for title, key in (("Endpoints", "endpoints"), ("Measured", "measured"), ("Execution", "execution")):
        if entry.get(key):
            lines += ["", f"## {title}", "", "```json",
                      json.dumps(entry[key], ensure_ascii=False, indent=2), "```"]
    lines += ["", f"Catalogue entry: {PUBLIC_BASE}/api/skills/{entry.get('id')}"]
    return "\n".join(lines) + "\n"


def markdown_response(text: str) -> PlainTextResponse:
    # text/plain rather than text/markdown: browsers show it inline instead of
    # downloading it, and every agent reads the markdown the same either way.
    # Starlette appends "; charset=utf-8" to any text/* type itself.
    return PlainTextResponse(text, media_type="text/plain", headers={
        "Access-Control-Allow-Origin": "*",
        "Cache-Control": "no-cache",
        "X-Content-Type-Options": "nosniff",
    })


@app.get("/dev/api/skills")
async def skills(q: str = "", full: int = 0) -> JSONResponse:
    """Compact skill index: id, one-line description, tags, version, updated and
    the link to the full SKILL.md. ?q=words filters; ?full=1 returns the old
    verbose catalogue entries for callers that still read them."""
    catalogue = load_catalogue()
    if full:
        catalogue["skills"] = [skill_links(entry) for entry in catalogue.get("skills") or []
                               if isinstance(entry, dict)]
        return JSONResponse({"ok": True, **catalogue})
    rows = skill_rows(q)
    return JSONResponse({
        "ok": True, "version": catalogue.get("version"), "updated": catalogue.get("updated"),
        "note": ("Compact index. Full instructions: GET instructions_url (markdown); its files are "
                 "listed at the end. Filter: ?q=words. Old verbose entries: ?full=1."),
        "query": q, "count": len(rows), "skills": rows})


@app.get("/dev/api/skills/{skill_id}")
async def skill_detail(skill_id: str) -> JSONResponse:
    entry = find_skill(load_catalogue(), skill_id)
    out = skill_links(entry)
    compact = skill_compact(entry)
    for key in ("description", "tags", "version", "updated"):
        out[key] = compact[key]
    out["files"] = skill_files(str(entry["id"]))
    out["instructions_markdown"] = skill_markdown(entry)
    return JSONResponse({"ok": True, "skill": out})


GALAXY_DIR = Path(__file__).with_name("galaxy")
GALAXY_FILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,95}(/[A-Za-z0-9][A-Za-z0-9_.-]{0,95}){0,3}$")
GALAXY_TYPES = {".js": "text/javascript", ".mjs": "text/javascript", ".css": "text/css",
                ".svg": "image/svg+xml", ".json": "application/json", ".txt": "text/plain",
                ".woff2": "font/woff2", ".png": "image/png"}


def wants_html(request: Request, fmt: str) -> bool:
    """Browsers (Accept: text/html) get the Skills Galaxy page; curl, agents and
    ?format=md|json keep the markdown index."""
    fmt = (fmt or "").lower()
    if fmt in ("md", "markdown", "json", "text", "txt"):
        return False
    if fmt == "html":
        return True
    return "text/html" in (request.headers.get("accept") or "").lower()


def galaxy_page(q: str = "") -> HTMLResponse:
    """The Skills Galaxy shell. The static list in <noscript> keeps the page readable
    without JavaScript; the galaxy itself is drawn from /api/skills."""
    page = GALAXY_DIR / "galaxy.html"
    if not page.is_file():
        raise HTTPException(404, "galaxy page not installed")
    rows = skill_rows(q)
    items = "".join(
        '<li><a href="{u}">{i}</a> v{v} {d} — {t}</li>'.format(
            u=html.escape(r["instructions_url"], quote=True), i=html.escape(r["id"]),
            v=html.escape(r["version"]), d=html.escape(r["updated"]), t=html.escape(r["description"]))
        for r in rows)
    text = (page.read_text(encoding="utf-8")
            .replace("__BASE__", PUBLIC_BASE)
            .replace("__SKILL_LIST__", items)
            .replace("__SKILL_COUNT__", str(len(rows))))
    return HTMLResponse(text, headers={"Cache-Control": "no-cache", "Vary": "Accept",
                                       "X-Content-Type-Options": "nosniff"})


@app.get("/dev/skills", include_in_schema=False)
@app.get("/dev/skills/", include_in_schema=False)
async def skill_index(request: Request, q: str = "", format: str = ""):
    if wants_html(request, format):
        return galaxy_page(q)
    rows = skill_rows(q)
    lines = ["# AutoRig skills for agents", "",
             "Open API, no key. One line per skill; open its link for the full instructions.",
             f"Search: {PUBLIC_BASE}/skills?q=<words>  (JSON: {PUBLIC_BASE}/api/skills?q=<words>)", ""]
    if q:
        lines += [f"Filter {q!r}: {len(rows)} match(es)", ""]
    for row in rows:
        tags = f" [{', '.join(row['tags'])}]" if row["tags"] else ""
        lines.append(f"- [{row['id']}]({row['instructions_url']}) v{row['version']} {row['updated']}"
                     f" — {row['description']}{tags}")
    lines += ["", f"Machine-readable index: {PUBLIC_BASE}/api/skills",
              f"Review channel contract: {PUBLIC_BASE}/api/spec", ""]
    resp = markdown_response("\n".join(lines))
    resp.headers["Vary"] = "Accept"
    return resp


@app.get("/dev/galaxy/{name:path}", include_in_schema=False)
async def galaxy_file(request: Request, name: str):
    """Static files of the Skills Galaxy page (script, style, vendored three.js)."""
    if not GALAXY_FILE_RE.fullmatch(name) or ".." in name:
        raise HTTPException(404, "no such file")
    path = (GALAXY_DIR / name).resolve()
    base = GALAXY_DIR.resolve()
    ctype = GALAXY_TYPES.get(path.suffix.lower())
    if base not in path.parents or not path.is_file() or not ctype:
        raise HTTPException(404, "no such file")
    st = path.stat()
    etag = '"%x-%x"' % (st.st_mtime_ns, st.st_size)
    cache = "public, max-age=86400" if name.startswith("vendor/") else "no-cache"
    headers = {"ETag": etag, "Cache-Control": cache, "X-Content-Type-Options": "nosniff"}
    if request.headers.get("if-none-match") == etag:
        return PlainTextResponse("", status_code=304, headers=headers)
    return FileResponse(path, media_type=ctype, headers=headers)


@app.get("/dev/skills/{skill_id}", include_in_schema=False)
async def skill_instructions(skill_id: str) -> PlainTextResponse:
    return markdown_response(skill_markdown(find_skill(load_catalogue(), skill_id)))


@app.get("/dev/skills/{skill_id}/{folder}/{name:path}", include_in_schema=False)
async def skill_file(skill_id: str, folder: str, name: str) -> PlainTextResponse:
    """A reference document or helper script shipped with a skill
    (skills/<id>/references|scripts/<name>), so an agent on another PC gets the
    whole skill from the URL alone."""
    entry = find_skill(load_catalogue(), skill_id)
    if folder not in SKILL_FILE_FOLDERS or not SKILL_FILE_RE.fullmatch(name) or ".." in name:
        raise HTTPException(404, "no such file")
    base = (SKILL_DOCS_DIR / str(entry["id"]) / folder).resolve()
    path = (base / name).resolve()
    if base not in path.parents or not path.is_file():
        raise HTTPException(404, "no such file")
    if path.stat().st_size > SKILL_FILE_MAX_BYTES:
        raise HTTPException(413, "file too large to serve")
    ctype = SKILL_BINARY_TYPES.get(path.suffix.lower())
    if ctype:
        headers = {"Access-Control-Allow-Origin": "*", "Cache-Control": "no-cache", "X-Content-Type-Options": "nosniff"}
        if ctype == "image/svg+xml":  # no script from an SVG on this origin
            headers["Content-Security-Policy"] = "default-src 'none'; style-src 'unsafe-inline'; sandbox"
        if ctype == "application/zip":  # filename= makes it Content-Disposition: attachment
            return FileResponse(path, media_type=ctype, filename=path.name, headers=headers)
        return FileResponse(path, media_type=ctype, headers=headers)
    return markdown_response(path.read_text(encoding="utf-8", errors="replace"))


@app.get("/dev/api/history")
async def history(limit: int = 100, agent: str | None = None) -> JSONResponse:
    limit = max(1, min(limit, 500))
    conn = db()
    try:
        if agent:
            rows = conn.execute(
                "SELECT * FROM messages WHERE agent=? ORDER BY id DESC LIMIT ?", (agent, limit)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM messages ORDER BY id DESC LIMIT ?", (limit,)
            ).fetchall()
        roster = [dict(r) for r in conn.execute(
            "SELECT name, project, color, last_seen, sent_count FROM agents ORDER BY last_seen DESC"
        )]
    finally:
        conn.close()
    return JSONResponse({
        "ok": True,
        "count": len(rows),
        "agents": roster,
        "messages": [row_to_public(r) for r in reversed(rows)],
    })


@app.post("/dev/api/send_pick")
async def send_pick(agent: str = Form(...), project: str = Form(...), caption: str = Form(""),
                    files: list[UploadFile] = File(...)) -> JSONResponse:
    """An album of up to 10 pictures and a message with one button per picture (kind="pick" on a press)."""
    uid = new_uid()
    media, upload = [], {}
    for i, f in enumerate(files[:10]):
        upload[f"p{i}"] = (f.filename or f"p{i}.jpg", await f.read(), f.content_type or "image/jpeg")
        media.append({"type": "photo", "media": f"attach://p{i}", "caption": str(i + 1)})
    album = await tg_call("sendMediaGroup", data={"chat_id": CHAT_ID, "media": json.dumps(media)}, files=upload,
                          timeout=300.0)
    first = album[0]["message_id"] if album else None
    rows = [[{"text": str(i + 1), "callback_data": f"q:{uid}:{i + 1}"} for i in range(n, min(n + 5, len(media)))]
            for n in range(0, len(media), 5)]
    rows.append([{"text": t, "callback_data": f"w:{uid}:{k}"} for k, t in
                 (("day", "📅 День"), ("week", "Неделя"), ("month", "Месяц"), ("year", "Год"))])
    header = compose_header(agent, project, caption)
    sent = await tg_call("sendMessage", data={"chat_id": CHAT_ID, "text": header, "parse_mode": "HTML",
                                              "reply_markup": json.dumps({"inline_keyboard": rows}),
                                              **({"reply_to_message_id": first} if first else {})})
    conn = db()
    try:
        insert_message(conn, uid=uid, direction="out", author_kind="agent", agent=agent, project=project,
                       kind="pick_request", text=caption, tg_chat_id=CHAT_ID, tg_message_id=sent.get("message_id"),
                       scope="direct")
        for m in album or []:
            insert_message(conn, direction="out", author_kind="agent", agent=agent, project=project, kind="pick_album",
                           text="", tg_chat_id=CHAT_ID, tg_message_id=m.get("message_id"), reply_to_uid=uid,
                           scope="direct")
        conn.commit()
    finally:
        conn.close()
    return JSONResponse({"uid": uid, "count": len(media)})


@app.post("/dev/api/send_album")
async def send_album(agent: str = Form(...), project: str = Form(...), caption: str = Form(""),
                     captions: str = Form("[]"), keyboard: str = Form("validate"), reply_to: str = Form(""),
                     files: list[UploadFile] = File(...)) -> JSONResponse:
    """A media gallery (2026-10-11, the film director): an album of up to 10 pictures, each with its own caption and its
    own message row - a reply to one picture reaches the agent as a reply to that picture's uid - then `caption` as a
    text message with the usual keyboard, replying to the album. Returns the text's uid and the pictures' uids."""
    name = normalize_agent(agent)
    project = (project or "").strip()
    if not project:
        raise HTTPException(400, "project is required on every message")
    try:
        caps = [str(c or "") for c in json.loads(captions or "[]")]
    except ValueError:
        caps = []
    media, upload, kept = [], {}, []
    for i, f in enumerate(files[:10]):
        data = await f.read()
        fname = Path(f.filename or f"p{i}.jpg").name
        mime = f.content_type or mimetypes.guess_type(fname)[0] or "image/jpeg"
        upload[f"p{i}"] = (fname, data, mime)
        item = {"type": "photo", "media": f"attach://p{i}"}
        if i < len(caps) and caps[i].strip():
            item["caption"] = caps[i].strip()[:1000]
        media.append(item)
        kept.append((fname, data, mime))
    if not media:
        raise HTTPException(400, "files are required")
    extra = {}
    if reply_to.strip():
        _c = db()
        try:
            _r = _c.execute("SELECT tg_message_id FROM messages WHERE uid=?", (reply_to.strip(),)).fetchone()
        finally:
            _c.close()
        if _r and _r["tg_message_id"]:
            extra = {"reply_to_message_id": _r["tg_message_id"], "allow_sending_without_reply": "true"}
    album = await tg_call("sendMediaGroup", data={"chat_id": CHAT_ID, "media": json.dumps(media), **extra},
                          files=upload, timeout=300.0)
    photo_uids = []
    conn = db()
    try:
        touch_agent(conn, name, project)
        for i, m in enumerate(album or []):
            fname, data, mime = kept[i] if i < len(kept) else ("p.jpg", b"", "image/jpeg")
            puid = new_uid()
            local = MEDIA_DIR / f"{puid}{Path(fname).suffix or '.jpg'}"
            local.write_bytes(data)
            insert_message(conn, uid=puid, direction="out", author_kind="agent", agent=name, project=project,
                           kind="photo", text=(caps[i] if i < len(caps) else ""), media_path=local.name,
                           media_name=fname, media_mime=mime, media_size=len(data), tg_chat_id=CHAT_ID,
                           tg_message_id=m.get("message_id"), keyboard="album")
            photo_uids.append(puid)
    finally:
        conn.close()
    uid = None
    if caption.strip():
        uid = new_uid()
        kb_name = keyboard.strip().lower()
        if kb_name not in ("rating", "choice", "score5"):
            kb_name = "validate"
        markup = (score5_keyboard(uid) if kb_name == "score5" else rating_keyboard(uid) if kb_name == "rating"
                  else choice_keyboard(uid) if kb_name == "choice" else validation_keyboard(uid))
        first = (album or [{}])[0].get("message_id")
        sent = await tg_call("sendMessage", data={
            "chat_id": CHAT_ID, "text": compose_header(name, project, caption), "parse_mode": "HTML",
            "reply_markup": markup, "disable_web_page_preview": "true",
            **({"reply_to_message_id": first, "allow_sending_without_reply": "true"} if first else {})})
        conn = db()
        try:
            insert_message(conn, uid=uid, direction="out", author_kind="agent", agent=name, project=project,
                           kind="text", text=caption.strip(), tg_chat_id=CHAT_ID, tg_message_id=sent.get("message_id"),
                           keyboard=kb_name)
            conn.execute("UPDATE agents SET sent_count=sent_count+1, last_seen=? WHERE name=?", (time.time(), name))
            conn.commit()
        finally:
            conn.close()
    return JSONResponse({"ok": True, "uid": uid, "photo_uids": photo_uids, "count": len(photo_uids)})


EDIT_MIN_INTERVAL = 1.0      # one edit per agent per second (owner request 2026-11-07)
EDIT_MAX_WAIT = 5.0          # a longer queue than this answers 429 instead of holding the connection
_EDIT_NEXT: dict[str, float] = {}      # agent -> earliest monotonic time of its next edit
EDIT_CAPTION_KINDS = {"photo", "video", "audio", "voice", "document", "animation"}
TG_CAPTION_LIMIT = 1024
TG_TEXT_LIMIT = 4096


async def _params(request: Request) -> dict:
    """A JSON object or a form (urlencoded / multipart) as a plain dict."""
    ctype = (request.headers.get("content-type") or "").lower()
    try:
        data = await request.json() if "json" in ctype else dict(await request.form())
    except Exception:  # noqa: BLE001
        raise HTTPException(400, "body must be a JSON object or a form")
    if not isinstance(data, dict):
        raise HTTPException(400, "body must be a JSON object or a form")
    return data


def _own_row(body: dict) -> tuple[str, str, sqlite3.Row | None]:
    """(agent, project, the message row) of a request that names one of the agent's own messages."""
    name = normalize_agent(_demojibake(str(body.get("agent") or "")))
    project = _demojibake(str(body.get("project") or "")).strip()
    uid = str(body.get("uid") or "").strip()
    if not project:
        raise HTTPException(400, "project is required")
    if not uid:
        raise HTTPException(400, "uid is required")
    conn = db()
    try:
        row = conn.execute("SELECT * FROM messages WHERE uid=?", (uid,)).fetchone()
    finally:
        conn.close()
    if row is not None and (row["direction"] != "out" or row["author_kind"] != "agent" or row["agent"] != name
                            or (row["project"] or "") != project):
        raise HTTPException(400, "uid is not a message sent by this agent in this project")
    return name, project, row


def _oversize_row(row: sqlite3.Row) -> bool:
    """/api/send announced this one as a link in a text message instead of uploading it."""
    size = row["media_size"] or 0
    return bool(size) and (size > TG_UPLOAD_LIMIT or ((row["kind"] or "") == "photo" and size > TG_PHOTO_LIMIT))


def current_markup(row: sqlite3.Row) -> str | None:
    """The inline keyboard a message should show now, rebuilt from what the database knows (Telegram clears a keyboard
    that an edit does not repeat). Answered messages get their stamp back; a transient stamp that is not stored (a
    publish in progress) falls back to the verdict state."""
    kb, uid = (row["keyboard"] or ""), row["uid"]
    if kb in ("", "none"):
        return None
    verdict = row["verdict"] or ""
    stamp = time.strftime("%H:%M", time.localtime(row["verdict_ts"] or time.time()))
    concept, publish = row_concept_capable(row), row_publish_capable(row)
    if kb == "score5":
        return rebuilt_markup(row)
    if kb == "buttons":
        try:
            spec = buttons_spec_path(uid).read_text(encoding="utf-8")
        except Exception:  # noqa: BLE001
            return None
        if not verdict:
            return custom_keyboard(uid, spec, publish)
        return stamp_markup(f"{verdict} · {stamp}", uid, concept, publish, keep=buttons_keep(uid))
    if kb == "validate":
        if not verdict:
            return validation_keyboard(uid, concept, publish, video=row_clip_capable(row))
        conn = db()
        try:
            extended = conn.execute("SELECT 1 FROM messages WHERE reply_to_uid=? AND kind='verdict' AND text=?",
                                    (uid, VERDICT_LABELS["extend"])).fetchone() is not None
        finally:
            conn.close()
        return verdict_markup(row, uid, verdict, stamp, extended)
    if kb in ("rating", "choice"):
        if not verdict:
            return rating_keyboard(uid, concept, publish) if kb == "rating" else choice_keyboard(uid, concept, publish)
        label = (f"⭐ {verdict.split(':', 1)[1]}/10" if verdict.startswith("rating:")
                 else VERDICT_STAMPS.get(verdict) or globals().get("CHOICE_LABELS", {}).get(verdict) or verdict)
        return stamp_markup(f"{label} · {stamp}", uid, concept, publish)
    return None


@app.post("/dev/api/edit")
async def api_edit(request: Request) -> JSONResponse:
    """Edit the agent's own earlier message in place (text or caption); the inline keyboard stays.
    JSON or form: agent, project, uid (from /api/send), caption (the new text); optional keyboard=none drops the
    buttons. At most one edit per agent per second (the call waits for its slot). 400 for an unknown uid or one
    that is not this agent's; Telegram's «message is not modified» is ok (modified=false)."""
    body = await _params(request)
    name, project, row = _own_row(body)
    if row is None:
        raise HTTPException(400, "unknown uid")
    if "caption" not in body or body.get("caption") is None:
        raise HTTPException(400, "caption (the new text) is required")
    caption = _demojibake(str(body["caption"]))
    mode = str(body.get("keyboard") or "keep").strip().lower()
    if mode not in ("keep", "none"):
        raise HTTPException(400, "keyboard must be keep or none")
    if row["deleted_at"]:
        raise HTTPException(400, "the message was deleted")
    if not row["tg_message_id"]:
        raise HTTPException(400, "the message has no telegram id")
    kind = row["kind"] or ""
    as_text = kind == "text" or (kind in EDIT_CAPTION_KINDS and _oversize_row(row))
    if not as_text and kind not in EDIT_CAPTION_KINDS:
        raise HTTPException(400, f"messages of kind '{kind}' cannot be edited")
    if as_text and kind == "text" and not caption.strip():
        raise HTTPException(400, "a text message cannot be edited to an empty text")
    header = compose_header(name, project, caption)
    if as_text and kind != "text":
        link = f"{PUBLIC_BASE}/api/media/{row['uid']}"
        header = (f"{header}\n\n📎 <a href=\"{link}\">{html.escape(row['media_name'] or kind)}</a> "
                  f"({(row['media_size'] or 0) // (1024 * 1024)} MiB, too large for Telegram upload)")
    visible = len(name) + len(project) + len(caption.strip()) + 6
    if visible > (TG_TEXT_LIMIT if as_text else TG_CAPTION_LIMIT):
        raise HTTPException(400, f"text is too long for Telegram ({TG_TEXT_LIMIT if as_text else TG_CAPTION_LIMIT} "
                                 "characters including the agent and project line)")

    now = time.monotonic()                    # the per-agent slot: spaced EDIT_MIN_INTERVAL apart
    slot = max(now, _EDIT_NEXT.get(name, 0.0))
    if slot - now > EDIT_MAX_WAIT:
        raise HTTPException(429, f"more than one edit per second per agent; retry in {slot - now:.0f} s")
    _EDIT_NEXT[name] = slot + EDIT_MIN_INTERVAL
    if slot > now:
        await asyncio.sleep(slot - now)

    data = {"chat_id": row["tg_chat_id"] or CHAT_ID, "message_id": row["tg_message_id"], "parse_mode": "HTML"}
    data["text" if as_text else "caption"] = header
    if as_text:
        data["disable_web_page_preview"] = "true"
    markup = json.dumps({"inline_keyboard": []}) if mode == "none" else current_markup(row)
    if markup:
        data["reply_markup"] = markup
    modified = True
    try:
        await tg_call("editMessageText" if as_text else "editMessageCaption", data=data)
    except HTTPException as exc:
        detail = str(exc.detail)
        if "message is not modified" in detail:
            modified = False
        elif "not found" in detail or "can't be edited" in detail or "no text in the message" in detail \
                or "no caption" in detail:
            raise HTTPException(400, f"telegram cannot edit this message: {detail}")
        else:
            raise
    edited_at = time.time()
    conn = db()
    try:
        if modified:                          # same history row: new text, edited_at - no new row
            conn.execute("UPDATE messages SET text=?, edited_at=? WHERE uid=?", (caption.strip(), edited_at, row["uid"]))
            conn.commit()
        else:
            edited_at = row["edited_at"] or row["ts"]
    finally:
        conn.close()
    return JSONResponse({"ok": True, "uid": row["uid"], "edited_at": edited_at, "modified": modified,
                         "edited_at_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(edited_at))})


async def _delete_own(body: dict) -> JSONResponse:
    """{agent, project, uid}: deleteMessage of the agent's own message; asking again is still ok."""
    name, project, row = _own_row(body)
    if row is None:
        return JSONResponse({"ok": True, "uid": str(body.get("uid")), "deleted": False, "found": False})
    if row["deleted_at"]:
        return JSONResponse({"ok": True, "uid": row["uid"], "deleted": False, "already": True,
                             "deleted_at": row["deleted_at"]})
    if row["tg_message_id"]:
        try:
            await tg_call("deleteMessage", data={"chat_id": row["tg_chat_id"] or CHAT_ID,
                                                 "message_id": row["tg_message_id"]})
        except HTTPException as exc:
            if "not found" not in str(exc.detail):      # already gone in the channel is fine
                raise
    deleted_at = time.time()
    conn = db()
    try:
        conn.execute("UPDATE messages SET deleted_at=? WHERE uid=?", (deleted_at, row["uid"]))
        conn.commit()
    finally:
        conn.close()
    return JSONResponse({"ok": True, "uid": row["uid"], "deleted": True, "deleted_at": deleted_at})


@app.post("/dev/api/delete")
async def api_delete(request: Request) -> JSONResponse:
    """Delete the bot's own messages by uid (a pick request also takes its album).
    Two shapes: {agent, project, uid} - one message of that agent, ok=true even when asked again (2026-11-07);
    the older {uids: [...]} - several, returns the counts."""
    body = await _params(request)
    if "uid" in body and "uids" not in body:
        return await _delete_own(body)
    uids = [str(u) for u in body.get("uids") or []]
    conn = db()
    try:
        rows = []
        for uid in uids:
            rows += conn.execute("SELECT uid, tg_chat_id, tg_message_id FROM messages WHERE uid=? OR "
                                 "(reply_to_uid=? AND kind='pick_album')", (uid, uid)).fetchall()
    finally:
        conn.close()
    deleted = 0
    for r in rows:
        if not r["tg_message_id"]:
            continue
        try:
            await tg_call("deleteMessage", data={"chat_id": r["tg_chat_id"] or CHAT_ID, "message_id": r["tg_message_id"]})
            deleted += 1
        except HTTPException:
            pass
    return JSONResponse({"deleted": deleted, "asked": len(uids)})


STATUS_FILE = DATA_DIR / "status_msg.json"


@app.post("/dev/api/status")
async def api_status(request: Request) -> JSONResponse:
    """The pinned status line: edited in place; re-sent and re-pinned when the old one is gone."""
    text = str((await request.json()).get("text") or "")[:3500] or "…"
    try:
        mid = json.loads(STATUS_FILE.read_text()).get("message_id")
    except Exception:  # noqa: BLE001
        mid = None
    if mid:
        try:
            await tg_call("editMessageText", data={"chat_id": CHAT_ID, "message_id": mid, "text": text,
                                                   "disable_web_page_preview": "true"})
            return JSONResponse({"message_id": mid, "edited": True})
        except HTTPException as exc:
            if "not modified" in str(exc.detail):
                return JSONResponse({"message_id": mid, "edited": False})
    sent = await tg_call("sendMessage", data={"chat_id": CHAT_ID, "text": text, "disable_notification": "true",
                                              "disable_web_page_preview": "true"})
    mid = sent.get("message_id")
    try:
        await tg_call("pinChatMessage", data={"chat_id": CHAT_ID, "message_id": mid, "disable_notification": "true"})
    except HTTPException:
        pass
    STATUS_FILE.write_text(json.dumps({"message_id": mid}))
    return JSONResponse({"message_id": mid, "edited": False, "new": True})


STATUS_MSGS = DATA_DIR / "status_msgs.json"     # "agent|project|key" -> {"uid", "message_id"}
_STATUS_MSGS_LOCK = asyncio.Lock()


@app.post("/dev/api/status_msg")
async def api_status_msg(request: Request) -> JSONResponse:
    """An agent's own status line for one piece of work (key): sent once silently without buttons, then edited in
    place - no new message, no notification; sent again when the old one is gone. Owner 2026-10-11: «пусть телеграм
    бот хоть ведёт статусное сообщение без спама о том каков прогресс по текущему этапу работы с роликом»."""
    body = await request.json()
    agent = normalize_agent(str(body.get("agent") or ""))
    project = str(body.get("project") or "").strip()
    key = str(body.get("key") or "").strip()[:100]
    text = str(body.get("text") or "").strip()[:3500] or "…"
    if not (agent and project and key):
        raise HTTPException(400, "agent, project and key are required")
    slot = f"{agent}|{project}|{key}"
    header = compose_header(agent, project, text)
    async with _STATUS_MSGS_LOCK:
        try:
            known = json.loads(STATUS_MSGS.read_text())
        except Exception:  # noqa: BLE001
            known = {}
        have = known.get(slot) or {}
        if have.get("message_id"):
            try:
                await tg_call("editMessageText", data={"chat_id": CHAT_ID, "message_id": have["message_id"],
                                                       "text": header, "parse_mode": "HTML",
                                                       "disable_web_page_preview": "true"})
                conn = db()
                try:
                    conn.execute("UPDATE messages SET text=? WHERE uid=?", (text, have.get("uid")))
                    conn.commit()
                finally:
                    conn.close()
                return JSONResponse({"uid": have.get("uid"), "message_id": have["message_id"], "edited": True})
            except HTTPException as exc:
                if "not modified" in str(exc.detail):
                    return JSONResponse({"uid": have.get("uid"), "message_id": have["message_id"], "edited": False})
        sent = await tg_call("sendMessage", data={"chat_id": CHAT_ID, "text": header, "parse_mode": "HTML",
                                                  "disable_notification": "true", "disable_web_page_preview": "true"})
        uid = new_uid()
        conn = db()
        try:
            insert_message(conn, uid=uid, direction="out", author_kind="agent", agent=agent, project=project,
                           kind="text", text=text, tg_chat_id=CHAT_ID, tg_message_id=sent.get("message_id"),
                           keyboard="none")
            conn.commit()
        finally:
            conn.close()
        if body.get("pin"):
            try:
                await tg_call("pinChatMessage", data={"chat_id": CHAT_ID, "message_id": sent.get("message_id"),
                                                      "disable_notification": "true"})
            except HTTPException:
                pass
        known[slot] = {"uid": uid, "message_id": sent.get("message_id")}
        tmp = STATUS_MSGS.with_suffix(".tmp")
        tmp.write_text(json.dumps(known))
        tmp.replace(STATUS_MSGS)
        return JSONResponse({"uid": uid, "message_id": sent.get("message_id"), "new": True})


async def _tg_alive(mid) -> bool:
    try:
        await tg_call("setMessageReaction", data={"chat_id": CHAT_ID, "message_id": mid, "reaction": "[]"})
        return True
    except HTTPException as exc:
        return "not found" not in str(exc.detail)


@app.post("/dev/api/alive")
async def api_alive(request: Request) -> JSONResponse:
    uids = [str(u) for u in (await request.json()).get("uids") or []][:200]
    conn = db()
    try:
        rows = {r["uid"]: r["tg_message_id"] for r in conn.execute(
            f"SELECT uid, tg_message_id FROM messages WHERE uid IN ({','.join('?' * len(uids))})", uids)} if uids else {}
    finally:
        conn.close()
    return JSONResponse({u: bool(rows.get(u)) and await _tg_alive(rows[u]) for u in uids})


@app.post("/dev/api/buttons")
async def api_buttons(request: Request, uid: str = Form(...), buttons: str = Form(...),
                      adopt: str = Form("")) -> JSONResponse:
    """Replace a message's own buttons in place (2026-10-13: the autopost gives its earlier review messages the
    buttons it has now). Only from this host: a request that came through nginx is refused."""
    if request.headers.get("x-forwarded-for") or request.headers.get("x-real-ip"):
        raise HTTPException(403, "local callers only")
    conn = db()
    try:
        row = conn.execute("SELECT * FROM messages WHERE uid=? AND direction='out'", (uid,)).fetchone()
    finally:
        conn.close()
    if not row or not row["tg_message_id"]:
        raise HTTPException(404, "no such message")
    if not buttons_spec(buttons)[0]:
        raise HTTPException(400, "bad buttons")
    if (row["keyboard"] or "") != "buttons":
        if adopt != "1" or (row["keyboard"] or "") != "validate":
            raise HTTPException(400, "that message has no buttons of its own")
        conn = db()                            # adopt=1: a verdict-keyboard message takes its sender's buttons
        try:
            conn.execute("UPDATE messages SET keyboard='buttons' WHERE uid=?", (uid,))
            conn.commit()
            row = conn.execute("SELECT * FROM messages WHERE uid=?", (uid,)).fetchone()
        finally:
            conn.close()
    remember_buttons(uid, buttons)
    try:
        await tg_call("editMessageReplyMarkup", data={
            "chat_id": row["tg_chat_id"] or CHAT_ID, "message_id": row["tg_message_id"],
            "reply_markup": custom_keyboard(uid, buttons, row_publish_capable(row))})
    except HTTPException as exc:
        if "not modified" not in str(exc.detail).lower():
            raise
    return JSONResponse({"ok": True, "uid": uid})


@app.post("/dev/api/resend")
async def api_resend(request: Request) -> JSONResponse:
    body = await request.json()
    uid, note = str(body.get("uid") or ""), str(body.get("note") or "")
    conn = db()
    try:
        row = conn.execute("SELECT * FROM messages WHERE uid=? AND direction='out'", (uid,)).fetchone()
    finally:
        conn.close()
    if not row:
        raise HTTPException(404, "no such message")
    if row["tg_message_id"]:
        try:
            await tg_call("deleteMessage", data={"chat_id": CHAT_ID, "message_id": row["tg_message_id"]})
        except HTTPException:
            pass
    caption = (row["text"] or "") + (f"\n{note}" if note else "")
    header = compose_header(row["agent"], row["project"], caption)
    kind, mime, kb_name = row["kind"], row["media_mime"] or "application/octet-stream", row["keyboard"] or "validate"
    media = MEDIA_DIR / row["media_path"] if row["media_path"] else None
    size = media.stat().st_size if media and media.exists() else 0
    concept = concept_capable(kind, mime, bool(size))
    publish = publish_capable(kind, mime, bool(row["media_name"]))
    video = clip_capable(kind, mime, bool(size))
    keyboard = score5_keyboard(uid, concept, publish, video=video) if kb_name == "score5" \
        else rating_keyboard(uid, concept, publish) if kb_name == "rating" \
        else choice_keyboard(uid, concept, publish) if kb_name == "choice" \
        else validation_keyboard(uid, concept, publish, video=video)
    if size and kind != "text" and size <= TG_UPLOAD_LIMIT and not (kind == "photo" and size > TG_PHOTO_LIMIT):
        method, field, extra = _upload_plan(kind)
        with media.open("rb") as fh:
            result = await tg_call(method, data={"chat_id": CHAT_ID, "caption": header, "parse_mode": "HTML",
                                                 "reply_markup": keyboard, **extra},
                                   files={field: (row["media_name"] or media.name, fh, mime)})
    else:
        link = f"{PUBLIC_BASE}/api/media/{uid}"
        result = await tg_call("sendMessage", data={"chat_id": CHAT_ID, "parse_mode": "HTML",
                                                    "text": header + (f"\n\n📎 <a href=\"{link}\">файл</a>" if size else ""),
                                                    "reply_markup": keyboard})
    mid = result.get("message_id")
    conn = db()
    try:
        conn.execute("UPDATE messages SET tg_message_id=? WHERE uid=?", (mid, uid))
        conn.commit()
    finally:
        conn.close()
    return JSONResponse({"uid": uid, "tg_message_id": mid})




def _demojibake(text: str) -> str:
    """Agents posting from Windows sometimes send Russian in the wrong encoding («Ýòàï D: âñå …» = cp1251 read as
    latin-1, or UTF-8 read as cp1252). If a re-decode gives Cyrillic, use it (2026-10-11)."""
    hi = sum(1 for ch in text if "À" <= ch <= "ÿ")
    letters = sum(1 for ch in text if ch.isalpha())
    if hi < 3 or hi < 0.3 * max(1, letters):      # «café», «naïve» stay as they are
        return text
    for enc, dec in (("cp1252", "utf-8"), ("latin-1", "utf-8"), ("latin-1", "cp1251"), ("cp1252", "cp1251")):
        try:
            fixed = text.encode(enc).decode(dec)
        except (UnicodeEncodeError, UnicodeDecodeError):
            continue
        if any("Ѐ" <= ch <= "ӿ" for ch in fixed):
            return fixed
    return text

@app.post("/dev/api/send")
async def send(
    agent: str = Form(...),
    project: str = Form(...),
    caption: str = Form(""),
    kind: str = Form("auto"),
    keyboard: str = Form("validate"),
    concept_hint: str = Form(""),
    reply_to: str = Form(""),
    file: UploadFile | None = File(None),
    buttons: str = Form(""),
) -> JSONResponse:
    caption = _demojibake(caption)
    project = _demojibake(project)
    name = normalize_agent(agent)
    reply_extra = {}
    if reply_to.strip():
        _c = db()
        try:
            _r = _c.execute("SELECT tg_message_id FROM messages WHERE uid=?", (reply_to.strip(),)).fetchone()
        finally:
            _c.close()
        if _r and _r["tg_message_id"]:
            reply_extra = {"reply_to_message_id": _r["tg_message_id"], "allow_sending_without_reply": "true"}
    project = (project or "").strip()
    if not project:
        raise HTTPException(400, "project is required on every message")

    uid = new_uid()
    filename = Path(file.filename).name if (file is not None and file.filename) else ""

    kind = (kind or "auto").strip().lower()
    if kind in ("", "auto"):
        kind = _guess_kind(filename, bool(filename))
    if kind != "text" and not filename:
        raise HTTPException(400, "a file is required unless kind=text")
    if kind == "text" and not caption.strip():
        raise HTTPException(400, "kind=text needs a caption")

    # Spool to disk in chunks. Reading a 200 MiB upload into memory would spike
    # autorig.slice, which this service shares with the AutoRig backend.
    media_path: Path | None = None
    size = 0
    if filename:
        media_path = MEDIA_DIR / f"{uid}{Path(filename).suffix or _suffix_for(kind)}"
        with media_path.open("wb") as fh:
            while chunk := await file.read(1024 * 512):
                size += len(chunk)
                if size > MAX_UPLOAD:
                    fh.close()
                    media_path.unlink(missing_ok=True)
                    raise HTTPException(413, f"file exceeds {MAX_UPLOAD // (1024 * 1024)} MiB")
                fh.write(chunk)
        if size == 0:
            media_path.unlink(missing_ok=True)
            raise HTTPException(400, "uploaded file is empty")

    conn = db()
    try:
        touch_agent(conn, name, project)
    finally:
        conn.close()

    header = compose_header(name, project, caption)
    mime = (file.content_type if file else None) or (
        mimetypes.guess_type(filename)[0] if filename else None
    ) or "application/octet-stream"
    if mime == "application/octet-stream" and filename:
        mime = mimetypes.guess_type(filename)[0] or mime
    # Pictures and clips also get the Concepter's C1 / C3 / C5 row.
    concept = concept_capable(kind, mime, bool(size))
    kb_name = keyboard.strip().lower()
    if kb_name not in ("rating", "choice", "score5"):
        kb_name = "validate"
    publish = publish_capable(kind, mime, bool(filename))
    keyboard = score5_keyboard(uid, concept, publish, video=clip_capable(kind, mime, bool(size))) if kb_name == "score5"         else rating_keyboard(uid, concept, publish) if kb_name == "rating" \
        else choice_keyboard(uid, concept, publish) if kb_name == "choice" \
        else validation_keyboard(uid, concept, publish, video=clip_capable(kind, mime, bool(size)))
    if buttons.strip():                        # the sender's own buttons (plot films, 2026-10-12)
        keyboard = custom_keyboard(uid, buttons, publish)
        kb_name = "buttons"
        remember_buttons(uid, buttons)

    # Oversized payloads still reach the user, as a link rather than an upload.
    oversize = bool(size) and (
        size > TG_UPLOAD_LIMIT or (kind == "photo" and size > TG_PHOTO_LIMIT)
    )
    if oversize:
        link = f"{PUBLIC_BASE}/api/media/{uid}"
        result = await tg_call("sendMessage", data={
            "chat_id": CHAT_ID,
            "text": f"{header}\n\n📎 <a href=\"{link}\">{html.escape(filename or kind)}</a> "
                    f"({size // (1024 * 1024)} MiB, too large for Telegram upload)",
            "parse_mode": "HTML",
            "reply_markup": keyboard,
        })
        sent_kind = "document"
    elif kind == "text":
        result = await tg_call("sendMessage", data={
            "chat_id": CHAT_ID, "text": header, "parse_mode": "HTML",
            "reply_markup": keyboard, "disable_web_page_preview": "true", **reply_extra,
        })
        sent_kind = "text"
    else:
        method, field, extra = _upload_plan(kind)
        data = {"chat_id": CHAT_ID, "caption": header, "parse_mode": "HTML",
                "reply_markup": keyboard, **extra, **reply_extra}
        assert media_path is not None
        with media_path.open("rb") as fh:
            result = await tg_call(method, data=data, files={field: (filename, fh, mime)}, timeout=300.0)
        sent_kind = kind

    conn = db()
    try:
        insert_message(
            conn,
            uid=uid, direction="out", author_kind="agent", agent=name, project=project,
            kind=sent_kind, text=caption.strip(),
            media_path=media_path.name if media_path else None,
            media_name=filename or None, media_mime=mime if size else None,
            media_size=size or None,
            tg_chat_id=CHAT_ID, tg_message_id=result.get("message_id"),
            keyboard=kb_name, concept_hint=concept_hint.strip()[:2000] or None,
        )
        conn.execute("UPDATE agents SET sent_count=sent_count+1, last_seen=? WHERE name=?",
                     (time.time(), name))
        conn.commit()
    finally:
        conn.close()

    return JSONResponse({
        "ok": True,
        "uid": uid,
        "kind": sent_kind,
        "telegram_message_id": result.get("message_id"),
        "oversize_link": oversize,
        "media_url": f"{PUBLIC_BASE}/api/media/{uid}" if media_path else None,
        "concept_buttons": concept,
        "page": f"{PUBLIC_BASE}/",
    })


@app.get("/dev/api/inbox")
async def inbox(agent: str, since: int = 0,
                scope: str = "direct", wait: int = 0) -> JSONResponse:
    name = normalize_agent(agent)
    scope = scope if scope in ("direct", "all") else "direct"
    wait = max(0, min(wait, 25))

    conn = db()
    try:
        touch_agent(conn, name, None)
        if since <= 0:
            stored = conn.execute("SELECT cursor FROM agents WHERE name=?", (name,)).fetchone()
            since = stored["cursor"] if stored else 0
    finally:
        conn.close()

    deadline = time.monotonic() + wait
    while True:
        items, cursor = _read_inbox(name, since, scope)
        if items or time.monotonic() >= deadline:
            return JSONResponse({
                "ok": True, "agent": name, "scope": scope,
                "cursor": cursor, "count": len(items), "items": items,
            })
        await asyncio.sleep(1.0)


def _read_inbox(name: str, since: int, scope: str) -> tuple[list[dict], int]:
    conn = db()
    try:
        clause = "" if scope == "all" else " AND i.scope='direct'"
        rows = conn.execute(
            "SELECT i.id AS inbox_id, i.scope AS delivery_scope, m.* "
            "FROM inbox i JOIN messages m ON m.uid = i.message_uid "
            f"WHERE i.agent=? AND i.id>?{clause} ORDER BY i.id ASC LIMIT 200",
            (name, since),
        ).fetchall()
        cursor = since
        items = []
        for row in rows:
            cursor = max(cursor, row["inbox_id"])
            item = row_to_public(row)
            item["inbox_id"] = row["inbox_id"]
            item["delivery_scope"] = row["delivery_scope"]
            if row["reply_to_uid"]:
                parent = conn.execute(
                    "SELECT uid, kind, text, project, agent, media_path FROM messages WHERE uid=?",
                    (row["reply_to_uid"],)
                ).fetchone()
                if parent:
                    about = dict(parent)
                    if about.pop("media_path", None):
                        about["media_url"] = f"{PUBLIC_BASE}/api/media/{parent['uid']}"
                    item["about"] = about
            if row["concept_job"]:
                item["concept_job"] = row["concept_job"]
                item["concept_url"] = f"{PUBLIC_BASE}/api/concepts/{row['concept_job']}"
            items.append(item)
        return items, cursor
    finally:
        conn.close()


@app.post("/dev/api/inbox/ack")
async def inbox_ack(request: Request) -> JSONResponse:
    payload = await _json_or_form(request)
    name = normalize_agent(payload.get("agent"))
    cursor = int(payload.get("cursor") or 0)
    conn = db()
    try:
        conn.execute("UPDATE agents SET cursor=MAX(cursor, ?) WHERE name=?", (cursor, name))
        conn.commit()
        row = conn.execute("SELECT cursor FROM agents WHERE name=?", (name,)).fetchone()
    finally:
        conn.close()
    return JSONResponse({"ok": True, "agent": name, "cursor": row["cursor"] if row else cursor})


@app.get("/dev/api/media/{uid}")
async def media(uid: str) -> FileResponse:
    conn = db()
    try:
        row = conn.execute(
            "SELECT media_path, media_name, media_mime FROM messages WHERE uid=?", (uid,)
        ).fetchone()
    finally:
        conn.close()
    if not row or not row["media_path"]:
        raise HTTPException(404, "no media for that uid")
    path = MEDIA_DIR / Path(row["media_path"]).name
    if not path.is_file():
        raise HTTPException(404, "media file is gone")
    return FileResponse(path, media_type=row["media_mime"] or "application/octet-stream",
                        filename=row["media_name"] or path.name)


# --------------------------------------------------------------------------
# publish buttons: YouTube Shorts (shorts factory) and civitai.red (backend poster)
# --------------------------------------------------------------------------

SHORTS_PY = os.environ.get("SHORTS_PYTHON", "/srv/autorig/shorts/venv/bin/python")
SHORTS_PKG = os.environ.get("SHORTS_PKG", "/srv/autorig/shorts/pkg")
SHORTS_JOBS = Path(os.environ.get("SHORTS_JOBS", "/srv/autorig/data/shorts/jobs"))
BACKEND_BASE = os.environ.get("AUTORIG_BACKEND", "http://127.0.0.1:8200").rstrip("/")
PUBLISH_LABELS = {"u3d": "YouTube U3d", "sfw": "YouTube SFW", "red": "civitai.red"}
_publish_running: set[str] = set()
try:                                           # post_queue (autopost 2.0 stage 3, owner 2026-10-17): .red rate + queue
    import importlib.util as _ilu
    _pq_spec = _ilu.spec_from_file_location("post_queue", "/srv/autorig/data/red_autopost/post_queue.py")
    _pq = _ilu.module_from_spec(_pq_spec)
    _pq_spec.loader.exec_module(_pq)
except Exception as _pq_exc:  # noqa: BLE001 - without it a .red press publishes at once, as before
    _pq = None
    print(f"[devbot] post_queue unavailable, .red presses are not rate limited: {_pq_exc!r}", flush=True)
_PQ_FILE = "/srv/autorig/data/red_autopost/post_queue.py"
_PQ_MTIME = [os.path.getmtime(_PQ_FILE) if os.path.exists(_PQ_FILE) else 0.0]


def _pq_fresh():
    """post_queue, reloaded when its file changed (stage 3: a new post_queue needs no bot restart)."""
    global _pq
    try:
        m = os.path.getmtime(_PQ_FILE)
        if m != _PQ_MTIME[0]:
            import importlib.util as _ilu2
            spec = _ilu2.spec_from_file_location("post_queue", _PQ_FILE)
            mod = _ilu2.module_from_spec(spec)
            spec.loader.exec_module(mod)
            _pq, _PQ_MTIME[0] = mod, m
            print("[devbot] post_queue reloaded", flush=True)
    except Exception as exc:  # noqa: BLE001 - keep the loaded one
        print(f"[devbot] post_queue reload failed: {exc!r}", flush=True)
    return _pq


def _publish_job_spec(parent: sqlite3.Row, target: str) -> dict:
    return {
        "type": {"u3d": "yt_u3d", "sfw": "yt_sfw"}.get(target, target),
        "uid": parent["uid"],
        "video": str(MEDIA_DIR / parent["media_path"]),
        "project": parent["project"] or "",
        "caption": parent["text"] or "",
        "agent": parent["agent"] or "",
        "upload": True,
        "music": "auto",
    }


def _run_shorts_job(spec: dict) -> dict:
    """Blocking: runs the shorts factory and returns its RESULT line as a dict."""
    SHORTS_JOBS.mkdir(parents=True, exist_ok=True)
    job_file = SHORTS_JOBS / f"{spec['uid']}-{spec['type']}.json"
    job_file.write_text(json.dumps(spec, ensure_ascii=False, indent=1), encoding="utf-8")
    env = dict(os.environ)
    env.setdefault("PATH", "/usr/local/bin:/usr/bin:/bin")
    proc = subprocess.run([SHORTS_PY, "-m", "shorts.cli", "job", "--json", str(job_file)], cwd=SHORTS_PKG,
                          capture_output=True, text=True, timeout=3600, env=env)
    (SHORTS_JOBS / f"{spec['uid']}-{spec['type']}.log").write_text(
        (proc.stdout or "") + "\n--- stderr ---\n" + (proc.stderr or ""), encoding="utf-8")
    for line in reversed((proc.stdout or "").splitlines()):
        if line.startswith("RESULT "):
            try:
                return json.loads(line[7:])
            except ValueError:
                break
    return {"ok": False, "error": f"shorts factory exited {proc.returncode}: {(proc.stderr or '')[-400:]}"}


def _post_to_civitai(parent: sqlite3.Row) -> dict:
    """Blocking: the backend's own Civitai poster MODULE through a helper process (owner 2026-10-02 «у нас же есть
    API по постингу на сервере — используй его»). The HTTP route POST /api/ai/civitai/post needs the owner's admin
    session and answered 401 to the bot; the helper runs with CIVITAI_API_TOKEN from the unit's EnvironmentFile and
    calls ai_civitai_post directly, like the paced Sura poster does. The rating (PG … XXX) comes from Vision."""
    lines = [l.strip() for l in (parent["text"] or "").splitlines() if l.strip()]
    words = [w.strip("#,.;:·").lower() for w in (parent["project"] or "").split() if len(w.strip("#,.;:·")) > 2]
    job = {
        "media_url": f"{PUBLIC_BASE}/api/media/{parent['uid']}",
        "title": (lines[0] if lines else "")[:118],
        "description": chr(10).join(lines[1:])[:1500],
        "tags": (["autorig"] + words)[:4],
        "local": parent["media_path"],
        "name": parent["media_name"],
        "nsfw_level": "auto",
        "publish": True,
    }
    jobs = DATA_DIR / "civitai-jobs"
    jobs.mkdir(parents=True, exist_ok=True)
    job_path = jobs / f"{parent['uid']}-{int(time.time())}.json"
    job_path.write_text(json.dumps(job, ensure_ascii=False), encoding="utf-8")
    helper = Path(__file__).resolve().parent / "civitai_post.py"
    try:
        proc = subprocess.run([sys.executable, str(helper), str(job_path)], capture_output=True, text=True, timeout=1800)
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "civitai poster: timeout after 30 min"}
    result = None
    for line in reversed((proc.stdout or "").splitlines()):
        if line.startswith("RESULT "):
            try:
                result = json.loads(line[7:])
            except Exception:
                result = None
            break
    if result is None:
        tail = ((proc.stderr or "") + (proc.stdout or ""))[-600:]
        return {"ok": False, "error": f"civitai poster exit {proc.returncode}: {tail.strip()[-300:]}"}
    return result


def _publish_report(target: str, result: dict) -> str:
    if not result.get("ok"):
        return f"⛔ {PUBLISH_LABELS[target]}: {html.escape(str(result.get('error') or 'ошибка')[:300])}"
    if target == "red":
        line = (f"🔞 civitai: {html.escape(str(result.get('url') or '—'))} · уровень {html.escape(str(result.get('level') or '?'))}"
                f" по Vision, на сайте {html.escape(str(result.get('rating') or '?'))}")
        rg = result.get("redgifs")
        if isinstance(rg, dict):
            if rg.get("ok"):
                line += f"\n🎞 RedGifs: {html.escape(str(rg.get('url')))} · теги {html.escape(', '.join(rg.get('tags') or []))}"
            elif rg.get("needs_auth"):
                line += f"\n🎞 RedGifs: нет токена — откройте {PUBLIC_BASE}/api/redgifs/authorize (нужны ключи API в redgifs.env)"
            else:
                line += f"\n🎞 RedGifs: не выложено — {html.escape(str(rg.get('error') or '?')[:200])}"
        return line
    parts = []
    ratings = result.get("ratings") or {}
    names = {"track": "A · трекинг", "stack": "B · стек ДО/ПОСЛЕ", "fit": "C · вписать", "center": "D · центр"}
    for key, row in ratings.items():
        parts.append(f"{names.get(key, key)} — {row.get('score', 0):.0f}/10")
    winner = result.get("winner") or "?"
    line = f"📺 {PUBLISH_LABELS[target]}: кропы {'; '.join(parts)} → выбран {names.get(winner, winner)}."
    if result.get("youtube"):
        line += f"\nОпубликовано: {html.escape(result['youtube'].get('url', ''))}"
    elif result.get("upload_error"):
        line += f"\nБез загрузки: {html.escape(str(result['upload_error'])[:200])}"
    if result.get("music_error"):
        line += f"\nМузыка: {html.escape(str(result['music_error'])[:120])}"
    if result.get("sfw") is False:
        line += "\n⛔ NSFW — на YouTube не уходит, только .red"
    return line


CROP_NAMES = {"track": "трекинг", "stack": "стек", "stack_track": "стек+трекинг", "fit": "вписать", "center": "центр"}


def _review_path(parent_uid: str, target: str) -> Path:
    return SHORTS_JOBS / f"{parent_uid}-{target}.review.json"


def _review_save(review: dict) -> None:
    SHORTS_JOBS.mkdir(parents=True, exist_ok=True)
    _review_path(review["parent_uid"], review["target"]).write_text(json.dumps(review, ensure_ascii=False, indent=1),
                                                                     encoding="utf-8")


def _review_load(parent_uid: str, target: str) -> dict | None:
    path = _review_path(parent_uid, target)
    if not path.is_file():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        return None


def _run_cli(args: list[str], uid: str, target: str, kind: str) -> dict:
    """Blocking: any shorts-factory command; returns its RESULT line as a dict (log kept per message/target/kind)."""
    SHORTS_JOBS.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.setdefault("PATH", "/usr/local/bin:/usr/bin:/bin")
    proc = subprocess.run([SHORTS_PY, "-m", "shorts.cli", *args], cwd=SHORTS_PKG, capture_output=True, text=True,
                          timeout=3600, env=env)
    (SHORTS_JOBS / f"{uid}-{target}-{kind}.log").write_text((proc.stdout or "") + chr(10) + "--- stderr ---" + chr(10)
                                                           + (proc.stderr or ""), encoding="utf-8")
    for line in reversed((proc.stdout or "").splitlines()):
        if line.startswith("RESULT "):
            try:
                return json.loads(line[7:])
            except ValueError:
                break
    return {"ok": False, "error": f"shorts factory exited {proc.returncode}: {(proc.stderr or '')[-400:]}"}


def _review_markup(review: dict) -> str:
    """Decision buttons under the preview (owner: «варианты решений под валидацией»)."""
    pu, tg = review["parent_uid"], review["target"]
    result = review.get("result") or {}
    opts = review.get("options") or {}

    def cb(action: str) -> str:
        return f"rv:{pu}:{tg}:{action}"

    rows: list[list[dict]] = []
    if result.get("sfw", True):
        rows.append([{"text": f"✅ Опубликовать · {PUBLISH_LABELS[tg]}", "callback_data": cb("pub")},
                     {"text": "❌ Отмена", "callback_data": cb("cancel")}])
    else:
        rows.append([{"text": "⛔ NSFW — на YouTube нельзя", "callback_data": cb("nsfw")},
                     {"text": "❌ Отмена", "callback_data": cb("cancel")}])
    current = opts.get("variant") or result.get("winner")
    crops = []
    for name, row in (result.get("ratings") or {}).items():
        if name == current:
            continue
        score = row.get("score", 0) if isinstance(row, dict) else 0
        crops.append({"text": f"🎞 {CROP_NAMES.get(name, name)} {score:.0f}/10", "callback_data": cb(f"crop={name}")})
    if crops:
        rows.append(crops[:3])
    music_on = bool(opts.get("music", True))
    caps = opts.get("captions", "en")
    rows.append([{"text": "🔇 Без музыки" if music_on else "🔊 С музыкой", "callback_data": cb("music=off" if music_on else "music=on")},
                 {"text": "🇷🇺 Титры RU" if caps != "ru" else "🇬🇧 Титры EN", "callback_data": cb("cap=ru" if caps != "ru" else "cap=en")},
                 {"text": "🚫 Без титров" if caps != "none" else "🇬🇧 Титры EN", "callback_data": cb("cap=none" if caps != "none" else "cap=en")}])
    rows.append([{"text": "🕒 Лог разработки · 60 с", "callback_data": f"devlog:{pu}"}])
    return json.dumps({"inline_keyboard": rows}, ensure_ascii=False)


def _stamp_only(text: str) -> str:
    return json.dumps({"inline_keyboard": [[{"text": text[:60], "callback_data": "noop"}]]}, ensure_ascii=False)


def _preview_caption(review: dict) -> str:
    result = review.get("result") or {}
    opts = review.get("options") or {}
    parts = []
    for key, row in (result.get("ratings") or {}).items():
        score = row.get("score", 0) if isinstance(row, dict) else 0
        parts.append(f"{CROP_NAMES.get(key, key)} {score:.0f}")
    caps = {"en": "EN", "ru": "RU", "none": "без титров"}.get(opts.get("captions", "en"), "EN")
    lines = [f"👀 Превью вертикалки для {PUBLISH_LABELS[review['target']]} — кроп «{CROP_NAMES.get(opts.get('variant') or result.get('winner'), result.get('winner'))}»"
             + (f" (оценки Vision: {', '.join(parts)})" if parts else ""),
             f"Титры: {caps}. Музыка: {'есть' if opts.get('music', True) else 'нет'}. Длительность {result.get('duration', '?')} с."]
    if result.get("title_yt"):
        lines.append(f"Заголовок: {result['title_yt']}")
    if result.get("sfw") is False:
        lines.append("⛔ Vision: NUDE — на YouTube не уйдёт, только 🔞 .red.")
    elif result.get("sfw_answer") == "SWIMWEAR":
        lines.append("⚠️ Купальник/бельё в кадре — YouTube может ограничить по возрасту.")
    if result.get("music_error"):
        lines.append(f"Музыка: {str(result['music_error'])[:100]}")
    if result.get("recapture_required"):
        lines.append("Исходник уже обрезает объект — нужен новый ракурс.")
    lines.append("Кроп: запас вокруг объекта; безопасное вписывание при необходимости.")
    lines.append("Ничего не публикуется без ✅ ниже.")
    return html.escape(chr(10).join(lines))[:1000]


def _publish_worker(parent_uid: str, target: str, chat_id: int | None, message_id: int | None,
                    parent_concept: bool) -> None:
    """Stage 1 of a 📺 press: build the vertical WITHOUT uploading and show it with decision buttons; 🔞 .red
    posts at once (that is the owner's explicit choice of the NSFW side)."""
    key = f"{parent_uid}:{target}"
    conn = db()
    try:
        parent = conn.execute("SELECT * FROM messages WHERE uid=?", (parent_uid,)).fetchone()
    finally:
        conn.close()
    try:
        if parent is None:
            result = {"ok": False, "error": "message vanished"}
        elif target == "red":
            result = _post_to_civitai(parent)
            if result.get("ok") and result.get("is_video"):
                result["redgifs"] = _mirror_to_redgifs(parent)       # owner 2026-10-02: every .red clip also to RedGifs
        else:
            spec = _publish_job_spec(parent, target)
            spec["upload"] = False
            result = _run_shorts_job(spec)
    except Exception as exc:  # noqa: BLE001
        result = {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:300]}
    if target == "red" and _pq_fresh() is not None:  # post_queue: ledger (idempotent by uid), 429 -> back into the queue
        try:
            back = _pq.record_result(parent_uid, result)
            if back.get("queued"):
                result["error"] = (f"{result.get('error')} → файл в очереди отложенного сабмита №{back['queued']}, "
                                   f"выйдет ~{_pq.hhmm(back['eta'])}")
        except Exception as exc:  # noqa: BLE001
            print(f"[devbot] post_queue record failed: {exc!r}", flush=True)
    if target == "red" and result.get("ok") and result.get("url"):
        RED_DONE[parent_uid] = str(result["url"])  # the stamp below already shows «✅ .red» → the post
    _publish_running.discard(key)
    _publish_marker(parent_uid, target).unlink(missing_ok=True)   # it has a result: nothing to resume
    stamp = time.strftime("%H:%M", time.localtime())
    review = None
    if target != "red" and result.get("ok") and result.get("video"):
        review = {"parent_uid": parent_uid, "target": target, "chat_id": chat_id, "message_id": message_id,
                  "project": parent["project"] if parent else "", "work": str(Path(result["video"]).parent),
                  "result": result, "created": time.time(),
                  "options": {"variant": result.get("winner"), "music": bool(result.get("music")), "captions": "en"}}
        _review_save(review)
        report = _preview_caption(review)
        done = f"👀 На валидации · {PUBLISH_LABELS[target]} · {stamp}"
    else:
        report = _publish_report(target, result)
        done = ("📺 Опубликовано" if result.get("ok") and target == "red" else "⚠️ Не опубликовано") + f" · {PUBLISH_LABELS[target]} · {stamp}"
    video = result.get("video") if review else None

    async def _notify() -> None:
        if video and Path(video).exists():
            with open(video, "rb") as fh:
                sent = await tg_call("sendVideo", data={"chat_id": chat_id, "reply_to_message_id": message_id,
                                                        "caption": report[:1000], "parse_mode": "HTML",
                                                        "supports_streaming": "true",
                                                        "reply_markup": _review_markup(review)},
                                     files={"video": (Path(video).name, fh, "video/mp4")}, timeout=600.0)
            try:
                review["preview_message_id"] = ((sent.get("result") if isinstance(sent, dict) and "result" in sent else sent) or {}).get("message_id")
                _review_save(review)
            except Exception:  # noqa: BLE001
                pass
        else:
            await tg_call("sendMessage", data={"chat_id": chat_id, "reply_to_message_id": message_id,
                                                "text": report[:3900], "parse_mode": "HTML",
                                                "disable_web_page_preview": "false"})
        try:
            await tg_call("editMessageReplyMarkup", data={
                "chat_id": chat_id, "message_id": message_id,
                "reply_markup": stamp_markup(done, parent_uid, parent_concept, True, keep=True)})
        except HTTPException:
            pass

    try:
        asyncio.run(_notify())
    except Exception as exc:  # noqa: BLE001
        print(f"[devbot] publish notify failed: {exc!r}", flush=True)
    conn = db()
    try:
        insert_message(conn, direction="in", author_kind="agent", agent="Publisher", project=parent["project"] if parent else "",
                       kind="publish", text=f"{PUBLISH_LABELS[target]}: {json.dumps(result, ensure_ascii=False)[:1500]}",
                       tg_chat_id=chat_id, tg_message_id=message_id, reply_to_uid=parent_uid, scope="direct")
    except Exception as exc:  # noqa: BLE001
        print(f"[devbot] publish record failed: {exc!r}", flush=True)
    finally:
        conn.close()


def _review_worker(review: dict, action: str, chat_id: int | None, preview_message_id: int | None) -> None:
    """Stage 2: a decision button under the preview — upload, or rebuild with another crop / music / captions."""
    pu, tg = review["parent_uid"], review["target"]
    key = f"review:{pu}:{tg}"
    work = Path(review["work"])
    stamp = time.strftime("%H:%M", time.localtime())
    text, new_video, published = "", None, False
    try:
        if action == "pub":
            state = json.loads((work / "state.json").read_text(encoding="utf-8"))
            description = state.get("caption_en") or state.get("caption_ru") or review.get("project") or ""
            desc_file = work / "description.txt"
            desc_file.write_text(description, encoding="utf-8")
            args = ["upload", "--channel", tg, "--video", str(work / "short.mp4"),
                    "--title", state.get("title_yt") or (review.get("project") or "Short") + " #Shorts",
                    "--description-file", str(desc_file), "--thumb", str(work / "thumb.png")]
            meta_path = MEDIA_DIR / f"{pu}.meta.json"
            if meta_path.is_file():
                args += ["--meta", str(meta_path)]
            result = _run_cli(args, pu, tg, "upload")
            if result.get("ok") and (result.get("youtube") or {}).get("url"):
                published = True
                text = f"📺 Опубликовано на {PUBLISH_LABELS[tg]}: {html.escape(result['youtube']['url'])}"
            else:
                text = f"⚠️ Не опубликовано: {html.escape(str(result.get('error') or result.get('upload_error') or '?')[:300])}"
        else:
            opts = review.setdefault("options", {})
            if action.startswith("crop="):
                opts["variant"] = action[5:]
                args = ["assemble", "--work", str(work), "--variant", opts["variant"]]
            elif action.startswith("music="):
                opts["music"] = action[6:] == "on"
                args = ["assemble", "--work", str(work), "--music", action[6:]]
            elif action.startswith("cap="):
                opts["captions"] = action[4:]
                args = ["assemble", "--work", str(work), "--captions", action[4:]]
            else:
                raise ValueError(f"unknown action {action}")
            result = _run_cli(args, pu, tg, "assemble")
            if result.get("ok"):
                review["result"].update({"video": result["video"], "thumb": result.get("thumb"), "winner": result.get("winner")})
                _review_save(review)
                new_video = result["video"]
                text = _preview_caption(review)
            else:
                text = f"⚠️ Пересборка не удалась: {html.escape(str(result.get('error') or '?')[:300])}"
    except Exception as exc:  # noqa: BLE001
        text = f"⚠️ {html.escape(f'{type(exc).__name__}: {exc}'[:300])}"

    async def _notify() -> None:
        if new_video and Path(new_video).exists():
            with open(new_video, "rb") as fh:
                sent = await tg_call("sendVideo", data={"chat_id": chat_id, "reply_to_message_id": review.get("message_id"),
                                                        "caption": text[:1000], "parse_mode": "HTML", "supports_streaming": "true",
                                                        "reply_markup": _review_markup(review)},
                                     files={"video": (Path(new_video).name, fh, "video/mp4")}, timeout=600.0)
            try:
                review["preview_message_id"] = ((sent.get("result") if isinstance(sent, dict) and "result" in sent else sent) or {}).get("message_id")
                _review_save(review)
            except Exception:  # noqa: BLE001
                pass
            if preview_message_id:
                try:
                    await tg_call("editMessageReplyMarkup", data={"chat_id": chat_id, "message_id": preview_message_id,
                                                                  "reply_markup": _stamp_only(f"↻ пересобрано · {stamp}")})
                except HTTPException:
                    pass
        else:
            await tg_call("sendMessage", data={"chat_id": chat_id, "reply_to_message_id": preview_message_id or review.get("message_id"),
                                                "text": text[:3900], "parse_mode": "HTML", "disable_web_page_preview": "false"})
            if published:
                for mid, markup in ((preview_message_id, _stamp_only(f"📺 Опубликовано · {stamp}")),
                                    (review.get("message_id"), stamp_markup(f"📺 Опубликовано · {PUBLISH_LABELS[tg]} · {stamp}", pu, False, True, keep=True))):
                    if mid:
                        try:
                            await tg_call("editMessageReplyMarkup", data={"chat_id": chat_id, "message_id": mid, "reply_markup": markup})
                        except HTTPException:
                            pass

    try:
        asyncio.run(_notify())
    except Exception as exc:  # noqa: BLE001
        print(f"[devbot] review notify failed: {exc!r}", flush=True)
    _publish_running.discard(key)
    conn = db()
    try:
        insert_message(conn, direction="in", author_kind="agent", agent="Publisher", project=review.get("project") or "",
                       kind="publish", text=f"{PUBLISH_LABELS[tg]} · {action}: {text[:900]}", tg_chat_id=chat_id,
                       tg_message_id=preview_message_id, reply_to_uid=pu, scope="direct")
    except Exception as exc:  # noqa: BLE001
        print(f"[devbot] review record failed: {exc!r}", flush=True)
    finally:
        conn.close()


async def _handle_review(cq: dict, parent_uid: str, target: str, action: str) -> None:
    msg = cq.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    preview_message_id = msg.get("message_id")
    review = _review_load(parent_uid, target)
    if review is None:
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": "Превью не найдено — нажмите 📺 ещё раз."})
        return
    stamp = time.strftime("%H:%M", time.localtime())
    if action == "cancel":
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": "Отменено."})
        try:
            await tg_call("editMessageReplyMarkup", data={"chat_id": chat_id, "message_id": preview_message_id,
                                                          "reply_markup": _stamp_only(f"❌ Отменено · {stamp}")})
        except HTTPException:
            pass
        return
    if action == "nsfw":
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": "NSFW на YouTube не уходит — только 🔞 .red."})
        return
    key = f"review:{parent_uid}:{target}"
    if key in _publish_running:
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": "Уже в работе ⏳"})
        return
    _publish_running.add(key)
    await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"],
                                               "text": "⏫ Публикую…" if action == "pub" else "🔁 Пересобираю, превью придёт сюда…"})
    threading.Thread(target=_review_worker, args=(review, action, chat_id, preview_message_id), daemon=True,
                     name=f"review-{key}").start()


async def _handle_publish(cq: dict, target_uid: str, target: str) -> None:
    msg = cq.get("message") or {}
    chat_id = (msg.get("chat") or {}).get("id")
    message_id = msg.get("message_id")
    conn = db()
    try:
        parent = conn.execute("SELECT * FROM messages WHERE uid=?", (target_uid,)).fetchone()
    finally:
        conn.close()
    if parent is None or not parent["media_path"]:
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": "Нет медиа для публикации."})
        return
    if (parent["keyboard"] or "") == "buttons":
        remember_buttons(target_uid, markup=msg.get("reply_markup") or {})
    done = posted_url(target_uid) if target == "red" else ""
    refusal = ("Здесь публикация только на .red." if target not in PUBLISH_TARGETS else
               f"Уже на civitai.red: {done}" if done else
               "Автопост заливает это прямо сейчас — ссылка придёт сюда." if target == "red" and
               autopost_posting(target_uid) else
               "Это не рендер фермы (нет её адреса у файла): на .red уходят только рендеры фермы."
               if NSFW_BOT and target == "red" and not (farm_source_of(parent) or adopt_local_source(parent)) else "")
    if refusal:
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": refusal, "show_alert": "true"})
        return
    if NSFW_BOT and target == "red":
        await asyncio.to_thread(red_press_is_five, parent)
    if target == "red" and _pq_fresh() is not None and f"{target_uid}:red" not in _publish_running:
        try:                                   # post_queue: «если текущий рейтлимит не позволяет — в очередь»
            gq = await asyncio.to_thread(_pq.gate, target_uid, "owner")
        except Exception as exc:  # noqa: BLE001
            gq = {"action": "error"}
            print(f"[devbot] post_queue gate failed: {exc!r}", flush=True)
        if gq.get("action") == "posted" and gq.get("url"):
            await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"],
                                                       "text": f"Уже на civitai.red: {gq['url']}", "show_alert": "true"})
            return
        if gq.get("action") == "queued":
            await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": _pq.queued_text(gq)})
            try:
                await tg_call("editMessageReplyMarkup", data={
                    "chat_id": chat_id, "message_id": message_id,
                    "reply_markup": stamp_markup(f"🕒 .red очередь №{gq['pos']} · ~{_pq.hhmm(gq['eta'])}", target_uid,
                                                 row_concept_capable(parent), True, keep=True)})
            except HTTPException:
                pass
            return
    mime = (parent["media_mime"] or "").lower()
    is_video = parent["kind"] in ("video", "animation", "video_note") or mime.startswith("video/")
    if target in ("u3d", "sfw") and not is_video:
        await tg_call("answerCallbackQuery", data={
            "callback_query_id": cq["id"], "text": "YouTube Shorts: пока только видео. Картинки — на .red."})
        return
    key = f"{target_uid}:{target}"
    if key in _publish_running:
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": "Уже в работе ⏳"})
        return
    _publish_running.add(key)
    await tg_call("answerCallbackQuery", data={
        "callback_query_id": cq["id"],
        "text": ("🔞 Публикую на civitai.red…" if target == "red"
                 else f"⏳ Делаю вертикальный шортс для {PUBLISH_LABELS[target]}: кропы, оценка Vision, музыка, загрузка. "
                      "Ответ придёт сюда.")})
    stamp = time.strftime("%H:%M", time.localtime())
    try:
        await tg_call("editMessageReplyMarkup", data={
            "chat_id": chat_id, "message_id": message_id,
            "reply_markup": stamp_markup(f"⏳ {PUBLISH_LABELS[target]} · {stamp}", target_uid,
                                         row_concept_capable(parent), True, keep=True)})
    except HTTPException:
        pass
    try:                                       # a restart in between resumes this press (_resume_publish_jobs)
        marker = _publish_marker(target_uid, target)
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(json.dumps({"parent_uid": target_uid, "target": target, "chat_id": chat_id,
                                      "message_id": message_id, "concept": row_concept_capable(parent),
                                      "ts": time.time()}), encoding="utf-8")
    except Exception as exc:  # noqa: BLE001
        print(f"[devbot] publish marker not written: {exc!r}", flush=True)
    threading.Thread(target=_publish_worker, args=(target_uid, target, chat_id, message_id, row_concept_capable(parent)),
                     daemon=True, name=f"publish-{key}").start()


@app.post("/dev/api/meta/{uid}")
async def api_meta_put(uid: str, request: Request) -> JSONResponse:
    """Generation metadata (the shorts factory's meta.json) kept next to the media of message `uid`; the YouTube
    upload and the 🔞 .red helper read it (owner 2026-10-02: every model must be listed when submitting)."""
    safe = Path(uid).name
    body = await request.json()
    MEDIA_DIR.mkdir(parents=True, exist_ok=True)
    path = MEDIA_DIR / f"{safe}.meta.json"
    path.write_text(json.dumps(body, ensure_ascii=False, indent=1), encoding="utf-8")
    return JSONResponse({"ok": True, "uid": safe, "path": str(path)})


@app.get("/dev/api/meta/{uid}")
async def api_meta_get(uid: str) -> JSONResponse:
    path = MEDIA_DIR / f"{Path(uid).name}.meta.json"
    if not path.is_file():
        raise HTTPException(404, "no meta for this message")
    return JSONResponse(json.loads(path.read_text(encoding="utf-8")))


@app.post("/dev/api/review/{uid}/{target}/{action}")
async def api_review(uid: str, target: str, action: str) -> JSONResponse:
    """Same as a decision button under the preview of message `uid` (pub | cancel | crop=<v> | music=on|off |
    cap=en|ru|none)."""
    review = _review_load(uid, target)
    if review is None:
        raise HTTPException(404, "no preview for this message/target")
    key = f"review:{uid}:{target}"
    if key in _publish_running:
        return JSONResponse({"ok": True, "running": True, "key": key})
    _publish_running.add(key)
    threading.Thread(target=_review_worker, args=(review, action, review.get("chat_id"), review.get("preview_message_id")),
                     daemon=True, name=f"review-{key}").start()
    return JSONResponse({"ok": True, "running": True, "key": key, "action": action})


def _mirror_to_redgifs(parent: sqlite3.Row) -> dict:
    """Blocking: redgifs_post.py with the bot's media (the parked 1080p master when there is one)."""
    try:
        media = MEDIA_DIR / f"{parent['uid']}.master.mp4"
        if not media.is_file():
            media = MEDIA_DIR / str(parent["media_path"] or "")
        if not media.is_file():
            return {"ok": False, "error": "no media file"}
        lines = [l.strip() for l in (parent["text"] or "").splitlines() if l.strip()]
        meta = MEDIA_DIR / f"{parent['uid']}.meta.json"
        job = {"file": str(media), "title": (lines[0] if lines else "")[:120], "caption": chr(10).join(lines[1:])[:1500],
               "meta": str(meta) if meta.is_file() else "", "keep_audio": True}
        jobs = DATA_DIR / "redgifs-jobs"
        jobs.mkdir(parents=True, exist_ok=True)
        job_path = jobs / f"{parent['uid']}-{int(time.time())}.json"
        job_path.write_text(json.dumps(job, ensure_ascii=False), encoding="utf-8")
        helper = Path(__file__).resolve().parent / "redgifs_post.py"
        proc = subprocess.run([sys.executable, str(helper), str(job_path)], capture_output=True, text=True, timeout=2400)
        for line in reversed((proc.stdout or "").splitlines()):
            if line.startswith("RESULT "):
                try:
                    return json.loads(line[7:])
                except Exception:
                    break
        return {"ok": False, "error": f"redgifs helper exit {proc.returncode}: {((proc.stderr or '') + (proc.stdout or ''))[-300:].strip()}"}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:300]}


REDGIFS_TOKEN = Path(os.environ.get("REDGIFS_TOKEN_FILE", "/srv/autorig/secrets/redgifs/token.json"))


@app.get("/dev/api/redgifs/authorize")
async def redgifs_authorize() -> RedirectResponse:
    """Sends the owner to RedGifs' consent form; the callback below stores the user token."""
    cid = os.environ.get("REDGIFS_CLIENT_ID", "")
    if not cid:
        raise HTTPException(503, "RedGifs client id is not configured (secrets/redgifs.env)")
    from urllib.parse import urlencode
    query = urlencode({"response_type": "code", "client_id": cid, "state": "devbot", "scope": "read upload",
                       "redirect_uri": f"{PUBLIC_BASE}/api/redgifs/callback"})
    return RedirectResponse(f"https://www.redgifs.com/authorize?{query}")


@app.get("/dev/api/redgifs/callback")
async def redgifs_callback(code: str = "", state: str = "", error: str = "") -> PlainTextResponse:
    if error or not code:
        return PlainTextResponse(f"RedGifs authorization failed: {error or 'no code'}", status_code=400)
    cid, secret = os.environ.get("REDGIFS_CLIENT_ID", ""), os.environ.get("REDGIFS_CLIENT_SECRET", "")
    if not (cid and secret):
        return PlainTextResponse("RedGifs client credentials are not configured", status_code=503)
    import httpx
    async with httpx.AsyncClient(timeout=60) as client:
        r = await client.post("https://api.redgifs.com/v2/oauth/token", data={
            "grant_type": "authorization_code", "code": code, "redirect_uri": f"{PUBLIC_BASE}/api/redgifs/callback",
            "client_id": cid, "client_secret": secret})
    if r.status_code != 200:
        return PlainTextResponse(f"token exchange failed: {r.status_code} {r.text[:200]}", status_code=502)
    tok = r.json()
    tok["saved_at"] = time.time()
    REDGIFS_TOKEN.parent.mkdir(parents=True, exist_ok=True)
    REDGIFS_TOKEN.write_text(json.dumps(tok), encoding="utf-8")
    try:
        os.chmod(REDGIFS_TOKEN, 0o600)
    except Exception:  # noqa: BLE001
        pass
    return PlainTextResponse("RedGifs authorized: the DEV bot now mirrors every 🔞 .red clip to RedGifs. You can close this tab.")


@app.post("/dev/api/publish/{uid}/{target}")
async def api_publish(uid: str, target: str, request: Request, via: str = "") -> JSONResponse:
    """Same as pressing the publish button under message `uid` (u3d | sfw | red); the result is posted in the
    message's thread. Returns at once. A .red over the rate is queued (post_queue): {"ok", "queued", "position",
    "eta"}; via=queue (local callers only) is the queue's own call."""
    if target not in PUBLISH_TARGETS:
        raise HTTPException(400, f"target must be one of {sorted(PUBLISH_TARGETS)}")
    conn = db()
    try:
        parent = conn.execute("SELECT * FROM messages WHERE uid=?", (uid,)).fetchone()
    finally:
        conn.close()
    if parent is None or not parent["media_path"]:
        raise HTTPException(404, "no such media message")
    local = not (request.headers.get("x-forwarded-for") or request.headers.get("x-real-ip"))
    if target == "red" and _pq_fresh() is not None and f"{uid}:red" not in _publish_running and not (via == "queue" and local):
        try:                                   # post_queue: the same gate as his press
            gq = await asyncio.to_thread(_pq.gate, uid, "api")
        except Exception as exc:  # noqa: BLE001
            gq = {"action": "error"}
            print(f"[devbot] post_queue gate failed: {exc!r}", flush=True)
        if gq.get("action") == "posted":
            return JSONResponse({"ok": True, "posted": True, "url": gq.get("url")})
        if gq.get("action") == "queued":
            try:
                await tg_call("editMessageReplyMarkup", data={
                    "chat_id": parent["tg_chat_id"], "message_id": parent["tg_message_id"],
                    "reply_markup": stamp_markup(f"🕒 .red очередь №{gq['pos']} · ~{_pq.hhmm(gq['eta'])}", uid,
                                                 row_concept_capable(parent), True, keep=True)})
            except Exception:  # noqa: BLE001
                pass
            return JSONResponse({"ok": True, "queued": True, "position": gq["pos"], "eta": gq["eta"],
                                 "text": _pq.queued_text(gq)})
    key = f"{uid}:{target}"
    if key in _publish_running:
        return JSONResponse({"ok": True, "running": True, "key": key})
    _publish_running.add(key)
    threading.Thread(target=_publish_worker, args=(uid, target, parent["tg_chat_id"], parent["tg_message_id"],
                                                   row_concept_capable(parent)), daemon=True, name=f"publish-{key}").start()
    return JSONResponse({"ok": True, "running": True, "key": key, "label": PUBLISH_LABELS[target]})


# --------------------------------------------------------------------------
# telegram webhook
# --------------------------------------------------------------------------

@app.post("/dev/tg/webhook/{secret}")
async def webhook(secret: str, request: Request) -> PlainTextResponse:
    if not WEBHOOK_SECRET or not secrets.compare_digest(secret, WEBHOOK_SECRET):
        raise HTTPException(404, "not found")
    header = request.headers.get("x-telegram-bot-api-secret-token", "")
    if WEBHOOK_SECRET and not secrets.compare_digest(header, WEBHOOK_SECRET):
        raise HTTPException(403, "bad secret token")
    update = await request.json()

    conn = db()
    try:
        update_id = update.get("update_id")
        if update_id is not None:
            try:
                conn.execute("INSERT INTO seen_updates(update_id, ts) VALUES(?,?)",
                             (update_id, time.time()))
                conn.commit()
            except sqlite3.IntegrityError:
                return PlainTextResponse("duplicate")
    finally:
        conn.close()

    try:
        if "callback_query" in update:
            await _handle_callback(update["callback_query"])
        elif "message" in update:
            await _handle_message(update["message"])
        elif "edited_message" in update:
            await _handle_message(update["edited_message"])
    except Exception as exc:  # noqa: BLE001 - never make Telegram retry forever
        print(f"[devbot] webhook error: {exc!r}", flush=True)
    return PlainTextResponse("ok")


async def _handle_callback(cq: dict) -> None:
    data = cq.get("data") or ""
    journal = re.fullmatch(r"devlog:([0-9a-f]{6,32})", data)
    if journal:
        await _devlog.button(cq, journal.group(1))
        return
    if data == "noop":
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"]})
        return
    review = re.fullmatch("rv:([0-9a-f]{6,32}):(u3d|sfw):([a-z]+(?:=[a-z0-9_]+)?)", data)
    if review:
        await _handle_review(cq, review.group(1), review.group(2), review.group(3))
        return
    publish = re.fullmatch(r"p:([0-9a-f]{6,32}):(u3d|sfw|red)", data)
    if publish:
        await _handle_publish(cq, publish.group(1), publish.group(2))
        return
    concept = re.fullmatch(r"k:([0-9a-f]{6,32}):([135])", data)
    if concept:
        await _handle_concept_button(cq, concept.group(1), int(concept.group(2)))
        return
    period = re.fullmatch(r"w:([0-9a-f]{6,32}):(day|week|month|year)", data)
    if period:
        user = cq.get("from") or {}
        conn = db()
        try:
            parent = conn.execute("SELECT * FROM messages WHERE uid=?", (period.group(1),)).fetchone()
            insert_message(conn, direction="in", author_kind="user", agent=parent["agent"] if parent else None,
                           project=parent["project"] if parent else None,
                           user_name=user.get("first_name") or "user", user_id=user.get("id"),
                           kind="pick_period", text=period.group(2), reply_to_uid=period.group(1), scope="direct")
            conn.commit()
        finally:
            conn.close()
        names = {"day": "день", "week": "неделю", "month": "месяц", "year": "год"}
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"],
                                                   "text": f"Новые 10 кадров из топа за {names[period.group(2)]}…"})
        return
    pick = re.fullmatch(r"q:([0-9a-f]{6,32}):(\d{1,2})", data)
    if pick:
        user = cq.get("from") or {}
        conn = db()
        try:
            parent = conn.execute("SELECT * FROM messages WHERE uid=?", (pick.group(1),)).fetchone()
            insert_message(conn, direction="in", author_kind="user", agent=parent["agent"] if parent else None,
                           project=parent["project"] if parent else None,
                           user_name=user.get("first_name") or "user", user_id=user.get("id"),
                           kind="pick", text=pick.group(2), reply_to_uid=pick.group(1), scope="direct")
            conn.commit()
        finally:
            conn.close()
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": f"Выбран кадр {pick.group(2)}"})
        msg = cq.get("message") or {}
        try:
            await tg_call("editMessageReplyMarkup", data={
                "chat_id": (msg.get("chat") or {}).get("id"), "message_id": msg.get("message_id"),
                "reply_markup": json.dumps({"inline_keyboard": [[{"text": f"✅ выбран кадр {pick.group(2)}",
                                                                   "callback_data": "noop"}]]})})
        except HTTPException:
            pass
        return
    director = re.fullmatch(r"d:([0-9a-f]{6,32}):(cam|act|go|back):([a-z-]+)", data)
    if director:
        uid, what, key = director.groups()
        user = cq.get("from") or {}
        msg = cq.get("message") or {}
        conn = db()
        try:
            parent = conn.execute("SELECT * FROM messages WHERE uid=?", (uid,)).fetchone()
            pick = director_choice(uid)
            if what == "cam":
                if pick.get(what) == key:          # a second press unticks
                    key = ""
                kind, text = "dir_sel", f"{what}:{key}"
            elif what == "act":
                # owner 2026-10-07: the action press is the step - with the camera picked before it
                kind, text = "dir_go", f"{pick.get('cam', '')}|{key}"
                last = conn.execute("SELECT ts, text FROM messages WHERE kind='dir_go' AND reply_to_uid=? "
                                    "ORDER BY ts DESC LIMIT 1", (uid,)).fetchone()
                if last and last["text"] == text and time.time() - float(last["ts"] or 0) < 90:
                    kind = ""                      # the same step pressed twice: started already
                else:
                    insert_message(conn, direction="in", author_kind="user", agent=parent["agent"] if parent else None,
                                   project=parent["project"] if parent else None,
                                   user_name=user.get("first_name") or "user", user_id=user.get("id"),
                                   kind="dir_sel", text=f"act:{key}", reply_to_uid=uid, scope="direct")
            elif what == "go":
                kind, text = "dir_go", f"{pick.get('cam', '')}|{pick.get('act', '')}"
            else:
                kind, text = "dir_back", "back"
            if kind:
                insert_message(conn, direction="in", author_kind="user", agent=parent["agent"] if parent else None,
                               project=parent["project"] if parent else None,
                               user_name=user.get("first_name") or "user", user_id=user.get("id"),
                               kind=kind, text=text, reply_to_uid=uid, scope="direct")
            conn.commit()
        finally:
            conn.close()
        note = ("Этот шаг уже запущен" if what == "act" and not kind else
                {"go": "▶ Шаг: 2 ролика по сюжету", "act": "▶ Запускаю: 2 ролика по сюжету с выбранной камерой",
                 "back": "↩ Откат: этот шаг уберу из чата"}.get(what, "Камера выбрана"))
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"], "text": note})
        if what in ("cam", "act"):
            try:
                await tg_call("editMessageReplyMarkup", data={
                    "chat_id": (msg.get("chat") or {}).get("id"), "message_id": msg.get("message_id"),
                    "reply_markup": stamp_markup("🎬 Пульт: камера — выбор, действие — сразу 2 ролика по сюжету", uid,
                                                 row_concept_capable(parent) if parent else False, True)})
            except HTTPException:
                pass
        return
    extend_req = re.fullmatch(r"x:([0-9a-f]{6,32})", data)
    if extend_req:
        user = cq.get("from") or {}
        conn = db()
        try:
            parent = conn.execute("SELECT * FROM messages WHERE uid=?", (extend_req.group(1),)).fetchone()
            insert_message(conn, direction="in", author_kind="user", agent=parent["agent"] if parent else None,
                           project=parent["project"] if parent else None,
                           user_name=user.get("first_name") or "user", user_id=user.get("id"),
                           kind="extend_req", text="extend", reply_to_uid=extend_req.group(1), scope="direct")
        finally:
            conn.close()
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"],
                                                   "text": "⏩ Продолжения ставлю в очередь"})
        return
    session_end = re.fullmatch(r"e:([0-9a-f]{6,32})", data)
    if session_end:
        user = cq.get("from") or {}
        conn = db()
        try:
            parent = conn.execute("SELECT * FROM messages WHERE uid=?", (session_end.group(1),)).fetchone()
            insert_message(conn, direction="in", author_kind="user", agent=parent["agent"] if parent else None,
                           project=parent["project"] if parent else None,
                           user_name=user.get("first_name") or "user", user_id=user.get("id"),
                           kind="session_end", text="end", reply_to_uid=session_end.group(1), scope="direct")
        finally:
            conn.close()
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"],
                                                   "text": "Сессия закончена: дальнейшие задачи остановлены"})
        return
    rating = re.fullmatch(r"r:([0-9a-f]{6,32}):(\d{1,2})", data)
    if rating:
        await _handle_rating(cq, rating.group(1), int(rating.group(2)))
        return
    button = re.fullmatch(r"b:([0-9a-f]{6,32}):([a-z0-9_]{1,40})", data)
    if button:
        await _handle_button(cq, button.group(1), button.group(2))
        return
    choice = re.fullmatch(r"c:([0-9a-f]{6,32}):(pick|rework|reject)", data)
    if choice:
        await _handle_choice(cq, choice.group(1), choice.group(2))
        return
    match = re.fullmatch(r"v:([0-9a-f]{6,32}):(improve|accept|reframe|rescene|extend)", data)
    msg = cq.get("message") or {}
    if not match:
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"]})
        return
    target_uid, verdict = match.group(1), match.group(2)
    user = cq.get("from") or {}
    user_name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])) \
        or user.get("username") or "user"

    conn = db()
    try:
        parent = conn.execute("SELECT * FROM messages WHERE uid=?", (target_uid,)).fetchone()
        if parent is None:
            await tg_call("answerCallbackQuery", data={
                "callback_query_id": cq["id"], "text": "Сообщение не найдено в базе."})
            return
        if verdict != "extend":     # ⏩ is an action: the clip keeps its own verdict
            conn.execute("UPDATE messages SET verdict=?, verdict_ts=? WHERE uid=?",
                         (verdict, time.time(), target_uid))
        extended = verdict == "extend" or conn.execute(
            "SELECT 1 FROM messages WHERE reply_to_uid=? AND kind='verdict' AND text=?",
            (target_uid, VERDICT_LABELS["extend"])).fetchone() is not None
        label = VERDICT_LABELS.get(verdict, "Улучшить 🔁")
        uid = insert_message(
            conn, direction="in", author_kind="user", agent=parent["agent"],
            project=parent["project"], user_name=user_name, user_id=user.get("id"),
            kind="verdict", text=label,
            tg_chat_id=(msg.get("chat") or {}).get("id"),
            tg_message_id=msg.get("message_id"), reply_to_uid=target_uid, scope="direct",
            concept_job=parent["concept_job"],
        )
        improve_job = None
        if parent["agent"] == CONCEPTER:
            # A verdict on a concept: the agent whose media it came from learns it, and
            # "Улучшить" is carried out right here (Qwen-Image-Edit on that concept).
            root = _job_root(conn, parent["concept_job"])
            if root:
                push_inbox(conn, [root], uid, "direct")
            if verdict == "improve":
                improve_job = _create_edit_job(conn, parent, "improve", "", user_name)
        elif parent["agent"]:
            push_inbox(conn, [parent["agent"]], uid, "direct")
    finally:
        conn.close()

    await tg_call("answerCallbackQuery", data={
        "callback_query_id": cq["id"],
        "text": "Принято ✅" if verdict == "accept"
        else VERDICT_ANSWERS[verdict] if verdict in VERDICT_ANSWERS
        else "🎨 Улучшаю концепт (Qwen-Image 2.1 turbo), ответ придёт сюда" if improve_job
        else "Отправлено на улучшение 🔁",
    })
    if improve_job:
        start_concept_job(improve_job)
    stamp = time.strftime("%H:%M", time.localtime())
    try:
        await tg_call("editMessageReplyMarkup", data={
            "chat_id": (msg.get("chat") or {}).get("id"),
            "message_id": msg.get("message_id"),
            "reply_markup": verdict_markup(parent, target_uid, verdict, stamp, extended),
        })
    except HTTPException:
        pass


async def _handle_rating(cq: dict, target_uid: str, score: int) -> None:
    """A 0..10 score pressed under a rating-keyboard message. Recorded like a
    verdict and pushed into the sending agent's inbox as kind="rating" so the
    agent can scale its retry: the lower the score, the harder the mutation."""
    msg = cq.get("message") or {}
    if score > 10:
        await tg_call("answerCallbackQuery", data={"callback_query_id": cq["id"]})
        return
    user = cq.get("from") or {}
    user_name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])) \
        or user.get("username") or "user"

    conn = db()
    try:
        parent = conn.execute("SELECT * FROM messages WHERE uid=?", (target_uid,)).fetchone()
        if parent is None:
            await tg_call("answerCallbackQuery", data={
                "callback_query_id": cq["id"], "text": "Сообщение не найдено в базе."})
            return
        conn.execute("UPDATE messages SET verdict=?, verdict_ts=? WHERE uid=?",
                     (f"rating:{score}", time.time(), target_uid))
        uid = insert_message(
            conn, direction="in", author_kind="user", agent=parent["agent"],
            project=parent["project"], user_name=user_name, user_id=user.get("id"),
            kind="rating", text=str(score),
            tg_chat_id=(msg.get("chat") or {}).get("id"),
            tg_message_id=msg.get("message_id"), reply_to_uid=target_uid, scope="direct",
        )
        if parent["agent"]:
            push_inbox(conn, [parent["agent"]], uid, "direct")
    finally:
        conn.close()

    await tg_call("answerCallbackQuery", data={
        "callback_query_id": cq["id"], "text": f"Оценка {score}/{5 if (parent['keyboard'] or '') == 'score5' else 10} записана"})
    stamp = time.strftime("%H:%M", time.localtime())
    try:
        await tg_call("editMessageReplyMarkup", data={
            "chat_id": (msg.get("chat") or {}).get("id"),
            "message_id": msg.get("message_id"),
            "reply_markup": (_markup([[{"text": f"⭐ {score}/5 · {stamp}", "callback_data": "noop"}],
                                      *(extend_req_row(target_uid) if (parent["kind"] or "") == "video" else []),
                                      session_end_row(target_uid)], target_uid, row_concept_capable(parent),
                                     row_publish_capable(parent))
                             if (parent['keyboard'] or '') == 'score5' else
                             stamp_markup(f"⭐ {score}/10 · {stamp}", target_uid, row_concept_capable(parent),
                                          row_publish_capable(parent))),
        })
    except HTTPException:
        pass


async def _handle_choice(cq: dict, target_uid: str, choice: str) -> None:
    """A pick/rework/reject button pressed under one variant of a set. Recorded
    like a verdict and pushed into the sending agent's inbox as kind="choice" so
    the wave runner learns which variant won without parsing chat text."""
    msg = cq.get("message") or {}
    user = cq.get("from") or {}
    user_name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])) \
        or user.get("username") or "user"

    conn = db()
    try:
        parent = conn.execute("SELECT * FROM messages WHERE uid=?", (target_uid,)).fetchone()
        if parent is None:
            await tg_call("answerCallbackQuery", data={
                "callback_query_id": cq["id"], "text": "Сообщение не найдено в базе."})
            return
        conn.execute("UPDATE messages SET verdict=?, verdict_ts=? WHERE uid=?",
                     (f"choice:{choice}", time.time(), target_uid))
        uid = insert_message(
            conn, direction="in", author_kind="user", agent=parent["agent"],
            project=parent["project"], user_name=user_name, user_id=user.get("id"),
            kind="choice", text=choice,
            tg_chat_id=(msg.get("chat") or {}).get("id"),
            tg_message_id=msg.get("message_id"), reply_to_uid=target_uid, scope="direct",
        )
        if parent["agent"]:
            push_inbox(conn, [parent["agent"]], uid, "direct")
    finally:
        conn.close()

    label = CHOICE_LABELS[choice]
    await tg_call("answerCallbackQuery", data={
        "callback_query_id": cq["id"], "text": f"{label} — записано"})
    stamp = time.strftime("%H:%M", time.localtime())
    try:
        await tg_call("editMessageReplyMarkup", data={
            "chat_id": (msg.get("chat") or {}).get("id"),
            "message_id": msg.get("message_id"),
            "reply_markup": stamp_markup(f"{label} · {stamp}", target_uid, row_concept_capable(parent)),
        })
    except HTTPException:
        pass


async def _handle_message(msg: dict) -> None:
    chat = msg.get("chat") or {}
    if CHAT_ID and chat.get("id") != CHAT_ID:
        return
    if (msg.get("from") or {}).get("is_bot"):
        return  # our own posts are already recorded by /api/send

    user = msg.get("from") or {}
    user_name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])) \
        or user.get("username") or "user"
    text = msg.get("text") or msg.get("caption") or ""
    command = parse_concept_command(text)

    kind, file_id, file_name = _classify_incoming(msg)
    uid = new_uid()
    media_path = media_mime = None
    media_size = None
    if file_id:
        try:
            path, media_mime, media_size = await download_tg_file(file_id, uid, file_name)
            media_path = path.name
        except Exception as exc:  # noqa: BLE001 - a missed download must not lose the message
            print(f"[devbot] media download failed: {exc!r}", flush=True)
    own_media = concept_capable(kind, media_mime, bool(media_path))

    conn = db()
    try:
        # The Concepter is not an inbox reader: nothing is queued for it, and it
        # is never one of the "everyone" a broadcast goes to.
        known = [r["name"] for r in conn.execute("SELECT name FROM agents") if r["name"] != CONCEPTER]
        targets, scope, reply_uid, stripped = _resolve_targets(conn, msg, text, known)
        direct = targets[0] if (scope == "direct" and len(targets) == 1) else None
        insert_message(
            conn, uid=uid, direction="in", author_kind="user",
            agent=direct,
            project=None, user_name=user_name, user_id=user.get("id"),
            kind="concept" if command else kind, text=stripped, media_path=media_path,
            media_name=file_name or None,
            media_mime=media_mime, media_size=media_size,
            tg_chat_id=chat.get("id"), tg_message_id=msg.get("message_id"),
            reply_to_uid=reply_uid, scope=scope,
        )
        push_inbox(conn, [t for t in (targets or known) if t != CONCEPTER], uid, scope)
    finally:
        conn.close()

    try:
        if command:
            await _concept_from_command(msg, uid, command, own_media, user_name)
        elif direct == CONCEPTER and reply_uid and (stripped.strip() or own_media):
            await _concept_edit_from_reply(msg, uid, reply_uid, stripped.strip(), own_media, user_name)
        elif own_media:
            await _offer_concepts(msg, uid)
    except Exception as exc:  # noqa: BLE001 - the message itself is already recorded
        print(f"[devbot] concepter on message {uid}: {exc!r}", flush=True)


def _resolve_targets(conn: sqlite3.Connection, msg: dict, text: str,
                     known: list[str]) -> tuple[list[str], str, str | None, str]:
    """Work out which agents a user message belongs to."""
    reply = msg.get("reply_to_message") or {}
    if reply:
        parent = conn.execute(
            "SELECT uid, agent FROM messages WHERE tg_chat_id=? AND tg_message_id=?",
            ((msg.get("chat") or {}).get("id"), reply.get("message_id")),
        ).fetchone()
        if parent and parent["agent"]:
            return [parent["agent"]], "direct", parent["uid"], text.strip()

    body = text.strip()
    lowered = body.lower()
    everyone = re.match(r"^(@all|all|все|всем)\s*[:,]?\s*", lowered)
    if everyone:
        return list(known), "broadcast", None, body[everyone.end():].strip()

    for name in sorted(known, key=len, reverse=True):
        for prefix in (f"@{name.lower()}", f"{name.lower()}:", f"[{name.lower()}]"):
            if lowered.startswith(prefix):
                rest = body[len(prefix):].lstrip(" :,-")
                return [name], "direct", None, rest
    return [], "broadcast", None, body


def _classify_incoming(msg: dict) -> tuple[str, str | None, str]:
    if "photo" in msg and msg["photo"]:
        best = max(msg["photo"], key=lambda p: p.get("file_size") or 0)
        return "photo", best["file_id"], "photo.jpg"
    for key, default in (("video", "video.mp4"), ("animation", "animation.mp4"),
                         ("audio", "audio.mp3"), ("voice", "voice.ogg"),
                         ("video_note", "note.mp4"), ("document", "file.bin"),
                         ("sticker", "sticker.webp")):
        obj = msg.get(key)
        if obj:
            return key, obj.get("file_id"), obj.get("file_name") or default
    return "text", None, ""


# --------------------------------------------------------------------------
# concepter: C1 / C3 / C5
# --------------------------------------------------------------------------
#
# Buttons under every picture or clip, a "C3 <wish>" reply to one, or
# POST /api/concepts create a job; the runner renders the concepts on the
# fleet (concepter.py) and posts each as a reply to the source, with the
# usual Улучшить / Принять keyboard plus its own C-row. A verdict on a concept
# reaches the agent whose media started the chain; "Улучшить" and a text reply
# to a concept are carried out here as a Qwen-Image-Edit pass.

CONCEPT_CMD = re.compile(
    r"^\s*(?:/?[cс]([135])|/?(?:concept|концепт)\s*([135]))(?:@[A-Za-z0-9_]+)?"
    r"(?![0-9A-Za-zА-Яа-яЁё])\s*[:,.!—-]?\s*(.*)$", re.I | re.S)

METHOD_LABELS = {"kedit": "FLUX.2 klein по кадру", "depth": "ControlNet по глубине",
                 "canny": "ControlNet по контурам", "klein": "FLUX.2 klein мульти-реф",
                 "qwen-edit": "Qwen-Image 2.1 turbo edit", "klein-edit": "FLUX.2 klein edit", "ltx": "видео LTX-2.5"}

_concept_sem = asyncio.Semaphore(CONCEPT_PARALLEL)
_concept_tasks: set = set()
_concept_running: set = set()
_fleet: concepter.Fleet | None = None


def parse_concept_command(text: str) -> tuple[int, str] | None:
    """"C3", "с5 ночью под дождём", "/c1@bot", "/concept 3 ..." -> (count, wish)."""
    match = CONCEPT_CMD.match(text or "")
    if not match:
        return None
    return int(match.group(1) or match.group(2)), match.group(3).strip()


def fleet_client() -> concepter.Fleet:
    global _fleet
    if _fleet is None:
        _fleet = concepter.Fleet(FLEET_BASE)
    return _fleet


def _plural(n: int, one: str, few: str, many: str) -> str:
    if n % 10 == 1 and n % 100 != 11:
        return one
    return few if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else many


def _reply_to(message_id: int | None) -> dict:
    if not message_id:
        return {}
    return {"reply_parameters": json.dumps({"message_id": message_id, "allow_sending_without_reply": True})}


def _job_root(conn: sqlite3.Connection, job_uid: str | None) -> str | None:
    if not job_uid:
        return None
    row = conn.execute("SELECT root_agent FROM concept_jobs WHERE uid=?", (job_uid,)).fetchone()
    return row["root_agent"] if row else None


def _root_for_message(conn: sqlite3.Connection, row: sqlite3.Row) -> str | None:
    """The agent that should hear about concepts of this message: its author, the
    agent a user's message was addressed to, or for a concept the chain's root."""
    if row["agent"] == CONCEPTER:
        return _job_root(conn, row["concept_job"])
    if row["agent"] and (row["author_kind"] == "agent" or row["scope"] == "direct"):
        return row["agent"]
    return None


def _project_for(conn: sqlite3.Connection, row: sqlite3.Row, root: str | None) -> str:
    if row["project"]:
        return row["project"]
    if root:
        found = conn.execute("SELECT project FROM agents WHERE name=?", (root,)).fetchone()
        if found and found["project"]:
            return found["project"]
    return "Концепты"


def _media_kind(row: sqlite3.Row) -> str:
    mime = (row["media_mime"] or "").lower()
    return "video" if mime.startswith("video/") or row["kind"] in ("video", "animation", "video_note") else "image"


def _insert_job(conn: sqlite3.Connection, **f: Any) -> str:
    uid = new_uid()
    now = time.time()
    conn.execute(
        "INSERT INTO concept_jobs(uid, created, updated, kind, status, stage, source_uid, source_file, "
        "source_kind, count, wish, params, project, root_agent, requested_by, reply_chat, reply_msg, "
        "posted, results) VALUES(?,?,?,?,'queued','в очереди',?,?,?,?,?,?,?,?,?,?,?,'[]','[]')",
        (uid, now, now, f["kind"], f.get("source_uid"), f["source_file"], f["source_kind"],
         int(f.get("count") or 1), f.get("wish") or "", json.dumps(f.get("params") or {}, ensure_ascii=False),
         f.get("project") or "", f.get("root_agent"), f.get("requested_by") or "",
         f.get("reply_chat"), f.get("reply_msg")))
    conn.commit()
    return uid


def _create_concept_job(conn: sqlite3.Connection, source: sqlite3.Row, count: int, wish: str,
                        requested_by: str, extra: dict | None = None, project: str | None = None,
                        root: str | None = None) -> str:
    root = root or _root_for_message(conn, source)
    params = {"caption": source["text"] or "", "hint": source["concept_hint"] or "", "post": True}
    params.update(extra or {})
    return _insert_job(
        conn, kind="concept", source_uid=source["uid"], source_file=f"media/{Path(source['media_path']).name}",
        source_kind=_media_kind(source), count=count, wish=wish, params=params,
        project=project or _project_for(conn, source, root), root_agent=root, requested_by=requested_by,
        reply_chat=source["tg_chat_id"], reply_msg=source["tg_message_id"])


def _result_info(conn: sqlite3.Connection, row: sqlite3.Row) -> dict:
    """What the job that made this concept knows about it: fleet URL and prompt."""
    if not row["concept_job"]:
        return {}
    job = conn.execute("SELECT results FROM concept_jobs WHERE uid=?", (row["concept_job"],)).fetchone()
    for item in json.loads((job["results"] if job else None) or "[]"):
        if item.get("msg_uid") == row["uid"]:
            return item
    return {}


def _create_edit_job(conn: sqlite3.Connection, target: sqlite3.Row, kind: str, wish: str,
                     requested_by: str, refs: list[str] | None = None) -> str | None:
    """Qwen-Image-Edit on one picture: kind "improve" (Vision finds the fix) or "edit" (the owner's words)."""
    if not target["media_path"] or _media_kind(target) != "image":
        return None
    info = _result_info(conn, target)
    params = {"post": True, "image_url": info.get("url") or "", "context": info.get("prompt") or "",
              "refs": refs or []}
    root = _root_for_message(conn, target)
    return _insert_job(
        conn, kind=kind, source_uid=target["uid"], source_file=f"media/{Path(target['media_path']).name}",
        source_kind="image", count=1, wish=wish, params=params, project=_project_for(conn, target, root),
        root_agent=root, requested_by=requested_by, reply_chat=target["tg_chat_id"],
        reply_msg=target["tg_message_id"])


def load_job(uid: str) -> sqlite3.Row | None:
    conn = db()
    try:
        return conn.execute("SELECT * FROM concept_jobs WHERE uid=?", (uid,)).fetchone()
    finally:
        conn.close()


def update_job(uid: str, **fields: Any) -> None:
    fields["updated"] = time.time()
    cols = ", ".join(f"{k}=?" for k in fields)
    conn = db()
    try:
        conn.execute(f"UPDATE concept_jobs SET {cols} WHERE uid=?", (*fields.values(), uid))
        conn.commit()
    finally:
        conn.close()


def publish_scratch(path: Path) -> str:
    """The fleet fetches its inputs by URL: publish a local file through /api/scratch."""
    name = f"{new_uid()}{path.suffix.lower() or '.bin'}"
    shutil.copyfile(path, SCRATCH_DIR / name)
    return f"{PUBLIC_BASE}/api/scratch/{name}"


def start_concept_job(job_uid: str | None) -> None:
    if not job_uid or job_uid in _concept_running:
        return
    _concept_running.add(job_uid)
    task = asyncio.get_running_loop().create_task(_run_concept_job(job_uid))
    _concept_tasks.add(task)
    task.add_done_callback(_concept_tasks.discard)


def _resume_concept_jobs() -> None:
    """Jobs cut short by a restart start over; fixed seeds make finished renders cache hits."""
    conn = db()
    try:
        rows = conn.execute(
            "SELECT uid, created FROM concept_jobs WHERE status IN ('queued', 'running')").fetchall()
    finally:
        conn.close()
    for row in rows:
        if time.time() - row["created"] > 6 * 3600:
            update_job(row["uid"], status="failed", stage="не вышло", error="прервано перезапуском сервиса")
        else:
            start_concept_job(row["uid"])


def _job_title(job: sqlite3.Row) -> str:
    what = {"concept": f"C{job['count']}", "improve": "улучшение", "edit": "правка"}.get(job["kind"], job["kind"])
    wish = f" · «{job['wish'][:160]}»" if job["wish"] else ""
    return f"🎨 <b>Концептер</b> · {html.escape(what + wish)}"


def _result_line(job: sqlite3.Row, res: concepter.Result) -> str:
    if job["kind"] == "concept":
        head = f"C{job['count']} · видео-концепт" if res.kind == "video" \
            else f"C{job['count']} · {res.index + 1}/{job['count']}"
    else:
        head = "улучшение" if job["kind"] == "improve" else "правка"
    line = " · ".join([head, METHOD_LABELS.get(res.method, res.method), f"seed {res.seed}"])
    return line + (f"\n«{job['wish'][:200]}»" if job["wish"] else "")


def _elapsed(seconds: float) -> str:
    seconds = int(seconds)
    return f"{seconds // 60} мин {seconds % 60} с" if seconds >= 60 else f"{seconds} с"


class ConceptHooks(concepter.Hooks):
    """Progress goes into one status message (edited in place), each result into
    its own reply with buttons, the database, and the root agent's inbox."""

    def __init__(self, job: sqlite3.Row):
        self.job = job
        self.uid = job["uid"]
        self.params = json.loads(job["params"] or "{}")
        self.post = bool(self.params.get("post", True))
        self.posted = set(json.loads(job["posted"] or "[]"))
        self.results = json.loads(job["results"] or "[]")
        self.last_edit = 0.0
        self.last_text = ""
        self.t0 = time.time()

    async def open(self) -> None:
        if not self.post:
            return
        if self.params.get("post_source") and not self.job["source_uid"]:
            await self._post_source()
        if not self.job["status_msg"]:
            text = f"{_job_title(self.job)}\n⏳ в очереди"
            try:
                sent = await tg_call("sendMessage", data={
                    "chat_id": CHAT_ID, "text": text, "parse_mode": "HTML", "disable_notification": "true",
                    "disable_web_page_preview": "true", **_reply_to(self.job["reply_msg"])})
            except HTTPException as exc:
                print(f"[devbot] concept status message: {exc.detail}", flush=True)
                return
            update_job(self.uid, status_msg=sent.get("message_id"))
            self.job = load_job(self.uid)
            self.last_text = text
            # Recorded, so a reply to it resolves to the Concepter instead of
            # being broadcast to every agent.
            conn = db()
            try:
                insert_message(conn, direction="out", author_kind="agent", agent=CONCEPTER,
                               project=self.job["project"], kind="text", text=_job_title(self.job),
                               tg_chat_id=CHAT_ID, tg_message_id=sent.get("message_id"),
                               reply_to_uid=self.job["source_uid"], concept_job=self.uid)
            finally:
                conn.close()

    async def _post_source(self) -> None:
        """A source that is not in the channel yet (API request) is posted first, so
        the concepts can reply to it and the owner sees what they were made from."""
        src = DATA_DIR / self.job["source_file"]
        msg_uid = new_uid()
        media_name = f"{msg_uid}{src.suffix.lower()}"
        shutil.copyfile(src, MEDIA_DIR / media_name)
        mime = mimetypes.guess_type(media_name)[0] or "application/octet-stream"
        kind = "video" if self.job["source_kind"] == "video" else "photo"
        by = self.job["requested_by"] or "API"
        line = f"источник для C{self.job['count']} · от {by}" + (f"\n«{self.job['wish'][:300]}»" if self.job["wish"] else "")
        tg_id = await self._upload(kind, MEDIA_DIR / media_name, mime, line, msg_uid)
        conn = db()
        try:
            insert_message(conn, uid=msg_uid, direction="out", author_kind="agent", agent=CONCEPTER,
                           project=self.job["project"], kind=kind, text=line, media_path=media_name,
                           media_name=src.name, media_mime=mime, media_size=(MEDIA_DIR / media_name).stat().st_size,
                           tg_chat_id=CHAT_ID if tg_id else None, tg_message_id=tg_id, keyboard="validate",
                           concept_job=self.uid)
        finally:
            conn.close()
        update_job(self.uid, source_uid=msg_uid, reply_chat=CHAT_ID if tg_id else None, reply_msg=tg_id)
        self.job = load_job(self.uid)

    async def _upload(self, kind: str, path: Path, mime: str, line: str, msg_uid: str) -> int | None:
        header = compose_header(CONCEPTER, self.job["project"] or "Концепты", line)
        size = path.stat().st_size
        markup = validation_keyboard(msg_uid, concept=True)
        try:
            if size > TG_UPLOAD_LIMIT:
                link = f"{PUBLIC_BASE}/api/media/{msg_uid}"
                sent = await tg_call("sendMessage", data={
                    "chat_id": CHAT_ID, "text": f"{header}\n\n📎 <a href=\"{link}\">{html.escape(path.name)}</a>",
                    "parse_mode": "HTML", "reply_markup": markup, **_reply_to(self.job["reply_msg"])})
            else:
                send_kind = "document" if kind == "photo" and size > TG_PHOTO_LIMIT else kind
                method, field, extra = _upload_plan(send_kind)
                with path.open("rb") as fh:
                    sent = await tg_call(method, data={
                        "chat_id": CHAT_ID, "caption": header, "parse_mode": "HTML", "reply_markup": markup,
                        **extra, **_reply_to(self.job["reply_msg"])},
                        files={field: (f"concept{path.suffix.lower()}", fh, mime)})
            return sent.get("message_id")
        except HTTPException as exc:
            print(f"[devbot] concept upload: {exc.detail}", flush=True)
            return None

    async def stage(self, text: str, force: bool = False) -> None:
        update_job(self.uid, stage=text)
        if not self.post or not self.job["status_msg"]:
            return
        body = f"{_job_title(self.job)}\n⏳ {html.escape(text)}"
        if body == self.last_text or (not force and time.time() - self.last_edit < 4):
            return
        await self._edit_status(body)

    async def _edit_status(self, body: str) -> None:
        self.last_edit, self.last_text = time.time(), body
        try:
            await tg_call("editMessageText", data={
                "chat_id": CHAT_ID, "message_id": self.job["status_msg"], "text": body[:4000],
                "parse_mode": "HTML", "disable_web_page_preview": "true"})
        except HTTPException:
            pass  # "message is not modified" and friends

    async def result(self, res: concepter.Result) -> None:
        msg_uid = new_uid()
        suffix = res.path.suffix.lower() or (".mp4" if res.kind == "video" else ".png")
        media_name = f"{msg_uid}{suffix}"
        dest = MEDIA_DIR / media_name
        shutil.copyfile(res.path, dest)
        mime = mimetypes.guess_type(media_name)[0] or "application/octet-stream"
        kind = "video" if res.kind == "video" else "photo"
        line = _result_line(self.job, res)
        tg_id = await self._upload(kind, dest, mime, line, msg_uid) if self.post else None
        conn = db()
        try:
            insert_message(conn, uid=msg_uid, direction="out", author_kind="agent", agent=CONCEPTER,
                           project=self.job["project"], kind=kind, text=line, media_path=media_name,
                           media_name=f"concept-{self.uid}-{res.index + 1}{suffix}", media_mime=mime,
                           media_size=dest.stat().st_size, tg_chat_id=CHAT_ID if tg_id else None,
                           tg_message_id=tg_id, reply_to_uid=self.job["source_uid"], keyboard="validate",
                           concept_job=self.uid)
            touch_agent(conn, CONCEPTER, self.job["project"])
            conn.execute("UPDATE agents SET sent_count=sent_count+1 WHERE name=?", (CONCEPTER,))
            conn.commit()
            if self.job["root_agent"] and self.job["root_agent"] != CONCEPTER:
                push_inbox(conn, [self.job["root_agent"]], msg_uid, "direct")
        finally:
            conn.close()
        self.posted.add("video" if res.kind == "video" else res.index)
        self.results.append({
            "msg_uid": msg_uid, "index": res.index, "kind": res.kind, "method": res.method, "seed": res.seed,
            "prompt": res.prompt, "url": res.url, "media_url": f"{PUBLIC_BASE}/api/media/{msg_uid}",
            "frame_url": res.frame_url, "telegram_message_id": tg_id, **res.extra})
        update_job(self.uid, posted=json.dumps(sorted(self.posted, key=str)),
                   results=json.dumps(self.results, ensure_ascii=False))

    async def finish(self, summary: dict, ok: bool) -> None:
        if not self.post or not self.job["status_msg"]:
            return
        images = sum(1 for r in self.results if r.get("kind") == "image")
        videos = sum(1 for r in self.results if r.get("kind") == "video")
        lines = [_job_title(self.job)]
        if ok:
            what = f"{images} {_plural(images, 'картинка', 'картинки', 'картинок')}"
            if videos:
                what += " + видео"
            lines.append(f"✅ готово: {what} за {_elapsed(time.time() - self.t0)}")
        else:
            lines.append("❌ не вышло")
        text = (summary.get("prompts") or [summary.get("instruction") or ""])[0]
        if text:
            lines.append(f"<i>{html.escape(text[:700])}</i>")
        if summary.get("notes"):
            lines.append("ℹ️ " + html.escape("; ".join(summary["notes"])[:300]))
        if summary.get("errors"):
            lines.append("⚠️ " + html.escape("; ".join(summary["errors"])[:600]))
        await self._edit_status("\n".join(lines))

    async def fail(self, error: str) -> None:
        if self.post and self.job["status_msg"]:
            await self._edit_status(f"{_job_title(self.job)}\n❌ не вышло: {html.escape(error[:600])}")


async def _run_concept_job(job_uid: str) -> None:
    hooks: ConceptHooks | None = None
    try:
        async with _concept_sem:
            job = load_job(job_uid)
            if job is None or job["status"] in ("done", "failed"):
                return
            update_job(job_uid, status="running")
            hooks = ConceptHooks(load_job(job_uid))
            await hooks.open()
            job = hooks.job
            await hooks.stage("в работе", force=True)
            src = DATA_DIR / job["source_file"]
            if not src.is_file():
                raise concepter.FleetError("исходного файла больше нет на сервере")
            params = hooks.params
            work = CONCEPT_DIR / job_uid
            if job["kind"] == "concept":
                req = concepter.ConceptRequest(
                    key=job_uid, source=src, is_video=job["source_kind"] == "video", count=job["count"],
                    caption=params.get("caption") or "", project=job["project"] or "",
                    hint=params.get("hint") or "", wish=job["wish"] or "", prompt=params.get("prompt") or "",
                    depth_url=params.get("depth_url") or "", canny_url=params.get("canny_url") or "",
                    strength=float(params.get("strength") or 0),
                    video=bool(params.get("video", True)))
                summary = await concepter.run_concepts(fleet_client(), req, work, publish_scratch, hooks,
                                                       done=set(hooks.posted))
            else:
                req = concepter.EditRequest(
                    key=job_uid, image=src, image_url=params.get("image_url") or "", wish=job["wish"] or "",
                    context=params.get("context") or "", refs=params.get("refs") or [])
                summary = await concepter.run_edit(fleet_client(), req, work, publish_scratch, hooks)
            ok = bool(hooks.results)
            update_job(job_uid, status="done" if ok else "failed", stage="готово" if ok else "не вышло",
                       summary=json.dumps(summary, ensure_ascii=False, default=str),
                       error=None if ok else "; ".join(summary.get("errors") or ["нет результатов"])[:1000])
            await hooks.finish(summary, ok)
    except Exception as exc:  # noqa: BLE001 - a job must end in a state, never hang
        print(f"[devbot] concept job {job_uid} failed: {exc!r}", flush=True)
        update_job(job_uid, status="failed", stage="не вышло", error=str(exc)[:1000] or repr(exc))
        if hooks is not None:
            try:
                await hooks.fail(str(exc) or repr(exc))
            except Exception:  # noqa: BLE001
                pass
    finally:
        _concept_running.discard(job_uid)


async def _handle_concept_button(cq: dict, target_uid: str, count: int) -> None:
    user = cq.get("from") or {}
    user_name = " ".join(filter(None, [user.get("first_name"), user.get("last_name")])) \
        or user.get("username") or "user"
    conn = db()
    try:
        source = conn.execute("SELECT * FROM messages WHERE uid=?", (target_uid,)).fetchone()
        if source is None or not row_concept_capable(source) \
                or not (DATA_DIR / "media" / Path(source["media_path"]).name).is_file():
            await tg_call("answerCallbackQuery", data={
                "callback_query_id": cq["id"], "text": "Нет картинки или видео для концепта."})
            return
        busy = conn.execute(
            "SELECT uid FROM concept_jobs WHERE source_uid=? AND kind='concept' AND count=? "
            "AND COALESCE(wish, '')='' AND status IN ('queued', 'running')", (target_uid, count)).fetchone()
        if busy:
            await tg_call("answerCallbackQuery", data={
                "callback_query_id": cq["id"], "text": f"🎨 C{count} по этому сообщению уже в работе"})
            return
        job = _create_concept_job(conn, source, count, "", user_name)
        root = _job_root(conn, job)
        if root:
            # The request itself reaches the agent whose media it is, like a verdict.
            req = insert_message(
                conn, direction="in", author_kind="user", agent=root, project=source["project"],
                user_name=user_name, user_id=user.get("id"), kind="concept", text=f"C{count}",
                tg_chat_id=source["tg_chat_id"], reply_to_uid=target_uid, scope="direct", concept_job=job)
            push_inbox(conn, [root], req, "direct")
    finally:
        conn.close()
    await tg_call("answerCallbackQuery", data={
        "callback_query_id": cq["id"],
        "text": f"🎨 C{count}: делаю {count} {_plural(count, 'концепт', 'концепта', 'концептов')} — "
                "придут ответами к этому сообщению"})
    start_concept_job(job)


async def _source_from_reply(msg: dict, reply: dict) -> sqlite3.Row | None:
    """The media a command replies to: a message we know, or one the bot never saw
    (privacy mode hides plain posts) - that one is fetched from Telegram now."""
    chat_id = (msg.get("chat") or {}).get("id")
    conn = db()
    try:
        row = conn.execute("SELECT * FROM messages WHERE tg_chat_id=? AND tg_message_id=?",
                           (chat_id, reply.get("message_id"))).fetchone()
    finally:
        conn.close()
    if row is not None and row_concept_capable(row):
        return row
    kind, file_id, file_name = _classify_incoming(reply)
    if not file_id:
        return None
    uid = new_uid()
    path, mime, size = await download_tg_file(file_id, uid, file_name)
    if not concept_capable(kind, mime, True):
        path.unlink(missing_ok=True)
        return None
    who = reply.get("from") or {}
    conn = db()
    try:
        insert_message(
            conn, uid=uid, direction="in", author_kind="user", agent=None, project=None,
            user_name=" ".join(filter(None, [who.get("first_name"), who.get("last_name")])) or "user",
            user_id=who.get("id"), kind=kind, text=reply.get("caption") or "", media_path=path.name,
            media_name=file_name, media_mime=mime, media_size=size, tg_chat_id=chat_id,
            tg_message_id=reply.get("message_id"), scope="broadcast")
        return conn.execute("SELECT * FROM messages WHERE uid=?", (uid,)).fetchone()
    finally:
        conn.close()


async def _concept_from_command(msg: dict, uid: str, command: tuple[int, str], own_media: bool,
                                user_name: str) -> None:
    count, wish = command
    chat_id = (msg.get("chat") or {}).get("id")
    source = None
    if own_media:
        conn = db()
        try:
            source = conn.execute("SELECT * FROM messages WHERE uid=?", (uid,)).fetchone()
        finally:
            conn.close()
    elif msg.get("reply_to_message"):
        try:
            source = await _source_from_reply(msg, msg["reply_to_message"])
        except HTTPException as exc:
            await tg_call("sendMessage", data={
                "chat_id": chat_id, "text": f"🎨 Не могу взять это медиа у Telegram: {exc.detail}"[:900],
                **_reply_to(msg.get("message_id"))})
            return
    if source is None:
        await tg_call("sendMessage", data={
            "chat_id": chat_id, "disable_notification": "true", **_reply_to(msg.get("message_id")),
            "text": "🎨 C1 / C3 / C5 — ответом на сообщение с картинкой или видео (можно с пожеланием: "
                    "«C3 ночью под дождём»), или подписью к своему фото."})
        return
    conn = db()
    try:
        job = _create_concept_job(conn, source, count, wish, user_name)
        conn.execute("UPDATE messages SET concept_job=? WHERE uid=?", (job, uid))
        conn.commit()
    finally:
        conn.close()
    start_concept_job(job)


async def _concept_edit_from_reply(msg: dict, uid: str, reply_uid: str, text: str, own_media: bool,
                                   user_name: str) -> None:
    """A reply to a concept: its text is an edit request, a picture in it is a reference."""
    conn = db()
    try:
        target = conn.execute("SELECT * FROM messages WHERE uid=?", (reply_uid,)).fetchone()
        refs = []
        if own_media:
            mine = conn.execute("SELECT media_path FROM messages WHERE uid=?", (uid,)).fetchone()
            if mine and mine["media_path"]:
                refs.append(publish_scratch(MEDIA_DIR / Path(mine["media_path"]).name))
        job = _create_edit_job(conn, target, "edit", text or "Сделай в стиле картинки 2", user_name, refs) \
            if target is not None else None
        if job:
            conn.execute("UPDATE messages SET concept_job=? WHERE uid=?", (job, uid))
            conn.commit()
    finally:
        conn.close()
    if job:
        start_concept_job(job)
    elif target is not None and row_concept_capable(target):
        await tg_call("sendMessage", data={
            "chat_id": (msg.get("chat") or {}).get("id"), "disable_notification": "true",
            **_reply_to(msg.get("message_id")),
            "text": "🎨 Видео-концепт правкой не меняется — нажмите C1 / C3 / C5 под ним за новыми вариантами."})


async def _offer_concepts(msg: dict, uid: str) -> None:
    """A picture or clip a person posted: the bot cannot add buttons to it, so it
    answers with the C-row. (With privacy mode on the bot sees only replies and
    commands; "/c3" as a reply works on any picture.)"""
    sent = await tg_call("sendMessage", data={
        "chat_id": (msg.get("chat") or {}).get("id"), "text": "🎨 Концепты по этому медиа:",
        "disable_notification": "true", "reply_markup": json.dumps({"inline_keyboard": [concept_row(uid)]}),
        **_reply_to(msg.get("message_id"))})
    conn = db()
    try:
        insert_message(conn, direction="out", author_kind="agent", agent=CONCEPTER, project="Концепты",
                       kind="text", text="🎨 Концепты по этому медиа", tg_chat_id=(msg.get("chat") or {}).get("id"),
                       tg_message_id=sent.get("message_id"), reply_to_uid=uid)
    finally:
        conn.close()


def job_public(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "uid": row["uid"], "kind": row["kind"], "status": row["status"], "stage": row["stage"],
        "created": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(row["created"])),
        "updated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(row["updated"])),
        "count": row["count"], "wish": row["wish"], "project": row["project"],
        "source_uid": row["source_uid"], "source_kind": row["source_kind"],
        "source_media_url": f"{PUBLIC_BASE}/api/media/{row['source_uid']}" if row["source_uid"] else None,
        "root_agent": row["root_agent"], "requested_by": row["requested_by"],
        "results": json.loads(row["results"] or "[]"),
        "summary": json.loads(row["summary"]) if row["summary"] else None,
        "error": row["error"],
    }


async def _fetch_source(url: str, dest_stem: Path) -> Path:
    if not re.match(r"^https?://", url or ""):
        raise HTTPException(400, "image_url / video_url must be http(s)")
    async with httpx.AsyncClient(timeout=300.0, follow_redirects=True) as client:
        async with client.stream("GET", url) as resp:
            if resp.status_code >= 400:
                raise HTTPException(400, f"source URL answered HTTP {resp.status_code}")
            ctype = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
            suffix = mimetypes.guess_extension(ctype) or Path(urllib.parse.urlparse(url).path).suffix or ".bin"
            if suffix in (".jpe", ".jfif"):
                suffix = ".jpg"
            dest = dest_stem.with_suffix(suffix)
            size = 0
            with dest.open("wb") as fh:
                async for chunk in resp.aiter_bytes(1 << 18):
                    size += len(chunk)
                    if size > MAX_UPLOAD:
                        fh.close()
                        dest.unlink(missing_ok=True)
                        raise HTTPException(413, "source exceeds 200 MiB")
                    fh.write(chunk)
    return dest


@app.post("/dev/api/concepts")
async def concepts_create(request: Request) -> JSONResponse:
    """Concepts of a picture or clip, from an agent. Results go to the channel as
    replies (unless post=false) and into the requesting agent's inbox."""
    ctype = request.headers.get("content-type", "")
    upload = None
    if "multipart/form-data" in ctype:
        form = await request.form()
        payload = {k: v for k, v in form.items() if isinstance(v, str)}
        upload = form.get("file")
        if isinstance(upload, str) or not getattr(upload, "filename", None):
            upload = None
    else:
        payload = await _json_or_form(request)
    name = normalize_agent(payload.get("agent"))
    project = (payload.get("project") or "").strip()
    if not project:
        raise HTTPException(400, "project is required")
    try:
        count = max(1, min(concepter.MAX_COUNT, int(payload.get("count") or 3)))
    except (TypeError, ValueError):
        raise HTTPException(400, "count must be 1..5")

    def flag(key: str, default: bool) -> bool:
        value = payload.get(key)
        if value is None or value == "":
            return default
        return str(value).strip().lower() not in ("0", "false", "no", "off")

    wish = str(payload.get("wish") or payload.get("instructions") or "").strip()[:1000]
    extra = {k: str(payload.get(k) or "").strip() for k in ("caption", "hint", "prompt", "depth_url", "canny_url")}
    extra = {k: v for k, v in extra.items() if v}
    if payload.get("strength") not in (None, ""):
        try:
            extra["strength"] = max(0.2, min(1.5, float(payload["strength"])))
        except ValueError:
            raise HTTPException(400, "strength must be a number")
    extra["video"] = flag("video", True)
    extra["post"] = flag("post", True)
    source_uid = str(payload.get("source_uid") or "").strip()

    conn = db()
    try:
        touch_agent(conn, name, project)
        if source_uid:
            source = conn.execute("SELECT * FROM messages WHERE uid=?", (source_uid,)).fetchone()
            if source is None:
                raise HTTPException(404, f"no message {source_uid!r}")
            if not row_concept_capable(source):
                raise HTTPException(400, "that message has no picture or clip")
            job = _create_concept_job(conn, source, count, wish, name, extra, project=project, root=name)
        else:
            stem = CONCEPT_DIR / "sources" / new_uid()
            stem.parent.mkdir(parents=True, exist_ok=True)
            if upload is not None:
                path = stem.with_suffix(Path(upload.filename).suffix.lower() or ".bin")
                size = 0
                with path.open("wb") as fh:
                    while chunk := await upload.read(1 << 19):
                        size += len(chunk)
                        if size > MAX_UPLOAD:
                            fh.close()
                            path.unlink(missing_ok=True)
                            raise HTTPException(413, "file exceeds 200 MiB")
                        fh.write(chunk)
                if size == 0:
                    path.unlink(missing_ok=True)
                    raise HTTPException(400, "uploaded file is empty")
            else:
                url = str(payload.get("image_url") or payload.get("video_url") or "").strip()
                if not url:
                    raise HTTPException(400, "give source_uid, file, image_url or video_url")
                path = await _fetch_source(url, stem)
            mime = mimetypes.guess_type(path.name)[0] or ""
            if not concept_capable(None, mime, True):
                path.unlink(missing_ok=True)
                raise HTTPException(400, f"not a picture or clip: {mime or path.suffix}")
            extra["post_source"] = extra["post"]
            job = _insert_job(
                conn, kind="concept", source_uid=None, source_file=str(path.relative_to(DATA_DIR)).replace("\\", "/"),
                source_kind="video" if mime.startswith("video/") else "image", count=count, wish=wish,
                params=extra, project=project, root_agent=name, requested_by=name)
    finally:
        conn.close()
    start_concept_job(job)
    return JSONResponse({"ok": True, "job": job, "status_url": f"{PUBLIC_BASE}/api/concepts/{job}",
                         "count": count, "page": f"{PUBLIC_BASE}/"})


@app.get("/dev/api/concepts")
async def concepts_list(limit: int = 20, agent: str | None = None, source_uid: str | None = None) -> JSONResponse:
    limit = max(1, min(limit, 200))
    clauses, args = [], []
    if agent:
        clauses.append("(root_agent=? OR requested_by=?)")
        args += [agent, agent]
    if source_uid:
        clauses.append("source_uid=?")
        args.append(source_uid)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    conn = db()
    try:
        rows = conn.execute(f"SELECT * FROM concept_jobs{where} ORDER BY id DESC LIMIT ?", (*args, limit)).fetchall()
    finally:
        conn.close()
    return JSONResponse({"ok": True, "count": len(rows), "jobs": [job_public(r) for r in rows]})


@app.get("/dev/api/concepts/{job_uid}")
async def concept_detail(job_uid: str) -> JSONResponse:
    row = load_job(job_uid)
    if row is None:
        raise HTTPException(404, f"no concept job {job_uid!r}")
    return JSONResponse({"ok": True, "job": job_public(row)})


# --------------------------------------------------------------------------
# small utilities
# --------------------------------------------------------------------------

async def _json_or_form(request: Request) -> dict:
    ctype = request.headers.get("content-type", "")
    if "application/json" in ctype:
        try:
            return await request.json()
        except Exception:  # noqa: BLE001
            raise HTTPException(400, "invalid JSON body")
    form = await request.form()
    return {k: (v if isinstance(v, str) else v.filename) for k, v in form.items()}


def _guess_kind(filename: str, has_file: bool) -> str:
    if not has_file:
        return "text"
    ext = Path(filename).suffix.lower()
    if ext in (".jpg", ".jpeg", ".png", ".webp", ".bmp"):
        return "photo"
    if ext in (".gif",):
        return "animation"
    if ext in (".mp4", ".mov", ".m4v", ".webm", ".mkv"):
        return "video"
    if ext in (".mp3", ".m4a", ".flac", ".wav", ".aac"):
        return "audio"
    if ext in (".ogg", ".oga", ".opus"):
        return "voice"
    return "document"


def _suffix_for(kind: str) -> str:
    return {"photo": ".jpg", "video": ".mp4", "animation": ".gif",
            "audio": ".mp3", "voice": ".ogg"}.get(kind, ".bin")


def _upload_plan(kind: str) -> tuple[str, str, dict]:
    return {
        "photo": ("sendPhoto", "photo", {}),
        "video": ("sendVideo", "video", {"supports_streaming": "true"}),
        "animation": ("sendAnimation", "animation", {}),
        "audio": ("sendAudio", "audio", {}),
        "voice": ("sendVoice", "voice", {}),
        "document": ("sendDocument", "document", {}),
    }.get(kind, ("sendDocument", "document", {}))


# --------------------------------------------------------------------------
# dashboard
# --------------------------------------------------------------------------

PAGE = Path(__file__).with_name("dashboard.html")


@app.get("/dev", include_in_schema=False)
@app.get("/dev/", include_in_schema=False)
async def dashboard() -> HTMLResponse:
    return HTMLResponse(PAGE.read_text(encoding="utf-8").replace("__BASE__", PUBLIC_BASE))


# Durable owner-requested Unity devlogs; loaded after all existing callbacks.
import devlog as _devlog_module
_devlog = _devlog_module.install(sys.modules[__name__])
