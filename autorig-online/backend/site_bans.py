"""Banned visitors (owner order 2026-12-04: «забань этого юзера по IP адресу … и по почте тоже»).

One live list, /srv/autorig/live/config/site-bans.json, re-read when its mtime changes (no restart):

    {"emails": ["a@b.c"], "ips": ["1.2.3.4"], "visitor_ids": ["<support widget id>"], "anon_ids": ["<anon_id cookie>"]}

* emails: Google sign-in is refused (auth callback), and every session cookie of that account gets 403 on every
  request (the session tokens are looked up once a minute from the site DB, read-only).
* ips: 403 by X-Real-IP (nginx also denies them in /etc/nginx/snippets/autorig-banned-ips.conf; this is the
  backstop for paths that reach the backend another way).
* visitor_ids / anon_ids: the support widget id (query visitor_id_string) and the anon_id cookie.
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from urllib.parse import parse_qs

BANS_PATH = os.getenv("AUTORIG_SITE_BANS", "/srv/autorig/live/config/site-bans.json")
TOKENS_TTL_S = 60.0

_state = {"mtime": None, "bans": {"emails": set(), "ips": set(), "visitor_ids": set(), "anon_ids": set()},
          "tokens": set(), "tokens_at": 0.0}


def _db_path() -> str:
    url = os.getenv("DATABASE_URL", "sqlite+aiosqlite:////srv/autorig/data/db/autorig.db")
    return url.split(":///", 1)[1] if ":///" in url else "/srv/autorig/data/db/autorig.db"


def bans() -> dict:
    try:
        mtime = os.stat(BANS_PATH).st_mtime
    except OSError:
        mtime = None
    if mtime != _state["mtime"]:
        data = {}
        if mtime is not None:
            try:
                with open(BANS_PATH, encoding="utf-8") as fh:
                    data = json.load(fh) or {}
            except Exception as exc:  # a broken file keeps the previous list
                print(f"[site_bans] cannot read {BANS_PATH}: {exc}")
                return _state["bans"]
        _state["bans"] = {k: {str(v).strip().lower() for v in (data.get(k) or []) if str(v).strip()}
                          for k in ("emails", "ips", "visitor_ids", "anon_ids")}
        _state["mtime"] = mtime
        _state["tokens_at"] = 0.0
    return _state["bans"]


def is_banned_email(email) -> bool:
    return bool(email) and str(email).strip().lower() in bans()["emails"]


def _banned_tokens() -> set:
    b = bans()
    if not b["emails"]:
        return set()
    now = time.monotonic()
    if now - _state["tokens_at"] > TOKENS_TTL_S:
        try:
            con = sqlite3.connect(f"file:{_db_path()}?mode=ro", uri=True, timeout=2)
            try:
                marks = ",".join("?" * len(b["emails"]))
                rows = con.execute(
                    f"select s.token from sessions s join users u on u.id = s.user_id where lower(u.email) in ({marks})",
                    tuple(b["emails"])).fetchall()
            finally:
                con.close()
            _state["tokens"] = {r[0] for r in rows}
            _state["tokens_at"] = now
        except Exception as exc:
            print(f"[site_bans] session lookup: {exc}")
    return _state["tokens"]


def _cookies(headers) -> dict:
    out = {}
    for k, v in headers:
        if k == b"cookie":
            for part in v.decode("latin-1").split(";"):
                if "=" in part:
                    name, val = part.split("=", 1)
                    out[name.strip()] = val.strip()
    return out


def banned_reason(scope) -> str | None:
    b = bans()
    if not any(b.values()):
        return None
    headers = scope.get("headers") or []
    ip = None
    for k, v in headers:
        if k == b"x-real-ip":
            ip = v.decode("latin-1").strip()
            break
    if ip is None and scope.get("client"):
        ip = scope["client"][0]
    if ip and ip.lower() in b["ips"]:
        return "ip"
    cookies = _cookies(headers)
    if b["anon_ids"] and cookies.get("anon_id", "").lower() in b["anon_ids"]:
        return "anon_id"
    if b["visitor_ids"]:
        qs = parse_qs((scope.get("query_string") or b"").decode("latin-1"))
        if any(v.lower() in b["visitor_ids"] for v in qs.get("visitor_id_string", []) + qs.get("visitor_id", [])):
            return "visitor_id"
    tok = cookies.get("session")
    if tok and tok in _banned_tokens():
        return "email"
    return None


class SiteBanMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") == "http":
            reason = banned_reason(scope)
            if reason:
                print(f"[site_bans] 403 {reason} {scope.get('path')}")
                await send({"type": "http.response.start", "status": 403,
                            "headers": [(b"content-type", b"text/plain; charset=utf-8"), (b"cache-control", b"no-store")]})
                await send({"type": "http.response.body", "body": b"Access denied."})
                return
        await self.app(scope, receive, send)
