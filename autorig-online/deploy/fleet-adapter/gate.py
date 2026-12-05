"""worker-4090 GPU gate: renderfin's door to the local ComfyUI, closed while Hunyuan3D holds the card.

    renderfin (VPS 127.0.0.1:19410) --ssh -R--> 127.0.0.1:8987 (this gate) --> 127.0.0.1:8988 (ComfyUI v0.37)

Open (no live lease): a transparent reverse proxy.

Held (at least one live lease, normally the 3D adapter's): GET /queue, POST /prompt and
POST /upload/image answer HTTP 423 {"error": "gpu_leased", "retryable": true}. That is the f12
GPU-arbiter signal renderfin already understands (renderfin/comfy_adapter.py `_capacity_wait`):
`check_server_online` sees a non-200 /queue and marks worker-4090 offline for NEW work, a racing
submit becomes `ComfyCapacityWait` (task stays Pending, no attempt charged), and `queue_contains`
answers "cannot tell, assume it is still there". /history, /view and everything else still pass,
so a render that was already on the card finishes and is downloaded normally.

Control, loopback only and never tunnelled, on 127.0.0.1:18778:
    POST /lease   {"owner": "...", "ttl": 60, "reason": "..."}   take or renew a lease
    POST /release {"owner": "..."}
    GET  /status
A lease that is not renewed expires after its TTL (10..600 s), so a crashed adapter can never keep
the card away from renderfin for longer than one TTL. A restarted gate starts open.

Built 2026-10-03 for the owner's order "Hunyuan on the 4090 before the fleet's images and videos".
"""
from __future__ import annotations

import platform as _platform


def _no_wmi(*_args, **_kwargs):
    raise OSError("WMI disabled in this process")


# Python 3.12's platform module asks WMI for OS facts on first use; WMI on this PC jams under memory
# pressure (2026-10-03 03:52 an adapter restart sat 98 s). The non-WMI fallbacks are enough here.
_platform._wmi_query = _no_wmi

import asyncio  # noqa: E402
import json
import logging
import logging.handlers
import os
import time
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, TCPConnector, WSMsgType, client_exceptions, web

HERE = Path(__file__).resolve().parent
UPSTREAM = os.getenv("GATE_UPSTREAM", "http://127.0.0.1:8988").rstrip("/")
PORT = int(os.getenv("GATE_PORT", "8987"))
CONTROL_PORT = int(os.getenv("GATE_CONTROL_PORT", "18778"))
MIN_TTL, MAX_TTL = 10, 600

# ComfyUI serves every route under /api/ too; renderfin uses the bare ones.
BLOCKED = {
    ("GET", "/queue"), ("GET", "/api/queue"),
    ("POST", "/prompt"), ("POST", "/api/prompt"),
    ("POST", "/upload/image"), ("POST", "/api/upload/image"),
}
HOP_BY_HOP = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers",
              "transfer-encoding", "upgrade", "host", "content-length"}

log = logging.getLogger("gate")
leases: dict[str, dict] = {}
counters = {"proxied": 0, "refused": 0, "upstream_errors": 0, "since": time.time()}
refused_window: dict[str, int] = {}
session: ClientSession | None = None


def setup_logging() -> None:
    handler = logging.handlers.RotatingFileHandler(HERE / "gate.log", maxBytes=2_000_000, backupCount=3,
                                                   encoding="utf-8")
    handler.setFormatter(logging.Formatter("[%(asctime)s] %(message)s", "%Y-%m-%d %H:%M:%S"))
    log.addHandler(handler)
    log.setLevel(logging.INFO)


def live_leases() -> dict[str, dict]:
    now = time.time()
    for owner in [o for o, lease in leases.items() if lease["expires"] <= now]:
        lease = leases.pop(owner)
        log.info("lease of %s EXPIRED (no renewal for %ss) - %s", owner, lease["ttl"],
                 "gate OPEN" if not leases else f"still held by {', '.join(leases)}")
    return leases


async def comfy_queue() -> dict:
    try:
        assert session is not None
        async with session.get(UPSTREAM + "/queue", timeout=ClientTimeout(total=4)) as resp:
            if resp.status != 200:
                return {"reachable": False, "http": resp.status}
            data = await resp.json(content_type=None)
            return {"reachable": True, "running": len(data.get("queue_running") or []),
                    "pending": len(data.get("queue_pending") or [])}
    except Exception as exc:
        return {"reachable": False, "error": type(exc).__name__}


async def status_payload() -> dict:
    held = live_leases()
    now = time.time()
    return {
        "mode": "held" if held else "open",
        "leases": [{"owner": o, "reason": l["reason"], "held_seconds": round(now - l["since"], 1),
                    "expires_in": round(l["expires"] - now, 1)} for o, l in held.items()],
        "comfy": await comfy_queue(),
        "upstream": UPSTREAM,
        "counters": dict(counters),
    }


# ------------------------------------------------------------------------------------- data path
async def proxy(request: web.Request) -> web.StreamResponse:
    if live_leases() and (request.method, request.path) in BLOCKED:
        counters["refused"] += 1
        key = f"{request.method} {request.path}"
        refused_window[key] = refused_window.get(key, 0) + 1
        return web.json_response(
            {"error": "gpu_leased", "retryable": True,
             "message": "worker-4090's GPU is leased to Hunyuan3D; renders resume when the 3D queue drains",
             "lease_owners": list(leases)},
            status=423)
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return await websocket_bridge(request)
    headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP_BY_HOP}
    body = await request.read() if request.body_exists else None
    assert session is not None
    try:
        async with session.request(request.method, UPSTREAM + str(request.rel_url), headers=headers, data=body,
                                   allow_redirects=False) as upstream:
            response = web.StreamResponse(status=upstream.status, reason=upstream.reason)
            for key, value in upstream.headers.items():
                if key.lower() not in HOP_BY_HOP:
                    response.headers.add(key, value)
            if upstream.content_length is not None:
                response.content_length = upstream.content_length
            await response.prepare(request)
            async for chunk in upstream.content.iter_chunked(1 << 16):
                await response.write(chunk)
            await response.write_eof()
            counters["proxied"] += 1
            return response
    except (client_exceptions.ClientConnectorError, client_exceptions.ServerDisconnectedError,
            asyncio.TimeoutError) as exc:
        counters["upstream_errors"] += 1
        # A dead ComfyUI is a 502, exactly what the boxes' nginx edges answer; renderfin then
        # treats the box as not answering. Never dressed up as gpu_leased.
        return web.json_response({"error": "comfy_upstream_unreachable", "detail": type(exc).__name__},
                                 status=502)


async def websocket_bridge(request: web.Request) -> web.WebSocketResponse:
    client_ws = web.WebSocketResponse(heartbeat=30)
    await client_ws.prepare(request)
    assert session is not None
    try:
        async with session.ws_connect(UPSTREAM.replace("http", "ws", 1) + str(request.rel_url)) as upstream_ws:
            async def pump(src, dst):
                async for msg in src:
                    if msg.type == WSMsgType.TEXT:
                        await dst.send_str(msg.data)
                    elif msg.type == WSMsgType.BINARY:
                        await dst.send_bytes(msg.data)
                    else:
                        break
            await asyncio.wait([asyncio.create_task(pump(client_ws, upstream_ws)),
                                asyncio.create_task(pump(upstream_ws, client_ws))],
                               return_when=asyncio.FIRST_COMPLETED)
    except Exception as exc:
        log.info("websocket bridge closed: %s", type(exc).__name__)
    await client_ws.close()
    return client_ws


# ------------------------------------------------------------------------------------- control
async def ctl_lease(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        body = {}
    owner = str(body.get("owner") or "anonymous")[:64]
    ttl = max(MIN_TTL, min(MAX_TTL, int(body.get("ttl") or 60)))
    reason = str(body.get("reason") or "")[:200]
    now = time.time()
    was_open = not live_leases()
    existing = leases.get(owner)
    leases[owner] = {"owner": owner, "reason": reason, "ttl": ttl, "expires": now + ttl,
                     "since": existing["since"] if existing else now}
    if not existing:
        comfy = await comfy_queue()
        log.info("lease TAKEN by %s (ttl %ss): %s - gate %s; ComfyUI %s", owner, ttl, reason,
                 "HELD" if was_open else "still held", comfy)
    return web.json_response(await status_payload())


async def ctl_release(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except Exception:
        body = {}
    owner = str(body.get("owner") or "anonymous")[:64]
    lease = leases.pop(owner, None)
    if lease:
        log.info("lease RELEASED by %s after %.0fs - %s", owner, time.time() - lease["since"],
                 "gate OPEN" if not live_leases() else f"still held by {', '.join(leases)}")
    return web.json_response(await status_payload())


async def ctl_status(_request: web.Request) -> web.Response:
    return web.json_response(await status_payload())


async def housekeeping() -> None:
    while True:
        await asyncio.sleep(60)
        live_leases()
        if refused_window:
            log.info("refused while held (last minute): %s", json.dumps(refused_window))
            refused_window.clear()


async def main() -> None:
    global session
    setup_logging()
    try:
        # renderfin's probes must get an answer even when other work saturates the PC (2026-10-03 05:37).
        import psutil
        psutil.Process().nice(psutil.ABOVE_NORMAL_PRIORITY_CLASS)
    except Exception:
        pass
    session = ClientSession(connector=TCPConnector(limit=64), auto_decompress=False,
                            timeout=ClientTimeout(total=None, connect=10, sock_read=900))
    data_app = web.Application(client_max_size=1024 ** 3)
    data_app.router.add_route("*", "/{tail:.*}", proxy)
    control_app = web.Application()
    control_app.router.add_post("/lease", ctl_lease)
    control_app.router.add_post("/release", ctl_release)
    control_app.router.add_get("/status", ctl_status)
    runners = []
    for app, port in ((data_app, PORT), (control_app, CONTROL_PORT)):
        runner = web.AppRunner(app, access_log=None)
        await runner.setup()
        await web.TCPSite(runner, "127.0.0.1", port).start()
        runners.append(runner)
    log.info("gate up: 127.0.0.1:%s -> %s, control 127.0.0.1:%s, starts OPEN", PORT, UPSTREAM, CONTROL_PORT)
    try:
        await housekeeping()
    finally:
        for runner in runners:
            await runner.cleanup()
        await session.close()


if __name__ == "__main__":
    asyncio.run(main())
