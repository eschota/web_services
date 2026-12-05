"""worker-4090 as a fleet 3D box: the converter API the site uses, on the local Hunyuan3D-2.1.

    GET  /api-converter-glb/server-status          503 while paused, full, or the GPU is held by other apps
    POST /api-converter-glb/generate-3d            {"image_url", "quality", "background_method", "seed"?}
    GET  /api-converter-glb/generate-3d/status/ID  {"status", "current_stage", "progress",
                                                    "elapsed_seconds", "output_urls": {"glb", "preview"}, "error"}
    GET  /healthz                                  unauthenticated liveness for the watchdog

Priority (owner, 2026-10-03: Hunyuan on the 4090 before the fleet's images and videos):
  * Routing. The site's /api/3dmodel sends a job to the node with the lowest queue_size+processing.
    This box reports its queue ROUTE_BIAS (2) lower than it is, so an idle 4090 (-2) or a 4090 with one
    job (-1) wins over an idle f7/f13/f12 (0); with two jobs it ties at 0 and f7 (listed first) wins.
    The 4090 makes a mesh in ~2-3 min where f7 needs 10-15, so a short queue here is still faster.
  * GPU. While a 3D job is queued or running, or Hunyuan is loaded, this adapter holds a lease on the
    local GPU gate (gate.py, 127.0.0.1:18778; renewed every 10 s, TTL 60 s). The gate then answers
    renderfin's /queue and /prompt with 423 gpu_leased, so renderfin sends no NEW image/video work to
    worker-4090 (it goes to other boxes or waits). A render already on the card finishes first; then
    ComfyUI is asked to unload its models (/free) and Hunyuan runs. When the 3D queue is empty and
    Hunyuan has idled out (IDLE_STOP_SECONDS) the lease is released and the card serves the farm again.
    A crashed adapter stops renewing: the lease expires within 60 s.
  * Owner first. While one of the owner's games runs (GAME_PROCESSES + games.txt; cs2 on 2026-10-03)
    3D jobs wait (up to HY_OWNER_WAIT, then "resubmit"), Hunyuan is stopped as soon as it is not
    generating (it holds ~30 GB of RAM), the lease is let go, and the box reports 503 so the site sends
    new jobs to f7/f12. A cold Hunyuan also needs HY_VRAM_FLOOR_GB of VRAM and HY_RAM_FLOOR_GB of RAM
    left by other apps (an RHH Unity capture holds ~18 GB VRAM / ~35 GB RAM). Nothing on the PC is ever
    killed except this adapter's own Hunyuan process. PAUSE next to this script refuses NEW 3D jobs
    (accepted ones finish); RESTART = finish the jobs in hand, exit, and let the watchdog start new code.

Results (GLB + a render of the mesh) are published to autorig.online/dev/api/scratch.
"""
from __future__ import annotations

import platform as _platform


def _no_wmi(*_args, **_kwargs):
    raise OSError("WMI disabled in this process")


# Python 3.12's platform module asks WMI for OS facts on first use, and WMI on this PC jams under memory
# pressure ("the call was cancelled"): a restart on 2026-10-03 03:52 sat 98 s before its first line. The
# fallbacks (sys.getwindowsversion, environment) are enough for everything imported here.
_platform._wmi_query = _no_wmi

import ctypes  # noqa: E402
import ctypes.wintypes  # noqa: E402
import json  # noqa: E402
import os  # noqa: E402
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
import urllib.request
import uuid
from pathlib import Path

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse

sys.path.insert(0, r"R:\AssetStore\LittleTiltConstructor\tools")
import hy_local as H  # noqa: E402  (PYTHON/BOOTSTRAP/PROJECT/env/free/wait_ready/alpha_concept/QUALITY/path_of)

HERE = Path(__file__).resolve().parent
TOKEN = (HERE / "token.txt").read_text().strip()
WORK = HERE / "jobs"
CACHE = WORK / "cache"
INDEX = WORK / "index.json"
HY_LOG = HERE / "hunyuan-server.log"
PAUSE_FILE = HERE / "PAUSE"
COMFY = "http://127.0.0.1:8988"
GATE = "http://127.0.0.1:18778"
PORT = 18777
# Not hy_local's 18099: LittleTiltConstructor's runner starts its own Hunyuan there (and counts up).
HY_PORT = int(os.getenv("HY_ADAPTER_HY_PORT", "18199"))
SCRATCH = "https://autorig.online/dev/api/scratch"
LEASE_OWNER = "hy3d-adapter"
LEASE_TTL = 60
IDLE_STOP_SECONDS = int(os.getenv("HY_ADAPTER_IDLE_STOP", "300"))
ROUTE_BIAS = int(os.getenv("HY_ADAPTER_ROUTE_BIAS", "2"))
MAX_ACCEPTED = int(os.getenv("HY_ADAPTER_MAX_JOBS", "3"))
VRAM_FLOOR_GB = float(os.getenv("HY_VRAM_FLOOR_GB", "10"))
DRAIN_WAIT_SECONDS = int(os.getenv("HY_DRAIN_WAIT", "1800"))
GEN_TIMEOUT_SECONDS = int(os.getenv("HY_GEN_TIMEOUT", "1200"))
TERMINAL = ("Completed", "Failed")
DEFAULT_SEED = 1234

RESTART_FILE = HERE / "RESTART"
PROFILE_PATIENCE_SECONDS = int(os.getenv("HY_PROFILE_PATIENCE", "300"))

# Owner first (2026-10-03 03:35: the owner played cs2 while Hunyuan - mmgp profile 5, ~30 GB working set and
# ~50 GB committed - pushed free RAM to 1-3 GB). While a game runs, 3D waits, Hunyuan is stopped as soon as
# it is not generating, and the box reports busy so the site sends new jobs to f7/f12. A cold Hunyuan also
# needs HY_RAM_FLOOR_GB of available RAM (an RHH Unity capture can hold 35 GB). games.txt adds names.
GAME_PROCESSES = {n.strip().lower() for n in os.getenv(
    "HY_GAME_PROCESSES",
    "cs2.exe,dota2.exe,valorant-win64-shipping.exe,r5apex.exe,fortniteclient-win64-shipping.exe,tslgame.exe,"
    "gta5.exe,gta5_enhanced.exe,rdr2.exe,cyberpunk2077.exe,eldenring.exe,overwatch.exe,escapefromtarkov.exe,"
    "rustclient.exe,bf2042.exe,cod.exe,league of legends.exe,pathofexile.exe,pathofexilesteam.exe,"
    "starfield.exe,deadbydaylight-win64-shipping.exe,hl2.exe,csgo.exe").split(",") if n.strip()}
GAMES_FILE = HERE / "games.txt"
RAM_FLOOR_GB = float(os.getenv("HY_RAM_FLOOR_GB", "24"))
OWNER_WAIT_SECONDS = int(os.getenv("HY_OWNER_WAIT", "1500"))
# Degraded: other work on the PC (2026-10-03 05:00: a Unity presentation player, ffmpeg and Blender at 99.7 % CPU)
# squeezes Hunyuan to ~6 GiB resident and its steps from ~2 s to 13-36 s. Then the box stops attracting new jobs
# over an idle f7/f12 (the route bias is dropped) for HY_DEGRADED_FOR seconds; nothing on the PC is touched.
SLOW_GEN_SECONDS = int(os.getenv("HY_SLOW_GEN", "240"))
DEGRADED_SECONDS = int(os.getenv("HY_DEGRADED_FOR", "600"))

app = FastAPI()
jobs: dict[str, dict] = {}
work_ready = threading.Event()
lock = threading.RLock()
state = {"proc": None, "pid": None, "profile": "", "last_used": 0.0, "busy": None,
         "gate": {"mode": "unknown"}, "lease_held": False, "owner_wait": False, "generating": False}
_cache: dict[str, tuple[float, object]] = {}


# ----------------------------------------------------------------------------------------------- utils
def log(msg: str) -> None:
    line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    print(line, flush=True)
    path = HERE / "adapter.log"
    try:
        if path.is_file() and path.stat().st_size > 5_000_000:
            os.replace(path, HERE / "adapter.log.1")
    except OSError:
        pass
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(line + "\n")


def cached(key: str, ttl: float, fn):
    now = time.monotonic()
    hit = _cache.get(key)
    if hit and now - hit[0] < ttl:
        return hit[1]
    value = fn()
    _cache[key] = (now, value)
    return value


def http_json(url: str, body: dict | None = None, timeout: float = 5.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data, {"Content-Type": "application/json"} if data else {})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    return json.loads(raw) if raw else {}


def save_index() -> None:
    with lock:
        keep = sorted(jobs.values(), key=lambda j: j.get("created", 0))[-300:]
        tmp = INDEX.with_suffix(".tmp")
        tmp.write_text(json.dumps({j["id"]: j for j in keep}, indent=1), encoding="utf-8")
        os.replace(tmp, INDEX)


def update(job: dict, persist: bool = True, **fields) -> None:
    with lock:
        job.update(fields)
        if persist:
            save_index()


def active_jobs() -> list[dict]:
    with lock:
        return [j for j in jobs.values() if j["status"] not in TERMINAL]


# ----------------------------------------------------------------------------------------------- GPU side
def comfy_queue() -> dict:
    """ComfyUI's own queue on the card (direct, not through the gate)."""
    try:
        q = http_json(COMFY + "/queue", timeout=5)
        return {"reachable": True, "running": len(q.get("queue_running") or []),
                "pending": len(q.get("queue_pending") or [])}
    except Exception:
        return {"reachable": False, "running": 0, "pending": 0}


def comfy_free() -> None:
    if not comfy_queue()["reachable"]:
        return  # the render worker is not running: nothing to unload
    try:
        http_json(COMFY + "/free", {"unload_models": True, "free_memory": True}, timeout=20)
        log("ComfyUI /free: models unloaded")
    except Exception as exc:
        log(f"comfy /free failed: {type(exc).__name__}: {exc}")


def vram() -> dict:
    """{'total','used','free'} in GiB from nvidia-smi (WDDM gives no per-process numbers)."""
    def probe():
        try:
            out = subprocess.run(["nvidia-smi", "--query-gpu=memory.total,memory.used,memory.free",
                                  "--format=csv,noheader,nounits"], capture_output=True, text=True, timeout=10,
                                 creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)).stdout
            total, used, free = (float(x) / 1024 for x in out.strip().splitlines()[0].split(","))
            return {"total": round(total, 2), "used": round(used, 2), "free": round(free, 2)}
        except Exception:
            return {}
    return cached("vram", 5, probe)


class _PdhValue(ctypes.Structure):
    _fields_ = [("CStatus", ctypes.wintypes.DWORD), ("largeValue", ctypes.c_longlong)]


class _PdhItem(ctypes.Structure):
    _fields_ = [("szName", ctypes.wintypes.LPWSTR), ("FmtValue", _PdhValue)]


def _vram_by_pid() -> dict[int, int] | None:
    """Dedicated VRAM per process from the 'GPU Process Memory' counters (PDH, what Task Manager shows).
    torch's own counter is useless here: ComfyUI v0.37 allocates with cudaMallocAsync and reported 0.84 GiB
    while holding 12.9 GiB (2026-10-03 04:12), so the old check blamed ComfyUI's render on 'other apps'."""
    try:
        pdh = ctypes.WinDLL("pdh")
        for fn in ("PdhOpenQueryW", "PdhAddEnglishCounterW", "PdhCollectQueryData",
                   "PdhGetFormattedCounterArrayW", "PdhCloseQuery"):
            getattr(pdh, fn).restype = ctypes.c_long
        query = ctypes.wintypes.HANDLE()
        if pdh.PdhOpenQueryW(None, 0, ctypes.byref(query)) != 0:
            return None
        try:
            counter = ctypes.wintypes.HANDLE()
            if pdh.PdhAddEnglishCounterW(query, "\\GPU Process Memory(*)\\Dedicated Usage", 0,
                                         ctypes.byref(counter)) != 0 or pdh.PdhCollectQueryData(query) != 0:
                return None
            size, count = ctypes.wintypes.DWORD(0), ctypes.wintypes.DWORD(0)
            pdh.PdhGetFormattedCounterArrayW(counter, 0x400, ctypes.byref(size), ctypes.byref(count), None)
            buf = (ctypes.c_byte * size.value)()
            if pdh.PdhGetFormattedCounterArrayW(counter, 0x400, ctypes.byref(size), ctypes.byref(count), buf) != 0:
                return None
            items = ctypes.cast(buf, ctypes.POINTER(_PdhItem))
            usage: dict[int, int] = {}
            for i in range(count.value):
                m = re.match(r"pid_(\d+)_", items[i].szName or "")
                if m:
                    usage[int(m.group(1))] = usage.get(int(m.group(1)), 0) + int(items[i].FmtValue.largeValue)
            return usage
        finally:
            pdh.PdhCloseQuery(query)
    except Exception:
        return None


def vram_split() -> dict | None:
    """GiB held by ComfyUI, by our Hunyuan and by everything else (the owner's game, Unity, the desktop)."""
    def probe():
        usage = _vram_by_pid()
        v = vram()
        if usage is None or not v:
            return None
        comfy_pid = _listener_pid(8988)
        hy_pid = state["pid"] or (state["proc"].pid if state["proc"] is not None else None)
        comfy = usage.get(comfy_pid, 0) / 2 ** 30 if comfy_pid else 0.0
        hunyuan = usage.get(hy_pid, 0) / 2 ** 30 if hy_pid else 0.0
        others = max(0.0, sum(usage.values()) / 2 ** 30 - comfy - hunyuan)
        return {"total": v["total"], "comfy": round(comfy, 2), "hunyuan": round(hunyuan, 2), "others": round(others, 2)}
    return cached("vram_split", 10, probe)


def running_game() -> str:
    """Name of a running game process ('' = none). Built-in list + games.txt (one name per line)."""
    def probe():
        import psutil
        names = set(GAME_PROCESSES)
        try:
            if GAMES_FILE.is_file():
                names |= {line.strip().lower() for line in GAMES_FILE.read_text(encoding="utf-8").splitlines()
                          if line.strip() and not line.lstrip().startswith("#")}
        except OSError:
            pass
        for proc in psutil.process_iter(["name"]):
            name = proc.info.get("name") or ""
            if name.lower() in names:
                return name
        return ""
    return cached("game", 5, probe)


def owner_reason() -> str:
    game = running_game()
    return f"the owner is playing ({game})" if game else ""


def degraded() -> str:
    """Why this box is slow right now ('' = it is not): a mesh took or is taking > SLOW_GEN_SECONDS."""
    now = time.time()
    if state.get("slow_until", 0.0) > now:
        return state.get("slow_reason", "slow")
    started = state.get("gen_started") or 0.0
    if state["generating"] and started and now - started > SLOW_GEN_SECONDS:
        return f"the current mesh has taken {int(now - started)} s (the PC is busy with other work)"
    return ""


def comfy_rss_gb() -> float:
    """RAM held by the ComfyUI render worker: /free gives it back, so it is not counted against Hunyuan."""
    def probe():
        try:
            import psutil
            pid = _listener_pid(8988)
            return psutil.Process(pid).memory_info().rss / 2 ** 30 if pid else 0.0
        except Exception:
            return 0.0
    return cached("comfy_rss", 10, probe)


def ram_available_gb() -> float:
    import psutil
    return psutil.virtual_memory().available / 2 ** 30


def resources_reason() -> str:
    """For a cold start, after ComfyUI's /free: what the other apps leave is below Hunyuan's need."""
    v = vram()
    if v and v["free"] < VRAM_FLOOR_GB:
        split = vram_split() or {}
        comfy_holds = split.get("comfy", 0.0) > 2.0
        if comfy_holds and time.time() - state.get("last_refree", 0.0) > 60:
            state["last_refree"] = time.time()
            log(f"ComfyUI still holds {split['comfy']:.1f} GiB after /free; asking it again")
            comfy_free()
        holder = "ComfyUI has not released its memory yet" if comfy_holds else "another app holds the card"
        return f"{v['free']:.1f} GiB VRAM free, Hunyuan needs {VRAM_FLOOR_GB:.0f} ({holder})"
    ram = ram_available_gb()
    if ram < RAM_FLOOR_GB:
        return f"{ram:.1f} GiB RAM available, Hunyuan needs {RAM_FLOOR_GB:.0f} (another app holds the memory)"
    return ""


def gate_call(path: str, body: dict | None = None) -> dict | None:
    try:
        result = http_json(GATE + path, body, timeout=4)
        state["gate"] = {"mode": result.get("mode"), "comfy": result.get("comfy"), "at": time.time()}
        return result
    except Exception as exc:
        state["gate"] = {"mode": "unreachable", "error": type(exc).__name__, "at": time.time()}
        return None


def wants_gpu() -> bool:
    # A job that waits for the owner's game to end does not hold the card from the farm (status quo
    # for renders while the owner plays); it takes the lease again when it can actually run.
    return (bool(active_jobs()) and not state["owner_wait"]) or hunyuan_alive()


def lease_now() -> None:
    reason = f"{len(active_jobs())} 3D job(s), Hunyuan {'loaded' if hunyuan_alive() else 'not loaded'}"
    if gate_call("/lease", {"owner": LEASE_OWNER, "ttl": LEASE_TTL, "reason": reason}) is not None:
        if not state["lease_held"]:
            log(f"gate lease taken ({reason}): renderfin gets no new work on the 4090")
        state["lease_held"] = True


def lease_loop() -> None:
    while True:
        try:
            if wants_gpu():
                lease_now()
            elif state["lease_held"]:
                if gate_call("/release", {"owner": LEASE_OWNER}) is not None:
                    state["lease_held"] = False
                    log("gate lease released: the 4090 serves the farm's images and videos again")
            else:
                gate_call("/status")
        except Exception as exc:
            log(f"lease loop: {exc}")
        time.sleep(10)


# ----------------------------------------------------------------------------------------------- Hunyuan process
def _listener_pid(port: int) -> int | None:
    import psutil
    for conn in psutil.net_connections(kind="tcp"):
        if conn.laddr and conn.laddr.port == port and conn.status == psutil.CONN_LISTEN:
            return conn.pid
    return None


def _is_our_hunyuan(pid: int) -> dict | None:
    """The bootstrap command line this adapter (or hy_local) starts; None for anything else."""
    import psutil
    try:
        cmd = psutil.Process(pid).cmdline()
    except Exception:
        return None
    joined = " ".join(cmd)
    # Only a Hunyuan this adapter started: its port AND its cache folder. Another tool's Hunyuan
    # (hy_local.py runs, other agents) is never adopted, so it is never idle-stopped from here.
    if "hunyuan3d_runtime_bootstrap.py" not in joined or f"--port {HY_PORT}" not in joined \
            or str(CACHE).lower() not in joined.lower():
        return None
    def arg(name):
        m = re.search(rf"--{name}\s+(\d+)", joined)
        return int(m.group(1)) if m else None
    shape = (arg("views"), arg("resolution"), arg("texture-size"))
    profile = next((n for n, p in H.QUALITY.items() if (p["views"], p["resolution"], p["texture_size"]) == shape), "")
    return {"profile": profile, "cmd": joined}


def hunyuan_alive() -> bool:
    proc = state["proc"]
    if proc is not None:
        if proc.poll() is None:
            return True
        state["proc"] = None
        state["pid"] = None
        log(f"Hunyuan process exited (code {proc.returncode})")
        return False
    pid = state["pid"]
    if pid:
        # Identity was checked once at adoption; afterwards the pid plus its creation time is enough (reading
        # the command line of a 50 GB, mostly paged-out process on every probe is not).
        import psutil
        try:
            if psutil.Process(pid).create_time() == state.get("pid_ctime"):
                return True
        except psutil.Error:
            pass
        state["pid"] = None
    return False


def stop_hunyuan(why: str) -> None:
    pid = state["pid"] or (state["proc"].pid if state["proc"] is not None else None)
    if pid:
        log(f"stopping Hunyuan (pid {pid}): {why}")
        subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True,
                       creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    state["proc"] = None
    state["pid"] = None
    state["profile"] = ""
    # taskkill returns before the process lets go of its port; a start in that gap re-adopted the
    # dying server and failed the attempt (2026-10-03 03:18, a standard -> high switch).
    deadline = time.time() + 30
    while pid and time.time() < deadline and not H.free(HY_PORT):
        time.sleep(0.5)


def adopt_orphan() -> None:
    """A Hunyuan left behind by a crashed adapter keeps its VRAM: adopt it so idle-stop frees it."""
    try:
        pid = _listener_pid(HY_PORT)
    except Exception:
        return
    if not pid:
        return
    info = _is_our_hunyuan(pid)
    if info:
        import psutil
        try:
            state["pid_ctime"] = psutil.Process(pid).create_time()
        except psutil.Error:
            return
        state["pid"] = pid
        state["profile"] = info["profile"]
        state["last_used"] = time.time()
        log(f"adopted a running Hunyuan (pid {pid}, profile {info['profile'] or '?'}); idle-stop applies")
    else:
        log(f"port {HY_PORT} belongs to another program (pid {pid}); it is left alone")


def start_hunyuan(profile_name: str) -> None:
    profile = H.QUALITY[profile_name]
    CACHE.mkdir(parents=True, exist_ok=True)
    try:
        if HY_LOG.is_file() and HY_LOG.stat().st_size > 20_000_000:
            os.replace(HY_LOG, HY_LOG.with_suffix(".log.1"))
    except OSError:
        pass
    cmd = [str(H.PYTHON), "-u", str(H.BOOTSTRAP), "--source", str(H.PROJECT / "gradio_app.py"),
           "--views", str(profile["views"]), "--resolution", str(profile["resolution"]),
           "--texture-size", str(profile["texture_size"]), "--port", str(HY_PORT), "--cache-path", str(CACHE)]
    logfile = HY_LOG.open("a", encoding="utf-8", errors="replace")
    logfile.write(f"\n=== {time.strftime('%Y-%m-%d %H:%M:%S')} {' '.join(cmd)}\n")
    logfile.flush()
    proc = subprocess.Popen(cmd, cwd=str(H.PROJECT), env=H.env(), stdout=logfile, stderr=subprocess.STDOUT,
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    state["proc"], state["pid"], state["profile"] = proc, None, profile_name
    t0 = time.time()
    H.wait_ready(HY_PORT, proc, timeout=900)
    log(f"Hunyuan ready ({profile_name}, pid {proc.pid}) in {time.time() - t0:.0f}s")


def ensure_hunyuan(job: dict, profile_name: str) -> None:
    if hunyuan_alive() and state["profile"] == profile_name:
        return
    if hunyuan_alive():
        stop_hunyuan(f"profile {state['profile'] or '?'} -> {profile_name}")
    update(job, status="LoadingModels", current_stage="LoadingModels", progress=15)
    if not H.free(HY_PORT):
        adopt_orphan()
        if hunyuan_alive() and state["profile"] == profile_name:
            return
        if hunyuan_alive():
            stop_hunyuan(f"adopted profile {state['profile'] or '?'} -> {profile_name}")
        if not H.free(HY_PORT):
            raise RuntimeError(f"port {HY_PORT} is taken by another program; Hunyuan cannot start")
    comfy_free()
    log("starting Hunyuan")
    start_hunyuan(profile_name)


def hy_log_size() -> int:
    try:
        return HY_LOG.stat().st_size
    except OSError:
        return 0


def hy_log_since(offset: int, limit: int = 60_000) -> str:
    try:
        with HY_LOG.open("rb") as fh:
            fh.seek(offset)
            return fh.read(limit).decode("utf-8", "replace")
    except OSError:
        return ""


def hy_log_tail(offset: int) -> str:
    """The interesting lines of the Hunyuan server log since this attempt began (its stderr included)."""
    noise = re.compile(r"it/s\]|s/it\]|Diffusion Sampling|Volume Decoding|INFO: +127\.0\.0\.1|^\s*$")
    lines = [l for l in hy_log_since(offset).splitlines() if not noise.search(l)]
    return "\n".join(lines[-40:])


# ----------------------------------------------------------------------------------------------- job pipeline
def publish(path: Path) -> str:
    boundary = uuid.uuid4().hex
    data = path.read_bytes()
    body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{path.name}\"\r\n"
            f"Content-Type: application/octet-stream\r\n\r\n").encode() + data + f"\r\n--{boundary}--\r\n".encode()
    last = None
    for attempt in range(3):
        try:
            req = urllib.request.Request(SCRATCH, body, {"Content-Type": f"multipart/form-data; boundary={boundary}"})
            return json.load(urllib.request.urlopen(req, timeout=300))["url"]
        except Exception as exc:
            last = exc
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"publishing {path.name} failed: {last}")


def strip_ground(path_in, path_out):
    """Drop a flat ground slab the background cut left under the feet (2026-09-27)."""
    import numpy as np
    import trimesh
    scene = trimesh.load(path_in)
    geoms = scene.geometry if hasattr(scene, "geometry") else {"m": scene}
    removed = 0
    for name, g in geoms.items():
        height = float(np.ptp(g.vertices[:, 1])) or 1.0
        span = float(max(np.ptp(g.vertices[:, 0]), np.ptp(g.vertices[:, 2]))) or 1.0
        labels = trimesh.graph.connected_component_labels(g.face_adjacency, node_count=len(g.faces))
        keep = np.ones(len(g.faces), bool)
        for lab in np.unique(labels):
            faces = np.where(labels == lab)[0]
            v = g.vertices[np.unique(g.faces[faces])]
            ext = np.ptp(v, axis=0)
            if ext[1] < 0.03 * height and max(ext[0], ext[2]) > 0.5 * span:
                keep[faces] = False
        if not keep.all():
            removed += int((~keep).sum())
            g.update_faces(keep); g.remove_unreferenced_vertices()
    (scene if hasattr(scene, "geometry") else geoms["m"]).export(path_out)
    return removed


def render_preview(glb: Path, out: Path) -> None:
    """A lit front three-quarter render of the mesh itself (vertex colours / texture)."""
    import numpy as np
    import trimesh
    from PIL import Image, ImageDraw
    mesh = trimesh.load(str(glb), force="mesh")
    try:
        colours = mesh.visual.to_color().vertex_colors[:, :3].astype(float)
    except Exception:
        colours = np.full((len(mesh.vertices), 3), 190.0)
    a = np.radians(30)
    rot = np.array([[np.cos(a), 0, np.sin(a)], [0, 1, 0], [-np.sin(a), 0, np.cos(a)]])
    v = (mesh.vertices - mesh.bounds.mean(axis=0)) @ rot.T
    v = v - (v.max(axis=0) + v.min(axis=0)) / 2
    n = mesh.vertex_normals @ rot.T
    light = np.array([0.3, 0.5, 0.8]); light /= np.linalg.norm(light)
    shade = np.clip(n @ light, 0, 1) * 0.7 + 0.3
    W = Hh = 768
    s = 0.82 * Hh / max(np.ptp(v[:, 0]), np.ptp(v[:, 1]))
    canvas = Image.fromarray(np.full((Hh, W, 3), 245, np.uint8))
    draw = ImageDraw.Draw(canvas)
    tri = v[mesh.faces]
    col = (colours[mesh.faces].mean(axis=1) * shade[mesh.faces].mean(axis=1)[:, None]).clip(0, 255)
    for i in np.argsort(tri[:, :, 2].mean(axis=1)):
        draw.polygon([(p[0] * s + W / 2, Hh / 2 - p[1] * s) for p in tri[i]], fill=tuple(int(c) for c in col[i]))
    canvas.save(out)


def prepare_reference(job: dict, folder: Path) -> Path:
    from PIL import Image
    import numpy as np
    raw = folder.parent / "source"
    with urllib.request.urlopen(job["image_url"], timeout=120) as resp:
        raw.write_bytes(resp.read())
    with Image.open(raw) as im:
        # An RGBA file only counts as already cut when a real share of it is transparent; a few clear
        # pixels on an opaque backdrop is not a cut-out (that shipped a slab on 2026-09-27).
        keep_alpha = im.mode in ("RGBA", "LA") and float((np.asarray(im.getchannel("A")) < 16).mean()) > 0.05
        im = im.convert("RGBA" if keep_alpha else "RGB")
        scale = max(1, int(1024 / max(im.size)))
        if scale > 1:
            im = im.resize((im.width * scale, im.height * scale), Image.LANCZOS)
        im.save(folder / "concept.png")
    if keep_alpha or job["background_method"] == "none":
        return folder / "concept.png"
    return H.alpha_concept(folder)


def wait_for_gpu(job: dict) -> None:
    """Wait until Hunyuan may run: no game of the owner's, the farm render on the card finished (gate
    held), ComfyUI's models unloaded, and - for a cold start - enough VRAM and RAM left by other apps.
    Nothing on the PC is ever killed except this adapter's own Hunyuan. PAUSE does not apply here: it
    refuses NEW jobs only (failing an accepted one cost the Patient agent a job on 2026-10-03 03:23)."""
    t0 = time.time()
    noted, freed = "", False
    try:
        while True:
            why = owner_reason()
            if why:
                state["owner_wait"] = True
                if hunyuan_alive():
                    stop_hunyuan(f"{why}: giving the PC's memory back until the game ends")
            else:
                state["owner_wait"] = False
                lease_now()
                comfy = comfy_queue()
                if comfy["running"] or comfy["pending"]:
                    why = (f"finishing the farm render already on the card ({comfy['running']} running, "
                           f"{comfy['pending']} pending)")
                else:
                    if not freed:
                        comfy_free()
                        freed = True
                    if hunyuan_alive():
                        break
                    why = resources_reason()
                    if not why:
                        break
            if why != noted:
                log(f"{job['id']}: waiting - {why}; nothing on the PC is killed")
                noted = why
            update(job, persist=False, status="WaitingForGPU", current_stage="WaitingForGPU", progress=10, note=why)
            limit = DRAIN_WAIT_SECONDS if why.startswith("finishing the farm render") else OWNER_WAIT_SECONDS
            if time.time() - t0 > limit:
                raise RuntimeError(f"waited {int(time.time() - t0) // 60} min ({why}); resubmit - another box "
                                   "will take it")
            time.sleep(10)
            for key in ("vram", "game", "vram_split"):
                _cache.pop(key, None)
    finally:
        state["owner_wait"] = False
    if noted:
        log(f"{job['id']}: GPU free after {time.time() - t0:.0f}s of waiting")
    job["wait_seconds"] = round(time.time() - t0, 1)


def generate(job: dict, reference: Path, profile_name: str, seed: int) -> str:
    from gradio_client import Client, handle_file
    profile = H.QUALITY[profile_name]
    offset = hy_log_size()
    state["gen_started"] = time.time()
    update(job, status="GeneratingShape", current_stage="GeneratingShape", progress=30)
    started = time.time()
    done = threading.Event()

    def read_stage():
        text = hy_log_since(offset)
        if "HY3D_STAGE GeneratingPBR" in text and job["status"] == "GeneratingShape":
            update(job, status="GeneratingPBR", current_stage="GeneratingPBR", progress=60)
        m = re.search(r"Shape generation takes ([\d.]+) seconds", text)
        if m:
            job["shape_seconds"] = round(float(m.group(1)), 1)
        m = re.search(r"Texture Generation takes ([\d.]+) seconds", text)
        if m:
            job["texture_seconds"] = round(float(m.group(1)), 1)

    def watch_stage():
        while not done.wait(2):
            read_stage()
        read_stage()  # the texture line lands just as the call returns

    watcher = threading.Thread(target=watch_stage, daemon=True)
    watcher.start()
    try:
        client = Client(f"http://127.0.0.1:{HY_PORT}", verbose=False)
        handle = client.submit(handle_file(str(reference)), None, None, None, None,
                               profile["steps"], 7.5, seed, profile["octree"], False, 200000, False,
                               api_name="/generation_all")
        try:
            result = handle.result(timeout=GEN_TIMEOUT_SECONDS)
        except TimeoutError:
            stop_hunyuan(f"generation exceeded {GEN_TIMEOUT_SECONDS}s")
            raise RuntimeError(f"Hunyuan did not finish within {GEN_TIMEOUT_SECONDS // 60} min")
    finally:
        done.set()
        watcher.join(timeout=5)
    values = result if isinstance(result, (list, tuple)) else [result]
    glb = next((p for p in (H.path_of(v) for v in values) if p.lower().endswith(".glb") and Path(p).is_file()), "")
    if not glb:
        # gradio_client hands back its own download of the file; the app writes the original into its
        # cache folder for this run.
        made = [p for p in CACHE.rglob("textured_mesh.glb") if p.stat().st_mtime >= started - 1]
        glb = str(max(made, key=lambda p: p.stat().st_mtime)) if made else ""
    if not glb:
        summary = [H.path_of(v)[-120:] or type(v).__name__ for v in values]
        raise RuntimeError(f"Hunyuan returned no textured GLB (outputs: {summary})")
    job["gen_seconds"] = round(time.time() - started, 1)
    if job["gen_seconds"] > SLOW_GEN_SECONDS:
        state["slow_until"] = time.time() + DEGRADED_SECONDS
        state["slow_reason"] = f"the last mesh took {job['gen_seconds']:.0f} s (the PC is busy with other work)"
        log(f"degraded for {DEGRADED_SECONDS // 60} min: {state['slow_reason']}; route bias off, idle f7/f12 win")
    return glb


def run_job(job_id: str) -> None:
    job = jobs[job_id]
    t0 = time.time()
    folder = WORK / job_id / "el"
    folder.mkdir(parents=True, exist_ok=True)
    with lock:
        state["busy"] = job_id
    try:
        update(job, status="Downloading", current_stage="Downloading", progress=5, started=t0)
        reference = prepare_reference(job, folder)
        profile_name = job["quality"] if job["quality"] in H.QUALITY else "standard"
        wait_for_gpu(job)
        glb, failures = "", []
        for attempt in (1, 2):
            seed = (job["seed"] + (attempt - 1) * 1000) & 0x7FFFFFFF
            job["attempts"] = attempt
            offset = hy_log_size()
            try:
                state["generating"] = True
                ensure_hunyuan(job, profile_name)
                glb = generate(job, reference, profile_name, seed)
                break
            except Exception as exc:
                failures.append(str(exc)[:300])
                log(f"{job_id} attempt {attempt} (seed {seed}) FAILED: {exc}\n"
                    f"--- Hunyuan server log since the attempt began ---\n{hy_log_tail(offset)}\n---")
                if not hunyuan_alive():
                    stop_hunyuan("it died during the attempt")
                if attempt == 1:
                    log(f"{job_id}: retrying once with seed {(seed + 1000) & 0x7FFFFFFF}")
        state["generating"] = False
        if not glb:
            raise RuntimeError("; ".join(failures) + " (after 2 attempts)")
        out = folder.parent / "model.glb"
        out.write_bytes(Path(glb).read_bytes())
        try:
            removed = strip_ground(str(out), str(out))
            if removed:
                log(f"{job_id}: removed a {removed}-face ground slab")
        except Exception as exc:
            log(f"{job_id}: ground strip skipped: {exc}")
        update(job, status="Publishing", current_stage="Publishing", progress=90)
        preview = folder.parent / "preview.png"
        render_preview(out, preview)
        job["output_urls"] = {"glb": publish(out), "preview": publish(preview)}
        update(job, status="Completed", current_stage="Completed", progress=100, finished=time.time())
        log(f"{job_id} done in {time.time() - t0:.0f}s (wait {job.get('wait_seconds', 0)}s, gen "
            f"{job.get('gen_seconds')}s = shape {job.get('shape_seconds')}s + texture {job.get('texture_seconds')}s, "
            f"attempts {job['attempts']}): {job['output_urls']['glb']}")
    except Exception as exc:
        update(job, status="Failed", current_stage="Failed", error=str(exc)[:500], finished=time.time())
        log(f"{job_id} FAILED: {exc}\n{traceback.format_exc()}")
    finally:
        state["generating"] = False
        job["elapsed_seconds"] = round(time.time() - job["created"], 1)
        with lock:
            state["busy"] = None
            state["last_used"] = time.time()
        save_index()


def profile_of(job: dict) -> str:
    return job["quality"] if job.get("quality") in H.QUALITY else "standard"


def next_job() -> str | None:
    """Oldest queued job, but one for the profile Hunyuan already runs goes first while the oldest has
    waited less than PROFILE_PATIENCE_SECONDS: every profile switch costs a ~60 s reload."""
    with lock:
        queued = sorted((j for j in jobs.values() if j["status"] == "Queued"), key=lambda j: j["created"])
        if not queued:
            return None
        loaded = state["profile"] if hunyuan_alive() else ""
        if loaded and time.time() - queued[0]["created"] < PROFILE_PATIENCE_SECONDS:
            same = [j for j in queued if profile_of(j) == loaded]
            if same:
                return same[0]["id"]
        return queued[0]["id"]


def worker_loop() -> None:
    while True:
        job_id = next_job()
        if job_id is None:
            work_ready.wait(5)
            work_ready.clear()
            continue
        run_job(job_id)


def restart_watch() -> None:
    """RESTART next to this script = take no new job, finish the ones in hand, then exit; the watchdog
    (start.ps1, every minute) starts the new code, which adopts the running Hunyuan."""
    while True:
        time.sleep(5)
        if not RESTART_FILE.exists():
            continue
        with lock:
            if not active_jobs() and state["busy"] is None:
                log("RESTART flag and no 3D job in hand: exiting for the watchdog to start the new code")
                try:
                    RESTART_FILE.unlink()
                except OSError:
                    pass
                os._exit(0)


def idle_stopper() -> None:
    while True:
        time.sleep(15)
        try:
            with lock:
                if not hunyuan_alive() or state["generating"] or state["busy"] is not None:
                    continue
                game = owner_reason()
                if game:
                    stop_hunyuan(f"{game} and no 3D job running: giving the PC's memory back")
                elif not active_jobs() and time.time() - state["last_used"] > IDLE_STOP_SECONDS:
                    stop_hunyuan(f"idle {IDLE_STOP_SECONDS}s with no 3D work: freeing the 4090")
        except Exception as exc:
            log(f"idle stopper: {exc}")


def housekeeping() -> None:
    while True:
        time.sleep(600)
        try:
            now = time.time()
            for folder in WORK.iterdir():
                if folder.is_dir() and folder.name != "cache" and now - folder.stat().st_mtime > 24 * 3600:
                    shutil.rmtree(folder, ignore_errors=True)
            if CACHE.is_dir():
                for folder in CACHE.iterdir():
                    if folder.is_dir() and now - folder.stat().st_mtime > 6 * 3600:
                        shutil.rmtree(folder, ignore_errors=True)
        except Exception as exc:
            log(f"housekeeping: {exc}")


# ----------------------------------------------------------------------------------------------- API
def check(auth: str | None) -> None:
    if (auth or "") != f"Bearer {TOKEN}":
        raise HTTPException(status_code=401, detail="bad token")


# The request handlers never probe anything slow: on a loaded PC (85 % CPU, 09:06) spawning nvidia-smi, the PDH
# query and a process scan inside server-status made 3 of 20 site probes miss their 10 s timeout. A sampler thread
# refreshes this snapshot every SAMPLE_SECONDS; a snapshot older than a minute is ignored (never refuse on it).
SAMPLE_SECONDS = 8
SNAP: dict = {"at": 0.0}


def sample_once() -> None:
    for key in ("vram", "vram_split", "game", "comfy_rss"):
        _cache.pop(key, None)
    SNAP.update({"game": running_game(), "vram": vram(), "split": vram_split(),
                 "ram_for_hunyuan": round(ram_available_gb() + comfy_rss_gb(), 1), "at": time.time()})


def sampler_loop() -> None:
    while True:
        time.sleep(SAMPLE_SECONDS)
        try:
            sample_once()
        except Exception as exc:
            log(f"sampler: {exc}")


def refusal() -> str:
    """Why the box takes no NEW 3D job right now ('' = it does). Reads only the snapshot."""
    if PAUSE_FILE.exists():
        return "worker-4090 3D is paused by the owner"
    if RESTART_FILE.exists():
        return "worker-4090 3D adapter is restarting for an update; resubmit in a minute"
    if len(active_jobs()) >= MAX_ACCEPTED:
        return f"worker-4090 already holds {MAX_ACCEPTED} 3D jobs"
    snap = dict(SNAP)
    if time.time() - snap.get("at", 0.0) > 60:
        return ""
    if snap.get("game"):
        return f"the owner is playing ({snap['game']}): 3D goes to other boxes until the game ends"
    if not hunyuan_alive():
        split = snap.get("split")
        if split:
            available = split["total"] - split["others"]
            if available < VRAM_FLOOR_GB:
                return (f"the 4090 is busy with other apps ({available:.1f} GiB VRAM available, "
                        f"Hunyuan needs {VRAM_FLOOR_GB:.0f})")
        ram = snap.get("ram_for_hunyuan")
        if ram is not None and ram < RAM_FLOOR_GB:
            return f"the PC is short of memory ({ram:.0f} GiB available, Hunyuan needs {RAM_FLOOR_GB:.0f})"
    return ""


@app.get("/healthz")
def healthz():
    return {"ok": True, "jobs_active": len(active_jobs()), "hunyuan_loaded": hunyuan_alive(),
            "gate": state["gate"].get("mode"), "lease_held": state["lease_held"]}


@app.get("/api-converter-glb/server-status")
def server_status(authorization: str | None = Header(default=None)):
    check(authorization)
    active = active_jobs()
    running = 1 if state["busy"] else 0
    waiting = max(0, len(active) - running)
    why = refusal()
    if why:
        return JSONResponse(status_code=503, content={"busy": True, "reason": why, "retryable": True})
    # The site picks the lowest queue_size + processing; see ROUTE_BIAS in the module docstring. While degraded the
    # bias is dropped, so an idle f7/f12 (earlier in the site's file order) wins a tie.
    slow = degraded()
    bias = 0 if slow else ROUTE_BIAS
    return {"server": "worker-4090 hunyuan adapter", "maintenance": False,
            "tasks_summary": {"queue_size": waiting - bias, "processing": running, "pending": 0},
            "route_bias": bias, "degraded": slow, "jobs_running": running, "jobs_waiting": waiting,
            "accepting_hunyuan": True, "hunyuan_loaded": hunyuan_alive(),
            "processing_tasks": [{"task_id": j["id"], "workload_class": "hunyuan", "status": j["status"]}
                                 for j in active],
            "gpu_gate": state["gate"].get("mode"), "vram": SNAP.get("vram"), "vram_split": SNAP.get("split"),
            "sampled_seconds_ago": round(time.time() - SNAP.get("at", 0.0), 1)}


@app.post("/api-converter-glb/generate-3d")
def generate_3d(body: dict, authorization: str | None = Header(default=None)):
    check(authorization)
    why = refusal()
    if why:
        raise HTTPException(status_code=503, detail=why)
    url = str(body.get("image_url") or "").strip()
    if not url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="image_url required")
    try:
        seed = int(body.get("seed") or DEFAULT_SEED) & 0x7FFFFFFF
    except (TypeError, ValueError):
        seed = DEFAULT_SEED
    job_id = uuid.uuid4().hex
    job = {"id": job_id, "status": "Queued", "current_stage": "Queued", "progress": 0, "error": "",
           "image_url": url, "quality": str(body.get("quality") or "standard").lower(),
           "background_method": str(body.get("background_method") or "auto").lower(), "seed": seed,
           "output_urls": {}, "elapsed_seconds": 0.0, "created": time.time(), "attempts": 0}
    with lock:
        jobs[job_id] = job
        save_index()
    lease_now()
    work_ready.set()
    log(f"{job_id} accepted ({len(active_jobs())} active): {url}")
    return {"task_id": job_id, "status": "Queued"}


@app.get("/api-converter-glb/generate-3d/status/{job_id}")
def status(job_id: str, authorization: str | None = Header(default=None)):
    check(authorization)
    job = jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="no such task")
    out = {k: job.get(k) for k in ("status", "current_stage", "progress", "error", "output_urls", "elapsed_seconds",
                                   "attempts", "note")}
    out["node"] = "worker-4090"
    if job["status"] not in TERMINAL:
        out["elapsed_seconds"] = round(time.time() - job["created"], 1)
        if job["status"] == "Queued":
            ahead = [j for j in active_jobs() if j["created"] < job["created"]]
            out["queue_position"] = len(ahead)
    return out


def load_index() -> None:
    if not INDEX.is_file():
        return
    try:
        saved = json.loads(INDEX.read_text(encoding="utf-8"))
    except Exception as exc:
        log(f"job index unreadable ({exc}); starting empty")
        return
    lost = 0
    for job_id, job in saved.items():
        if job.get("status") not in TERMINAL:
            job.update(status="Failed", current_stage="Failed",
                       error="the worker-4090 adapter restarted during this job; resubmit")
            lost += 1
        jobs[job_id] = job
    if lost:
        log(f"{lost} unfinished job(s) from before the restart marked Failed (their callers resubmit)")


if __name__ == "__main__":
    import socket
    import uvicorn
    # A second copy must die before it touches the job index or adopts Hunyuan (2026-10-03: a
    # watchdog bug started duplicates that only failed later, at uvicorn's bind).
    with socket.socket() as probe:
        try:
            probe.bind(("127.0.0.1", PORT))
        except OSError:
            print(f"port {PORT} is taken: another adapter is running; exiting", flush=True)
            sys.exit(0)
    try:
        # Light process, answers probes with a 10 s timeout: when other work saturates the PC (05:37: Blender at
        # ~20 of 32 cores) healthz took 9 s at normal priority. Hunyuan keeps normal priority.
        import psutil
        psutil.Process().nice(psutil.ABOVE_NORMAL_PRIORITY_CLASS)
    except Exception:
        pass
    WORK.mkdir(parents=True, exist_ok=True)
    load_index()
    save_index()
    adopt_orphan()
    try:
        sample_once()
    except Exception as exc:
        log(f"first sample failed: {exc}")
    for target in (worker_loop, idle_stopper, lease_loop, housekeeping, restart_watch, sampler_loop):
        threading.Thread(target=target, daemon=True).start()
    log(f"adapter up on 127.0.0.1:{PORT} (route bias {ROUTE_BIAS}, max {MAX_ACCEPTED} jobs, idle stop "
        f"{IDLE_STOP_SECONDS}s, VRAM floor {VRAM_FLOOR_GB} GiB)")
    uvicorn.run(app, host="127.0.0.1", port=PORT, log_level="warning")
