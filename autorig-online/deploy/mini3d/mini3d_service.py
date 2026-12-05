"""Hunyuan3D-2mini on a farm box: the fast single-image 3D engine of the vehicle conveyor (owner 2026-10-17: «делай
мини-30, выбор моделей должен быть опцией во вьювере»; spec docs/vehicle-mini30-preview-spec-20261017.md in the MT repo).

R&D (handoff 2026-10-16_nvs-rnd-3d.md, 6 ground-truth cars): mini at 30 steps F@5 0.676 in ~15 s on a 3080 Ti, mini-turbo
(5 steps, FlashVDM) 0.666 in ~5 s; plan C's Hunyuan 2.1 0.66-0.80 in ~15 min on the farm queue.

    python mini3d_service.py --port 8990 --box raptor [--idle-unload 900] [--hf X:\\orbit\\nvs\\hf]

Runs under the box's Hunyuan3D-2 portable python (hy3dgen of Hunyuan3D-2, NOT the 2.1 hy3dshape), on 127.0.0.1 only;
the VPS reaches it through the box's SSH tunnel (deploy/vehicle/README.md). One job at a time on the GPU; one pipeline
resident (switching the model frees the other); the GPU is freed after --idle-unload idle seconds (the card is shared
with renders, ComfyUI and the LLM). Before a job the free VRAM is checked (`--min-free-mb`, the mini's peak ~4.6 GB at
octree 380): when short, an idle ComfyUI on the box is asked to free its cache once; still short -> 503 vram, the queue
tries later or another box. Seconds of every job -> logs/jobs.jsonl and /health.

    GET  /health                    {ok, box, models_array, loaded, busy, jobs, seconds_median {model: s}, vram_free_mb}
    POST /generate?model=M          body: the picture (PNG / JPEG bytes). Query: model hunyuan_mini30 | hunyuan_mini_turbo,
                                    steps, octree (64..512, default 380), faces (0 = no reduction, default 200000),
                                    seed (12345), floaters (1), vdm (1 = FlashVDM decoding). -> model/gltf-binary (untextured mesh, the preview);
                                    header X-Mini3d: the job's JSON (seconds per phase, faces, peak GB)
"""
from __future__ import annotations

import argparse
import io
import json
import os
import statistics
import sys
import threading
import time
import traceback
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

MODELS = {
    # id -> (HF subfolder of tencent/Hunyuan3D-2mini, default steps, flashvdm)
    "hunyuan_mini30": ("hunyuan3d-dit-v2-mini", 30, False),
    "hunyuan_mini_turbo": ("hunyuan3d-dit-v2-mini-turbo", 5, True),
}
STATE = {"lock": threading.Lock(), "pipe": None, "model": None, "rembg": None, "busy": False, "jobs": 0, "errors": 0,
         "last": None, "last_used": 0.0, "loads": 0, "idle_unload_s": 900.0, "seconds": {}, "box": "", "root": "",
         "min_free_mb": 5200, "comfy": "http://127.0.0.1:8289", "load_error": ""}


def _log(doc):
    print(json.dumps(doc, ensure_ascii=False), flush=True)
    try:
        with open(os.path.join(STATE["root"], "logs", "jobs.jsonl"), "a", encoding="utf-8") as fh:
            fh.write(json.dumps(doc, ensure_ascii=False) + "\n")
    except OSError:
        pass


def _vram_free_mb():
    """Free VRAM of the card; nvidia-smi until this process has a CUDA context (a /health probe never makes one)."""
    try:
        import torch
        if torch.cuda.is_initialized():
            free, _total = torch.cuda.mem_get_info()
            return int(free / 2**20)
    except Exception:                                     # noqa: BLE001
        pass
    try:
        import subprocess
        out = subprocess.run(["nvidia-smi", "--query-gpu=memory.free", "--format=csv,noheader,nounits"],
                             capture_output=True, text=True, timeout=8).stdout
        return int(float(out.split()[0]))
    except Exception:                                     # noqa: BLE001
        return None


def unload():
    import gc
    import torch
    STATE["pipe"], STATE["model"] = None, None
    gc.collect()
    torch.cuda.empty_cache()


def load(model, vdm=True):
    """The pipeline of `model` (the other one is freed first). Called under the lock. vdm: FlashVDM volume decoding
    (hierarchical, ~1 s instead of ~3 min of dense chunks at octree 380 on a shared 3080 Ti; R&D's mini-turbo used it)."""
    import torch
    from hy3dgen.shapegen import Hunyuan3DDiTFlowMatchingPipeline
    key = f"{model}:{int(bool(vdm))}"
    if STATE["model"] == key and STATE["pipe"] is not None:
        return 0.0
    if STATE["pipe"] is not None:
        unload()
    sub = MODELS[model][0]
    t = time.time()
    p = Hunyuan3DDiTFlowMatchingPipeline.from_pretrained("tencent/Hunyuan3D-2mini", subfolder=sub, use_safetensors=True,
                                                         variant="fp16", device="cuda")
    if vdm:
        p.enable_flashvdm()
    STATE["pipe"], STATE["model"] = p, key
    STATE["loads"] += 1
    return round(time.time() - t, 1)


def _comfy_free():
    """Ask the box's ComfyUI to drop its cached models, only when its queue is empty (never under a render)."""
    try:
        q = json.loads(urllib.request.urlopen(STATE["comfy"] + "/queue", timeout=4).read())
        if q.get("queue_running") or q.get("queue_pending"):
            return "comfy busy"
        req = urllib.request.Request(STATE["comfy"] + "/free", data=b'{"unload_models": true, "free_memory": true}',
                                     headers={"Content-Type": "application/json"}, method="POST")
        urllib.request.urlopen(req, timeout=6).read()
        time.sleep(2)
        return "comfy freed"
    except Exception as exc:                              # noqa: BLE001
        return f"comfy: {exc}"[:80]


def generate(data, q):
    import torch
    import trimesh  # noqa: F401  (the pipeline returns trimesh meshes)
    from PIL import Image
    from hy3dgen.rembg import BackgroundRemover
    from hy3dgen.shapegen import DegenerateFaceRemover, FaceReducer, FloaterRemover
    model = q.get("model") or "hunyuan_mini30"
    if model not in MODELS:
        raise ValueError(f"model must be one of {sorted(MODELS)}")
    steps = int(q.get("steps") or MODELS[model][1])
    octree = int(q.get("octree") or 380)
    faces = int(q.get("faces") if q.get("faces") not in (None, "") else 200000)
    seed = int(q.get("seed") or 12345)
    vdm = str(q.get("vdm", "1")) != "0"
    if not (1 <= steps <= 100 and 64 <= octree <= 512 and 0 <= faces <= 5_000_000):
        raise ValueError("steps 1..100, octree 64..512, faces 0..5000000")
    t0 = time.time()
    row = {"model": model, "steps": steps, "octree": octree, "faces_target": faces, "vdm": vdm, "box": STATE["box"]}
    resident = STATE["pipe"] is not None
    free = _vram_free_mb()
    need = STATE["min_free_mb"] - (1800 if resident else 0)          # the resident pipeline already holds its weights
    if free is not None and free < need:
        row["comfy"] = _comfy_free()
        free = _vram_free_mb()
        if free is not None and free < need:
            raise MemoryError(f"vram {free} MB free < {need} MB")
    row["vram_free_mb"] = free
    im = Image.open(io.BytesIO(data))
    im.load()
    tp = time.time()
    if not (im.mode == "RGBA" and im.getchannel("A").getextrema()[0] < 250):
        if STATE["rembg"] is None:
            STATE["rembg"] = BackgroundRemover()
        im = STATE["rembg"](im.convert("RGB"))
    row["prep_s"] = round(time.time() - tp, 2)
    row["load_s"] = load(model, vdm)
    torch.cuda.reset_peak_memory_stats()
    tg = time.time()
    mesh = STATE["pipe"](image=im, num_inference_steps=steps, octree_resolution=octree, num_chunks=20000,
                         generator=torch.manual_seed(seed), output_type="trimesh")[0]
    row["gen_s"] = round(time.time() - tg, 2)
    row["peak_gb"] = round(torch.cuda.max_memory_allocated() / 1e9, 2)
    row["faces_raw"] = int(len(mesh.faces))
    tr = time.time()
    if str(q.get("floaters", "1")) != "0":
        mesh = FloaterRemover()(mesh)
        mesh = DegenerateFaceRemover()(mesh)
    row["floaters_s"] = round(time.time() - tr, 2)
    if faces and len(mesh.faces) > faces:
        mesh = FaceReducer()(mesh, max_facenum=faces)
    row["post_s"] = round(time.time() - tr, 2)
    row["faces"] = int(len(mesh.faces))
    glb = mesh.export(file_type="glb")
    row["bytes"] = len(glb)
    row["seconds"] = round(time.time() - t0, 2)
    return glb, row


def _idle_watch():
    while True:
        time.sleep(15)
        lim = STATE["idle_unload_s"]
        if lim and STATE["pipe"] is not None and not STATE["busy"] and time.time() - STATE["last_used"] > lim:
            with STATE["lock"]:
                if STATE["pipe"] is not None and time.time() - STATE["last_used"] > lim:
                    unload()
                    _log({"unloaded": True, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})


class H(BaseHTTPRequestHandler):
    def _send(self, code, doc=None, body=None, ctype="application/json", extra=None):
        body = body if body is not None else json.dumps(doc, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        if urlsplit(self.path).path != "/health":
            return self._send(404, {"error": "not found"})
        med = {m: round(statistics.median(v), 1) for m, v in STATE["seconds"].items() if v}
        self._send(200, {"ok": True, "service": "mini3d", "box": STATE["box"], "models_array": sorted(MODELS),
                         "loaded": STATE["model"], "busy": STATE["busy"], "jobs": STATE["jobs"],
                         "errors": STATE["errors"], "loads": STATE["loads"], "seconds_median": med,
                         "last": STATE["last"], "vram_free_mb": _vram_free_mb(),
                         "idle_unload_s": STATE["idle_unload_s"], "min_free_mb": STATE["min_free_mb"]})

    def do_POST(self):
        u = urlsplit(self.path)
        if u.path != "/generate":
            return self._send(404, {"error": "not found"})
        q = {k: v[-1] for k, v in parse_qs(u.query).items()}
        n = int(self.headers.get("Content-Length") or 0)
        if not (0 < n <= 30_000_000):
            return self._send(400, {"error": "the picture (PNG / JPEG bytes, <= 30 MB) is the body"})
        data = self.rfile.read(n)
        if not STATE["lock"].acquire(timeout=float(q.get("wait") or 0)):
            return self._send(503, {"error": "busy", "loaded": STATE["model"]})
        STATE["busy"] = True
        try:
            glb, row = generate(data, q)
            STATE["jobs"] += 1
            STATE["seconds"].setdefault(row["model"], []).append(row["seconds"])
            STATE["seconds"][row["model"]] = STATE["seconds"][row["model"]][-50:]
            row["at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            STATE["last"] = row
            _log(row)
            self._send(200, body=glb, ctype="model/gltf-binary", extra={"X-Mini3d": json.dumps(row)})
        except MemoryError as exc:
            self._send(503, {"error": "vram", "detail": str(exc)})
        except ValueError as exc:
            self._send(400, {"error": str(exc)})
        except Exception as exc:                          # noqa: BLE001
            STATE["errors"] += 1
            _log({"error": repr(exc)[:400], "trace": traceback.format_exc()[-1500:]})
            try:
                import torch
                torch.cuda.empty_cache()
            except Exception:                             # noqa: BLE001
                pass
            self._send(500, {"error": repr(exc)[:300]})
        finally:
            STATE["busy"] = False
            STATE["last_used"] = time.time()
            STATE["lock"].release()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8990)
    ap.add_argument("--box", default=os.environ.get("COMPUTERNAME", "box").lower())
    ap.add_argument("--root", default=os.path.dirname(os.path.abspath(__file__)))
    ap.add_argument("--hunyuan", default=r"D:\AI\HY3D2\Hunyuan3D2_WinPortable\Hunyuan3D-2",
                    help="the Hunyuan3D-2 checkout (hy3dgen)")
    ap.add_argument("--hf", default=os.environ.get("HF_HOME", r"X:\orbit\nvs\hf"), help="HF_HOME with Hunyuan3D-2mini")
    ap.add_argument("--idle-unload", type=float, default=900.0)
    ap.add_argument("--min-free-mb", type=int, default=5200)
    ap.add_argument("--comfy", default="http://127.0.0.1:8289")
    a = ap.parse_args()
    os.environ["HF_HOME"] = a.hf
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    os.environ.setdefault("HY3DGEN_MODELS", os.path.join(a.hf, "hy3dgen"))   # absent: hy3dgen falls back to the HF cache
    sys.path.insert(0, a.hunyuan)
    os.chdir(a.hunyuan)
    os.makedirs(os.path.join(a.root, "logs"), exist_ok=True)
    STATE.update(box=a.box, root=a.root, idle_unload_s=max(0.0, a.idle_unload), min_free_mb=a.min_free_mb, comfy=a.comfy)
    try:                                                  # the last 50 seconds per model survive a restart
        with open(os.path.join(a.root, "logs", "jobs.jsonl"), encoding="utf-8") as fh:
            for line in fh.readlines()[-500:]:
                r = json.loads(line)
                if r.get("model") and r.get("seconds"):
                    STATE["seconds"].setdefault(r["model"], []).append(r["seconds"])
    except (OSError, ValueError):
        pass
    threading.Thread(target=_idle_watch, daemon=True).start()
    _log({"start": True, "box": a.box, "port": a.port, "models": sorted(MODELS)})
    ThreadingHTTPServer(("127.0.0.1", a.port), H).serve_forever()


if __name__ == "__main__":
    main()
