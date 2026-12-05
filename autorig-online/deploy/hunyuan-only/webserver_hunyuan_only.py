"""Minimal Hunyuan3D-only HTTP worker for nodes without the legacy DCC stack."""

from __future__ import annotations

import argparse
import ctypes
import json
import logging
import os
import queue
import socket
import threading
import time
import traceback
import uuid
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Dict, Optional

import psutil
from flask import Flask, jsonify, request, send_from_directory

from converter_build import SERVER_VERSION, capability_payload
from hunyuan3d_adapter import (
    ACTIVE_STATES,
    Hunyuan3DAdapter,
    HunyuanConfig,
    HunyuanRequestError,
    HunyuanRuntimeError,
    validate_bearer_header,
    validate_generation_payload,
    validate_public_image_url,
)
from gpu_lease import GpuLeaseBusy, GpuLeaseClient, GpuLeaseError
from converter_preemption import (
    STATUS_PREEMPTED,
    STATUS_PREEMPTING,
    TaskPreempted,
    begin_stopping,
    control_payload,
    initialize_task_control,
    mark_preempted,
    mark_preempted_artifacts,
    mark_completed,
    mark_failed,
    preemption_requested,
    raise_if_preempted,
    request_preemption,
)


LOGGER = logging.getLogger("hunyuan_only")
PROCESS_BOOT_ID = uuid.uuid4().hex
PROCESS_STARTED_AT = time.time()
MAX_CONCURRENT_TASKS = 1
PUBLISHED_FILES = {
    "model.glb",
    "model_high_textured.fbx",
    "model_high_vertex_pbr.glb",
    "model_high_vertex_pbr.fbx",
    "model_mid_vertex_pbr_10k.glb",
    "model_mid_vertex_pbr_10k.fbx",
    "model_low_vertex_pbr_1k.glb",
    "model_low_vertex_pbr_1k.fbx",
    "preview_front.png",
    "preview_three_quarter.png",
    "preview_right.png",
    "preview_back.png",
    "preview_left.png",
    "generation_report.json",
}


def _env_bool(name: str, default: str = "0") -> bool:
    return str(os.getenv(name, default) or "").strip().lower() in {"1", "true", "yes", "on"}


def _resolve_blender_path() -> str:
    configured = str(os.getenv("HUNYUAN_BLENDER_PATH") or "").strip().strip('"')
    candidates = [
        configured,
        r"C:\Program Files\Blender Foundation\Blender 5.1\blender.exe",
        r"C:\Program Files\Blender Foundation\Blender 4.3\blender.exe",
        r"C:\Program Files\Blender Foundation\Blender 4.2\blender.exe",
        os.path.join(str(os.getenv("HUNYUAN_RUNTIME_ROOT") or ""), "blender", "blender.exe"),
    ]
    return next((os.path.normpath(path) for path in candidates if path and os.path.isfile(path)), configured)


def _default_public_storage() -> str:
    return os.path.normpath(
        os.getenv("HUNYUAN_PUBLIC_STORAGE_PATH", r"C:\NDLWebServerBuild\wwwroot\converter\glb")
    )


@dataclass
class HunyuanOnlyTask:
    task_id: str
    status: str
    image_url: str
    seed: int
    quality: str
    background_method: str
    public_base_url: str
    progress: int = 0
    created_at: float = 0.0
    started_at: Optional[float] = None
    completed_at: Optional[float] = None
    error: Optional[str] = None
    output_urls: Optional[Dict[str, object]] = None
    backend_task_id: str = ""
    queue_class: str = "interactive"
    preemption_state: str = "none"
    preemption_request_id: str = ""
    cancel_requested_at: Optional[float] = None
    current_stage: str = "queued"
    lease_owner: Optional[str] = None

    def to_dict(self) -> dict:
        payload = asdict(self)
        payload.pop("public_base_url", None)
        now = time.time()
        payload["elapsed_seconds"] = (
            max(0.0, (self.completed_at or now) - self.started_at) if self.started_at else 0.0
        )
        return payload


class HunyuanOnlyService:
    def __init__(
        self,
        adapter: Hunyuan3DAdapter,
        public_storage: str,
        state_path: str,
        maintenance_path: str,
        lease_client: Optional[GpuLeaseClient] = None,
        start_worker: bool = True,
    ):
        self.adapter = adapter
        self.public_storage = os.path.abspath(public_storage)
        self.state_path = os.path.abspath(state_path)
        self.maintenance_path = os.path.abspath(maintenance_path)
        self.lease_client = lease_client or GpuLeaseClient()
        self.tasks: Dict[str, HunyuanOnlyTask] = {}
        self.task_queue: queue.Queue[str] = queue.Queue()
        self.lock = threading.RLock()
        self.active_task: Optional[str] = None
        self.admission_owner: Optional[str] = None
        os.makedirs(self.public_storage, exist_ok=True)
        os.makedirs(os.path.dirname(self.state_path), exist_ok=True)
        self._load_state()
        if start_worker:
            threading.Thread(target=self._worker_loop, daemon=True, name="HunyuanOnlyQueue").start()

    def maintenance_active(self) -> bool:
        return os.path.exists(self.maintenance_path)

    def reserve_admission(self, owner: str) -> bool:
        with self.lock:
            if self.active_task or self.admission_owner or self.queue_size():
                return False
            self.admission_owner = owner
            return True

    def cancel_admission(self, owner: str) -> None:
        with self.lock:
            if self.admission_owner == owner:
                self.admission_owner = None

    def accepting_hunyuan(self) -> bool:
        with self.lock:
            return not self.active_task and not self.admission_owner and self.queue_size() == 0

    def submit(
        self,
        payload: dict,
        public_base_url: str,
        *,
        task_id: Optional[str] = None,
    ) -> HunyuanOnlyTask:
        task_id = task_id or str(uuid.uuid4())
        task = HunyuanOnlyTask(
            task_id=task_id,
            status="Pending",
            image_url=str(payload["image_url"]),
            seed=int(payload["seed"]),
            quality=str(payload["quality"]),
            background_method=str(payload["background_method"]),
            public_base_url=public_base_url.rstrip("/"),
            created_at=time.time(),
            lease_owner=task_id if self.lease_client.enabled else None,
        )
        initialize_task_control(
            task,
            backend_task_id=payload.get("backend_task_id"),
            queue_class=payload.get("queue_class"),
        )
        with self.lock:
            if self.admission_owner and self.admission_owner != task_id:
                raise RuntimeError("worker admission is owned by another task")
            self.tasks[task.task_id] = task
            self.admission_owner = None
            self._save_state_locked()
        self.task_queue.put(task.task_id)
        return task

    def get(self, task_id: str) -> Optional[HunyuanOnlyTask]:
        with self.lock:
            return self.tasks.get(task_id)

    def queue_size(self) -> int:
        with self.lock:
            return sum(1 for task in self.tasks.values() if task.status == "Pending")

    def preempt(self, task_id: str, backend_task_id: str, request_id: str) -> tuple[Optional[HunyuanOnlyTask], str]:
        release_owner = None
        with self.lock:
            task = self.tasks.get(task_id)
            if task is None:
                return None, "not_found"
            if task.status == "Completed":
                return task, "task_already_completed"
            if task.status == STATUS_PREEMPTED:
                return task, "already_preempted"
            accepted, reason = request_preemption(
                task,
                backend_task_id=backend_task_id,
                request_id=request_id,
            )
            if not accepted:
                return task, reason
            running = self.active_task == task_id
            if running:
                stopping, stop_reason = begin_stopping(task)
                if not stopping:
                    return task, stop_reason
            else:
                if mark_preempted(
                    task, detail="collection Hunyuan recalled before execution"
                ):
                    mark_preempted_artifacts(
                        task, os.path.join(self.public_storage, task.task_id)
                    )
                    release_owner = task.lease_owner
            self._save_state_locked()
        if release_owner:
            try:
                self.lease_client.release(release_owner)
            except GpuLeaseError:
                LOGGER.exception(
                    "Failed to release GPU lease for preempted task %s", task_id
                )
        if running:
            threading.Thread(
                target=self._finish_preemption,
                args=(task_id,),
                daemon=True,
                name=f"Preempt-{task_id[:8]}",
            ).start()
        return task, reason

    def _finish_preemption(self, task_id: str) -> None:
        overall_deadline = time.monotonic() + 58.0
        graceful_deadline = time.monotonic() + 40.0
        while time.monotonic() < graceful_deadline:
            with self.lock:
                task = self.tasks.get(task_id)
                status = task.status if task else ""
            if status in {"Completed", STATUS_PREEMPTED}:
                return
            time.sleep(0.5)
        self.adapter.cancel_active(task_id)
        while time.monotonic() < overall_deadline:
            with self.lock:
                task = self.tasks.get(task_id)
                status = task.status if task else ""
                running = self.active_task == task_id
            if status in {"Completed", STATUS_PREEMPTED} or not running:
                return
            time.sleep(0.25)
        LOGGER.error("Hunyuan-only preemption deadline expired for %s", task_id)

    def _worker_loop(self) -> None:
        while True:
            task_id = self.task_queue.get()
            try:
                self._run_task(task_id)
            except Exception:
                LOGGER.exception("Unhandled Hunyuan-only queue failure for %s", task_id)
            finally:
                self.task_queue.task_done()

    def _run_task(self, task_id: str) -> None:
        with self.lock:
            task = self.tasks.get(task_id)
            if task is None or task.status != "Pending":
                return
            task.status = "Downloading"
            task.progress = 5
            task.started_at = time.time()
            task._runner_active = True
            self.active_task = task_id
            self._save_state_locked()

        def on_stage(stage: str, progress: int) -> None:
            raise_if_preempted(task)
            with self.lock:
                task.status = stage
                task.current_stage = stage
                task.progress = int(progress)
                self._save_state_locked()

        output_dir = os.path.join(self.public_storage, task.task_id)
        task_public_url = task.public_base_url + "/" + task.task_id
        heartbeat_stop = threading.Event()
        heartbeat_thread = None
        if task.lease_owner:
            heartbeat_thread = threading.Thread(
                target=self.lease_client.heartbeat_loop,
                args=(task.lease_owner, heartbeat_stop),
                daemon=True,
                name=f"GpuLeaseHeartbeat-{task.task_id[:8]}",
            )
            heartbeat_thread.start()
        try:
            task.output_urls = self.adapter.generate(
                task_id=task.task_id,
                image_url=task.image_url,
                seed=task.seed,
                quality=task.quality,
                background_method=task.background_method,
                output_dir=output_dir,
                public_base_url=task_public_url,
                on_stage=on_stage,
            )
            with self.lock:
                if mark_completed(task):
                    task.progress = 100
        except (TaskPreempted, HunyuanRequestError, HunyuanRuntimeError) as exc:
            if preemption_requested(task) or isinstance(exc, TaskPreempted):
                begin_stopping(task)
                task.error = "collection Hunyuan recalled for interactive capacity"
                LOGGER.info("Hunyuan-only task %s preempted", task.task_id)
            else:
                mark_failed(task, detail=str(exc))
                task.error = str(exc)
                LOGGER.error("Hunyuan-only task %s failed: %s", task.task_id, exc)
        except Exception as exc:
            if preemption_requested(task):
                begin_stopping(task)
                task.error = "collection Hunyuan recalled for interactive capacity"
            else:
                mark_failed(task, detail=str(exc))
                task.error = str(exc)
                LOGGER.error("Unexpected Hunyuan-only task failure %s: %s", task.task_id, exc)
                LOGGER.error(traceback.format_exc())
        finally:
            heartbeat_stop.set()
            if heartbeat_thread:
                heartbeat_thread.join(timeout=5)
            if task.lease_owner:
                try:
                    self.lease_client.release(task.lease_owner)
                except GpuLeaseError:
                    LOGGER.exception("Failed to release GPU lease for %s", task.task_id)
            with self.lock:
                task._runner_active = False
                if preemption_requested(task) or task.status == STATUS_PREEMPTING:
                    if mark_preempted(
                        task, detail="collection Hunyuan recalled for interactive capacity"
                    ):
                        mark_preempted_artifacts(task, output_dir)
                elif task.completed_at is None:
                    task.completed_at = time.time()
                self.active_task = None
                self._save_state_locked()

    def _load_state(self) -> None:
        if not os.path.isfile(self.state_path):
            return
        try:
            payload = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
            recovered = False
            accepted_fields = {field.name for field in fields(HunyuanOnlyTask)}
            for item in payload.get("tasks", []):
                if not isinstance(item, dict):
                    LOGGER.warning("Ignoring non-object Hunyuan-only task state entry")
                    continue
                task_data = {
                    key: value for key, value in item.items() if key in accepted_fields
                }
                try:
                    task = HunyuanOnlyTask(**task_data)
                except (TypeError, ValueError):
                    LOGGER.exception("Ignoring invalid Hunyuan-only task state entry")
                    continue
                if preemption_requested(task) or task.status == STATUS_PREEMPTING:
                    if mark_preempted(task, detail="server_restarted_during_preemption"):
                        mark_preempted_artifacts(
                            task, os.path.join(self.public_storage, task.task_id)
                        )
                    recovered = True
                elif task.status == "Pending" or task.status in ACTIVE_STATES:
                    task.status = "Failed"
                    task.error = "server_restarted_during_task"
                    task.completed_at = time.time()
                    recovered = True
                self.tasks[task.task_id] = task
            if recovered:
                self._save_state_locked()
        except Exception:
            LOGGER.exception("Failed to load Hunyuan-only task state")

    def _save_state_locked(self) -> None:
        ordered = sorted(self.tasks.values(), key=lambda task: task.created_at)[-500:]
        payload = {"server_version": SERVER_VERSION, "tasks": [asdict(task) for task in ordered]}
        temporary = self.state_path + ".tmp"
        Path(temporary).write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(temporary, self.state_path)


def _auth_error():
    ok, reason = validate_bearer_header(
        request.headers.get("Authorization", ""),
        os.getenv("HUNYUAN_API_TOKEN", ""),
    )
    if ok:
        return None
    if reason == "token_not_configured":
        return jsonify({"error": reason, "message": "HUNYUAN_API_TOKEN is not configured"}), 503
    return jsonify({"error": "unauthorized"}), 401


def create_app(service: HunyuanOnlyService) -> Flask:
    app = Flask(__name__)

    @app.after_request
    def add_headers(response):
        response.headers["Access-Control-Allow-Origin"] = "*"
        response.headers["Access-Control-Allow-Headers"] = "Authorization, Content-Type"
        response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        response.headers["X-Converter-Capability-Mode"] = "hunyuan_only"
        return response

    @app.get("/api-converter-glb/server-status")
    def server_status():
        with service.lock:
            queued = service.queue_size()
            active_task_id = service.active_task
            task_snapshot = list(service.tasks.values())
        telemetry = service.adapter.telemetry(queue_size=queued)
        gpu = service.lease_client.status()
        accepting = bool(
            service.accepting_hunyuan()
            and gpu.get("accepting_hunyuan", False)
            and service.adapter.config.enabled
            and service.adapter.installed()
            and not service.maintenance_active()
        )
        return jsonify({
            "server_version": SERVER_VERSION,
            "process_id": os.getpid(),
            "process_boot_id": PROCESS_BOOT_ID,
            "process_started_at": PROCESS_STARTED_AT,
            "hostname": socket.gethostname(),
            "capabilities": capability_payload("hunyuan_only"),
            "feature_flags": {
                "converter_capability_mode": "hunyuan_only",
                "legacy_conversion_enabled": False,
                "hunyuan_image_to_3d_enabled": service.adapter.config.enabled,
                "collection_preemption_v1": True,
            },
            "maintenance": service.maintenance_active(),
            "hunyuan": telemetry,
            "tasks_summary": {
                "active_task": active_task_id,
                "processing": 1 if active_task_id else 0,
                "pending": queued,
                "queue_size": queued,
                "total_known": len(task_snapshot),
                "preempted": sum(
                    1 for task in task_snapshot if task.status == STATUS_PREEMPTED
                ),
                "max_concurrent": MAX_CONCURRENT_TASKS,
            },
            "processing_tasks": [
                {"task_id": task.task_id, "status": task.status, **control_payload(task)}
                for task in task_snapshot
                if task.task_id == active_task_id
            ],
            "pending_tasks": [
                {"task_id": task.task_id, "status": task.status, **control_payload(task)}
                for task in task_snapshot
                if task.status == "Pending" and task.task_id != active_task_id
            ],
            "preempted_tasks": [
                {"task_id": task.task_id, "status": task.status, **control_payload(task)}
                for task in task_snapshot
                if task.status == STATUS_PREEMPTED
            ],
            "preview_renderer": {
                "path": service.adapter.config.blender_path,
                "installed": os.path.isfile(service.adapter.config.blender_path),
            },
            "memory_percent": psutil.virtual_memory().percent,
            "gpu_mode": gpu.get("gpu_mode"),
            "comfy_online": gpu.get("comfy_online"),
            "comfy_running": gpu.get("comfy_running"),
            "comfy_pending": gpu.get("comfy_pending"),
            "accepting_hunyuan": accepting,
            "lease_owner": gpu.get("lease_owner"),
            "last_transition": gpu.get("last_transition"),
            "last_error": gpu.get("last_error") or service.lease_client.last_error or None,
            "timestamp": time.time(),
        })

    @app.get("/api-converter-glb")
    def task_list():
        with service.lock:
            active = {
                task_id: task.to_dict()
                for task_id, task in service.tasks.items()
                if task.status == "Pending" or task.status in ACTIVE_STATES or task.status == STATUS_PREEMPTING
            }
        return jsonify({
            "server_version": SERVER_VERSION,
            "capabilities": capability_payload("hunyuan_only"),
            "active_tasks": active,
            "queue_size": service.queue_size(),
            "max_concurrent": MAX_CONCURRENT_TASKS,
        })

    @app.post("/api-converter-glb/generate-3d")
    def generate_3d():
        auth_error = _auth_error()
        if auth_error:
            return auth_error
        if service.maintenance_active():
            return jsonify({"status": "maintenance", "error": "Hunyuan node is in maintenance"}), 503
        if not service.adapter.config.enabled:
            return jsonify({"error": "feature_disabled"}), 503
        if not service.adapter.installed():
            return jsonify({"error": "runtime_not_installed"}), 503
        try:
            raw_payload = request.get_json(silent=True) or {}
            payload = validate_generation_payload(raw_payload)
            payload["backend_task_id"] = raw_payload.get("backend_task_id")
            payload["queue_class"] = raw_payload.get("queue_class")
            validate_public_image_url(str(payload["image_url"]))
        except HunyuanRequestError as exc:
            return jsonify({"error": "invalid_request", "message": str(exc)}), 400
        task_id = str(uuid.uuid4())
        if not service.reserve_admission(task_id):
            return jsonify({
                "status": "capacity_wait",
                "error": "worker_capacity",
                "retryable": True,
            }), 503
        try:
            service.lease_client.acquire(task_id)
        except GpuLeaseBusy as exc:
            service.cancel_admission(task_id)
            return jsonify({
                "status": "capacity_wait",
                "error": "gpu_busy_comfy",
                "message": str(exc),
                "retryable": True,
            }), 503
        except GpuLeaseError as exc:
            service.cancel_admission(task_id)
            return jsonify({
                "status": "capacity_wait",
                "error": "gpu_arbiter_unavailable",
                "message": str(exc),
                "retryable": True,
            }), 503
        configured_base = str(os.getenv("HUNYUAN_PUBLIC_BASE_URL") or "").strip().rstrip("/")
        public_base = configured_base or request.url_root.rstrip("/") + "/converter/glb"
        try:
            task = service.submit(payload, public_base, task_id=task_id)
        except Exception:
            service.cancel_admission(task_id)
            try:
                service.lease_client.release(task_id)
            except GpuLeaseError:
                LOGGER.exception("Failed to release GPU lease after submit error")
            raise
        return jsonify({
            "task_id": task.task_id,
            "status": task.status,
            "status_url": request.url_root.rstrip("/")
            + "/api-converter-glb/generate-3d/status/"
            + task.task_id,
            "seed": task.seed,
        }), 202

    @app.post("/api-converter-glb/control/tasks/<task_id>/preempt")
    def preempt_task(task_id: str):
        auth_error = _auth_error()
        if auth_error:
            return auth_error
        payload = request.get_json(silent=True) or {}
        task, reason = service.preempt(
            task_id,
            str(payload.get("backend_task_id") or ""),
            str(payload.get("preemption_request_id") or ""),
        )
        if task is None:
            return jsonify({"error": "Task not found"}), 404
        if reason == "task_already_completed":
            return jsonify({"error": reason, **control_payload(task)}), 409
        if reason in {
            "task_not_preemptible",
            "backend_task_id_mismatch",
            "different_preemption_already_requested",
            "preemption_request_id_required",
        }:
            return jsonify({"error": reason, **control_payload(task)}), 409
        code = 200 if task.status == STATUS_PREEMPTED else 202
        return jsonify({"status": task.status, "reason": reason, **control_payload(task)}), code

    @app.get("/api-converter-glb/generate-3d/status/<task_id>")
    def generation_status(task_id: str):
        auth_error = _auth_error()
        if auth_error:
            return auth_error
        task = service.get(task_id)
        if task is None:
            return jsonify({"error": "Task not found"}), 404
        return jsonify(task.to_dict())

    @app.get("/converter/glb/<task_id>/<filename>")
    def published_output(task_id: str, filename: str):
        try:
            if str(uuid.UUID(task_id)) != task_id.lower():
                raise ValueError("non-canonical UUID")
        except ValueError:
            return jsonify({"error": "not_found"}), 404
        if filename not in PUBLISHED_FILES:
            return jsonify({"error": "not_found"}), 404
        return send_from_directory(os.path.join(service.public_storage, task_id), filename)

    def capability_disabled(**_route_values):
        return jsonify({
            "status": "capability_disabled",
            "error": "This node supports Hunyuan image-to-3D tasks only",
            "capability_mode": "hunyuan_only",
        }), 503

    app.add_url_rule("/api-converter-glb", "legacy_submit_disabled", capability_disabled, methods=["POST"])
    app.add_url_rule(
        "/api-converter-glb-only-fbx",
        "legacy_fbx_disabled",
        capability_disabled,
        methods=["GET", "POST"],
    )
    app.add_url_rule(
        "/api-converter-glb/upload",
        "legacy_upload_disabled",
        capability_disabled,
        methods=["POST"],
    )
    app.add_url_rule(
        "/api-converter-glb/status/<task_id>",
        "legacy_status_disabled",
        capability_disabled,
        methods=["GET"],
    )
    return app


def _acquire_single_instance(port: int):
    if os.name != "nt":
        return None
    name = f"Global\\AutoRigHunyuanOnly_{port}"
    handle = ctypes.windll.kernel32.CreateMutexW(None, False, name)
    if not handle:
        raise OSError("CreateMutexW failed")
    if ctypes.windll.kernel32.GetLastError() == 183:
        ctypes.windll.kernel32.CloseHandle(handle)
        raise RuntimeError("duplicate_instance")
    return handle


def main() -> int:
    parser = argparse.ArgumentParser(description="Hunyuan-only converter server")
    parser.add_argument("--port", type=int, default=int(os.getenv("GLB_SERVER_PORT", "7000")))
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, str(os.getenv("LOG_LEVEL", "INFO")).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        mutex = _acquire_single_instance(args.port)
    except RuntimeError:
        LOGGER.error("Another Hunyuan-only server already owns port profile %s", args.port)
        return 3

    repo_root = os.path.dirname(os.path.abspath(__file__))
    runtime_root = os.path.normpath(str(os.getenv("HUNYUAN_RUNTIME_ROOT") or r"C:\AI\HY3D2"))
    adapter = Hunyuan3DAdapter(
        HunyuanConfig.from_env(_resolve_blender_path(), repo_root=repo_root),
        logger=logging.getLogger("hunyuan3d"),
    )
    state_root = os.path.normpath(
        str(os.getenv("HUNYUAN_SERVICE_STATE_ROOT") or os.path.join(runtime_root, "service_state"))
    )
    service = HunyuanOnlyService(
        adapter=adapter,
        public_storage=_default_public_storage(),
        state_path=os.path.join(state_root, "tasks.json"),
        maintenance_path=str(
            os.getenv("HUNYUAN_MAINTENANCE_FILE") or os.path.join(repo_root, ".hunyuan_maintenance")
        ),
        lease_client=GpuLeaseClient.from_env(),
    )
    LOGGER.info(
        "Starting Hunyuan-only server version=%s port=%s runtime=%s",
        SERVER_VERSION,
        args.port,
        adapter.config.runtime_root,
    )
    app = create_app(service)
    app.run(host="0.0.0.0", port=args.port, debug=False, threaded=True)
    if mutex:
        ctypes.windll.kernel32.CloseHandle(mutex)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
