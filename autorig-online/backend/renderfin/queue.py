"""Render task queue: sqlite persistence + single async pump (port of C# TaskQueue)."""
from __future__ import annotations

import asyncio
import hashlib
import io
import json
import math
import os
import shutil
import time
import uuid
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Optional, Tuple

import aiosqlite
import httpx

from . import (
    upscale_video,
    video_input,
    comfy_adapter,
    config,
    errors,
    gpu_budget,
    image_quality,
    model_eligibility,
    multiref,
    music,
    priority,
    routing,
    stream_decode,
    templating,
    workload_lease,
)
from .models import (
    TASK_DONE,
    TASK_ERROR,
    TASK_PENDING,
    TASK_RENDERING,
    RenderPrompt,
    RenderServer,
    RenderTask,
)
from .registry import ServerRegistry

# Where a box whose queue we could not read sorts. Above any plausible real
# backlog, so an unreachable box is never mistaken for an idle one - but still
# finite, so it stays usable when every box is unreadable.
_UNKNOWN_DEPTH = 10_000
_AVATAR_WORKFLOW = "gen_image_flux2_avatar.json"
# Why a queued graph job was stood down (its error text; the editor shows it).
MISSING_NODE_EXCLUDE_SECONDS = 6 * 3600
GRAPH_STALE_REASON = "cancelled: the graph no longer needs this render"
GRAPH_SUPERSEDED_REASON = "cancelled: this node was rendered again"


def _utc_stamp(when: float) -> str:
    """Absolute UTC for a journal line.

    The journal stamps its own lines in the box's local time, so a cooldown
    printed as "in 480s" has to be added to a clock the reader is converting
    in their head. An absolute UTC instant can be compared to the next line
    directly.
    """
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(when))


def _exclusion_text(kind: str, detail: str) -> str:
    """Human half of an _exclusion_reason pair."""
    if kind == "offline":
        return f"offline (status={detail})"
    if kind == "cannot-run":
        return f"does not advertise {detail}"
    if kind == "missing-model":
        return "does not have the requested checkpoint/lora"
    if kind == "busy":
        return f"busy with {detail}"
    if kind == "cooling":
        return f"cooling down until {detail}"
    if kind == "unbound":
        return f"not the GPU this task is leased to ({detail})"
    if kind == "too-large":
        return f"too small for this job ({detail})"
    if kind == "avoid":
        return f"already failed this job ({detail})"
    if kind == "oom-ceiling":
        return f"ran out of GPU memory on a job this size ({detail})"
    if kind == "recovering":
        return f"ComfyUI restarting, out of rotation until {detail}"
    return f"{kind} {detail}".strip()


def _exclusion_key(kind: str, detail: str) -> str:
    """Throttle half of an _exclusion_reason pair.

    Deliberately drops the volatile detail (which task is occupying a box)
    and keeps the actionable one (the status, the token, the cooldown
    deadline), so ordinary task turnover does not re-print the same stall and
    a genuinely new cooldown does.
    """
    if kind in ("offline", "cannot-run", "cooling", "recovering"):
        return f"{kind}:{detail}"
    return kind


def _inject_avatar_reference_images(
    workflow: Dict[str, Any], image_filenames: List[str]
) -> None:
    """Chain native FLUX.2 ReferenceLatent nodes in caller-provided order.

    Native ComfyUI explicitly supports chaining ReferenceLatent for multiple
    images. Building only the branches that have real uploaded files avoids
    placeholder LoadImage nodes and keeps one audited workflow for 1..4 refs.
    """
    if not 1 <= len(image_filenames) <= 4:
        raise ValueError("Avatar workflow requires 1 to 4 reference images")
    required = {"positive", "vae", "guider"}
    missing = sorted(required.difference(workflow))
    if missing:
        raise ValueError(
            "Avatar workflow is missing reference anchors: " + ", ".join(missing)
        )
    positive = workflow["positive"]
    vae = workflow["vae"]
    guider = workflow["guider"]
    if (
        not isinstance(positive, dict)
        or positive.get("class_type") != "CLIPTextEncode"
        or not isinstance(vae, dict)
        or vae.get("class_type") != "VAELoader"
        or not isinstance(guider, dict)
        or guider.get("class_type") != "BasicGuider"
    ):
        raise ValueError("Avatar workflow reference anchors have unexpected node types")

    conditioning: List[Any] = ["positive", 0]
    for index, filename in enumerate(image_filenames, start=1):
        prefix = f"avatar_reference_{index}"
        image_node = f"{prefix}_image"
        scale_node = f"{prefix}_scale"
        encode_node = f"{prefix}_encode"
        condition_node = f"{prefix}_conditioning"
        workflow[image_node] = {
            "class_type": "LoadImage",
            "inputs": {"image": filename},
            "_meta": {"title": f"Avatar reference {index}"},
        }
        workflow[scale_node] = {
            "class_type": "ImageScaleToTotalPixels",
            "inputs": {
                "image": [image_node, 0],
                "upscale_method": "area",
                "megapixels": 1.0,
                "resolution_steps": 1,
            },
        }
        workflow[encode_node] = {
            "class_type": "VAEEncode",
            "inputs": {"pixels": [scale_node, 0], "vae": ["vae", 0]},
        }
        workflow[condition_node] = {
            "class_type": "ReferenceLatent",
            "inputs": {
                "conditioning": conditioning,
                "latent": [encode_node, 0],
            },
        }
        conditioning = [condition_node, 0]
    guider.setdefault("inputs", {})["conditioning"] = conditioning


class ManagedComfyCleanupPending(RuntimeError):
    """Host registration may exist; keep lease/binding until exact cleanup."""


def _artifact_owned_by_task(artifact: Dict[str, str], task_id: str) -> bool:
    """Only accept SaveImage outputs carrying this logical task prefix."""

    filename = PurePosixPath(
        str(artifact.get("filename") or "").replace("\\", "/")
    ).name.lower()
    owner = str(task_id or "").strip().lower()
    return bool(
        owner
        and (
            filename == owner
            or filename.startswith(owner + "_")
            or filename.startswith(owner + ".")
        )
    )


def _artifact_contract_error(
    task: RenderTask, machine_code: str, message: str, artifacts: List[Dict[str, str]]
) -> image_quality.RenderArtifactQualityError:
    return image_quality.RenderArtifactQualityError(
        machine_code,
        message,
        {
            "schema": "renderfin.render_artifact_contract.v1",
            "passed": False,
            "task_id": task.id,
            "prompt_type": str(task.prompt.type or ""),
            "artifacts": [
                {
                    "filename": str(item.get("filename") or ""),
                    "subfolder": str(item.get("subfolder") or ""),
                    "type": str(item.get("type") or ""),
                }
                for item in artifacts
            ],
        },
    )


def _host_terminal_outcome(
    payload: Dict[str, Any],
    task: Optional[RenderTask] = None,
    *,
    action: str = "host_control",
) -> str:
    """Return only a terminal receipt that belongs to this exact task.

    The task-less form is retained for status-normalization tests. Every queue
    control path supplies ``task`` so an authenticated-but-mismatched host
    response is retryable and cannot mutate a different logical prompt.
    """

    if task is None:
        return workload_lease.host_comfy_terminal_outcome(payload)
    return workload_lease.validate_host_comfy_terminal_receipt(
        payload,
        action=action,
        prompt_id=task.comfy_prompt_id,
        logical_task_id=task.id,
        lease_id=task.workload_lease_id,
        request_id=task.workload_request_id,
    )


def _finite_number(value: Any) -> Optional[float]:
    """Parse a finite number without accepting booleans or NaN/Infinity."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _host_managed_progress(
    payload: Dict[str, Any], task: RenderTask, *, now: Optional[float] = None
) -> Dict[str, Any]:
    """Normalize an authenticated exact host stale/progress observation.

    Host releases may add fields over time.  Accept a small set of aliases but
    never let a malformed or mismatched response reset the watchdog or recall a
    different prompt.  Volatile heartbeat/expiry timestamps deliberately do
    not participate in the progress signature.
    """
    if not isinstance(payload, dict):
        return {}
    if not workload_lease.host_comfy_receipt_matches(
        payload,
        prompt_id=task.comfy_prompt_id,
        logical_task_id=task.id,
        lease_id=task.workload_lease_id,
        request_id=task.workload_request_id,
    ):
        return {}
    entry = workload_lease.host_comfy_receipt_entry(payload)

    def first(*keys: str) -> str:
        for key in keys:
            value = entry.get(key)
            if value is None:
                value = payload.get(key)
            text = str(value or "").strip()
            if text:
                return text
        return ""

    progress = entry.get("progress_by_key")
    progress = progress if isinstance(progress, dict) else entry
    state = first("state", "state_string", "status", "status_string").lower()
    stage = str(
        progress.get("current_stage_string")
        or progress.get("current_stage")
        or progress.get("stage_string")
        or progress.get("stage")
        or ""
    ).strip()[:160]
    marker = str(
        progress.get("progress_marker_string")
        or progress.get("progress_marker")
        or ""
    ).strip()[:240]
    percent = _finite_number(
        progress.get("progress_percent")
        if "progress_percent" in progress
        else progress.get("progress_percent_float")
    )
    if percent is not None and not 0 <= percent <= 100:
        percent = None
    signature_parts = {
        "state": state if state not in {"stale", "artifact_pending"} else "",
        "stage": stage,
        "marker": marker,
    }
    signature = json.dumps(signature_parts, sort_keys=True, separators=(",", ":"))
    if not any(signature_parts.values()):
        signature = ""

    current = float(now if now is not None else time.time())
    host_progress_at = _finite_number(
        progress.get("last_progress_at")
        if "last_progress_at" in progress
        else progress.get("last_progress_at_utc_timestamp")
    )
    # A host clock far in the future could postpone recovery indefinitely.  An
    # observation before this exact prompt started is equally non-authoritative.
    if host_progress_at is not None and not (
        max(0.0, float(task.started_at or 0) - 60.0)
        <= host_progress_at
        <= current + 60.0
    ):
        host_progress_at = None
    no_progress_seconds = _finite_number(
        progress.get("no_progress_seconds")
        if "no_progress_seconds" in progress
        else progress.get("stale_for_seconds")
    )
    if no_progress_seconds is not None and no_progress_seconds < 0:
        no_progress_seconds = None
    stale_at = _finite_number(entry.get("stale_at"))
    stale_bool = entry.get("stale_bool") is True or entry.get("stale") is True
    return {
        "state": state,
        "stage": stage,
        "marker": marker,
        "signature": signature,
        "percent": percent,
        "last_progress_at": host_progress_at,
        "no_progress_seconds": no_progress_seconds,
        "stale": bool(state == "stale" or stale_bool),
        "stale_at": stale_at,
    }

def is_autorig(task) -> bool:
    """An AutoRig task (owner 2026-10-15: priority on worker-4090): the farm client
    marked it, or it came under an AutoRig user name. Collection background work
    is AutoRig's own bulk and never takes priority.

    Compat wrapper: the rule lives in renderfin.priority (legacy_is_autorig), the
    tier scheduler asks priority.task_tier instead."""
    return priority.legacy_is_autorig(task)


def _lifo_order(waiting: List[Any], now: float) -> List[Any]:
    """The 2026-09-27 order of one batch of waiting tasks (oldest-first input):
    starving tasks oldest first, then submission bursts newest first."""
    if not config.LIFO or len(waiting) < 2:
        return list(waiting)
    starving = [t for t in waiting if now - float(t.created_at or 0) > config.STARVE_MINUTES * 60]
    rest = [t for t in waiting if now - float(t.created_at or 0) <= config.STARVE_MINUTES * 60]
    groups: List[List[Any]] = []
    for task in rest:
        if groups and float(task.created_at or 0) - float(groups[-1][-1].created_at or 0) <= config.LIFO_GROUP_SECONDS:
            groups[-1].append(task)
        else:
            groups.append([task])
    ordered = list(starving)
    for group in reversed(groups):
        ordered.extend(group)
    return ordered


def _preempt_immune(task) -> bool:
    return int(getattr(task, "preemptions", 0) or 0) >= max(1, config.TIER_PREEMPT_MAX_PER_TASK)


def _tiered_dispatch_order(waiting: List[Any], now: float) -> List[Any]:
    """Tiers first (owner 2026-11-06): mplus, autorig, generation, background.

    mplus and autorig run oldest first. Generation keeps the LIFO/starvation
    order. A background task that has starved (STARVE_MINUTES) is served with
    generation's starving tasks, so bulk work is late but never stuck forever.
    A task preempted RENDERFIN_TIER_PREEMPT_MAX_PER_TASK times goes first in
    its tier.
    """
    buckets: Dict[str, List[Any]] = {tier: [] for tier in priority.TIERS}
    for task in waiting:
        tier = priority.task_tier(task)
        if (tier == priority.TIER_BACKGROUND and config.LIFO
                and now - float(task.created_at or 0) > config.STARVE_MINUTES * 60):
            tier = priority.TIER_GENERATION
        buckets.setdefault(tier, []).append(task)
    ordered: List[Any] = []
    for tier in priority.TIERS:
        batch = buckets.get(tier) or []
        immune = [t for t in batch if _preempt_immune(t)]
        batch = [t for t in batch if not _preempt_immune(t)]
        if tier in (priority.TIER_MPLUS, priority.TIER_AUTORIG):
            ordered.extend(immune + batch)
        else:
            ordered.extend(immune + _lifo_order(batch, now))
    return ordered


def excluded_boxes(task) -> Tuple[str, set]:
    """(key, boxes) this task must never run on (RENDERFIN_EXCLUDE_BOXES_FOR),
    by its prompt's priority_class first, then its user_name; ("", empty) when none."""
    rules = config.EXCLUDE_BOXES_FOR
    if not rules or task is None:
        return "", set()
    prompt = getattr(task, "prompt", None)
    for key in (str(getattr(prompt, "priority_class", "") or "").strip(),
                str(getattr(prompt, "user_name", "") or "").strip()):
        if key and key in rules:
            return key, rules[key]
    return "", set()


def dispatch_order(tasks, now: Optional[float] = None) -> List[Any]:
    """The waiting tasks in the order the pump dispatches them.

    AutoRig tasks first, oldest first (owner 2026-10-15); then:

    LIFO by submission burst: tasks submitted within LIFO_GROUP_SECONDS of the
    previous one form a group (an X9 batch, a list run) that keeps its own
    first-in order; groups go newest first. A task waiting longer than
    STARVE_MINUTES jumps ahead of every group, oldest first, so nothing waits
    forever behind a stream of new work.
    """
    waiting = sorted(
        (task for task in tasks if getattr(task, "status", "") == TASK_PENDING),
        key=lambda task: (float(getattr(task, "created_at", 0.0) or 0.0), str(task.id)),
    )
    if priority.enabled():
        return _tiered_dispatch_order(waiting, time.time() if now is None else now)
    # RENDERFIN_TIER_PRIORITY=0: the 2026-10-15 order, verbatim.
    autorig = [t for t in waiting if is_autorig(t)]
    waiting = [t for t in waiting if not is_autorig(t)]
    if not config.LIFO or len(waiting) < 2:
        return autorig + waiting
    now = time.time() if now is None else now
    starving = [t for t in waiting if now - float(t.created_at or 0) > config.STARVE_MINUTES * 60]
    rest = [t for t in waiting if now - float(t.created_at or 0) <= config.STARVE_MINUTES * 60]
    groups: List[List[Any]] = []
    for task in rest:
        if groups and float(task.created_at or 0) - float(groups[-1][-1].created_at or 0) <= config.LIFO_GROUP_SECONDS:
            groups[-1].append(task)
        else:
            groups.append([task])
    ordered = autorig + list(starving)
    for group in reversed(groups):
        ordered.extend(group)
    return ordered


def pending_queue_position(tasks, task_id: str) -> Dict[str, int]:
    """1-based rank of a waiting task among everything else that is waiting.

    Order is by submission time, which is the order the pump dispatches in, so
    the rank is the number somebody waiting actually wants: not "queued", but
    seventh of twenty-one. A task that is rendering, done or failed has no
    place in the queue and gets position 0 — the caller then shows nothing
    rather than a stale number that only ever counted down to a lie.
    """
    waiting = dispatch_order(tasks)
    wanted = str(task_id or "")
    position = 0
    for index, task in enumerate(waiting):
        if str(task.id) == wanted:
            position = index + 1
            break
    return {"queue_position_int": position, "queue_length_int": len(waiting)}


_SCHEMA = """
CREATE TABLE IF NOT EXISTS render_tasks (
    id TEXT PRIMARY KEY,
    payload TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_render_tasks_status ON render_tasks(status);
"""


UPSCALE_VIDEO_TYPE = "upscale_video_x2"
UPSCALE_VIDEO_WORKFLOW = "upscale_video_x2.json"


def _upscale_sources_root() -> Path:
    return config.TMP_DIR / "upscale-sources"


def _upscale_source_path(task_id: str) -> Path:
    """Where the downloaded original of an Upscale 2x clip waits for its render.

    The directory also holds the clip's pieces before and after ComfyUI
    (renderfin.upscale_video); its sound is muxed back into the finished clip.
    It is removed when the task ends (done, error, cancel) and swept for
    orphans.
    """
    from . import upscale_video

    return upscale_video.source_path(task_id)


def _drop_upscale_source(task_id: str) -> None:
    try:
        folder = _upscale_source_path(task_id).parent
    except ValueError:
        return
    shutil.rmtree(folder, ignore_errors=True)


def _jpeg_sibling(png_path: Path) -> None:
    """Write a quality-85 JPEG next to a PNG artifact (C# parity)."""
    try:
        from PIL import Image

        with Image.open(png_path) as img:
            rgb = img.convert("RGB")
            rgb.save(png_path.with_suffix(".jpg"), "JPEG", quality=85)
    except Exception as exc:
        print(f"[Renderfin][Queue] jpeg sibling failed for {png_path.name}: {exc}")


def _fsync_directory(path: Path) -> None:
    flags = os.O_RDONLY | int(getattr(os, "O_DIRECTORY", 0))
    try:
        descriptor = os.open(str(path), flags)
    except OSError as exc:
        if os.name == "nt":
            return
        raise workload_lease.HostComfyArtifactWait(
            "central_managed_comfy_directory_fsync_open_failed", 2
        ) from exc
    try:
        try:
            os.fsync(descriptor)
        except OSError as exc:
            if os.name != "nt":
                raise workload_lease.HostComfyArtifactWait(
                    "central_managed_comfy_directory_fsync_failed", 2
                ) from exc
    finally:
        os.close(descriptor)


def _atomic_fsync_bytes(path: Path, data: bytes) -> tuple[str, int]:
    """Persist task-owned bytes before an exact host artifact ACK."""

    if not data or len(data) > 512 * 1024 * 1024:
        raise workload_lease.HostComfyArtifactWait(
            "central_managed_comfy_artifact_size_invalid", 2
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(
        f".{path.name}.{uuid.uuid4().hex}.managed-comfy-part"
    )
    digest = hashlib.sha256(data).hexdigest()
    try:
        with temporary.open("xb") as sink:
            sink.write(data)
            sink.flush()
            os.fsync(sink.fileno())
        os.replace(str(temporary), str(path))
        _fsync_directory(path.parent)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass
    if not workload_lease.verify_central_artifact(
        path, expected_sha256=digest, expected_size=len(data)
    ):
        raise workload_lease.HostComfyArtifactWait(
            "central_managed_comfy_artifact_verify_failed", 2
        )
    return digest, len(data)


def _managed_artifact_relative_path(artifact: Dict[str, str]) -> str:
    """Build the canonical host output-relative path accepted by spool v1."""

    if str(artifact.get("type") or "output").strip().lower() != "output":
        raise workload_lease.HostComfyArtifactWait(
            "managed_comfy_artifact_not_output", 10
        )
    filename = str(artifact.get("filename") or "").strip().replace("\\", "/")
    subfolder = str(artifact.get("subfolder") or "").strip().replace("\\", "/")
    raw = "/".join(part for part in (subfolder.strip("/"), filename) if part)
    relative = PurePosixPath(raw)
    if (
        not raw
        or relative.is_absolute()
        or ":" in raw
        or any(part in {"", ".", ".."} for part in relative.parts)
        or relative.suffix.lower() not in {".png", ".jpg", ".jpeg", ".webp"}
    ):
        raise workload_lease.HostComfyArtifactWait(
            "managed_comfy_artifact_path_not_allowlisted", 10
        )
    return relative.as_posix()


def _bundle_receipt_id(task: RenderTask) -> str:
    """Return a deterministic receipt for every centrally durable bundle file."""

    payload = {
        "protocol": workload_lease.MANAGED_COMFY_ARTIFACT_SPOOL_PROTOCOL,
        "prompt_id": task.comfy_prompt_id,
        "logical_task_id": task.id,
        "lease_id": task.workload_lease_id,
        "request_id": task.workload_request_id,
        "primary_sha256": task.artifact_sha256,
        "primary_size_int": task.managed_comfy_artifact_size_int,
        "isolated_sha256": task.managed_comfy_isolated_sha256,
        "isolated_size_int": task.managed_comfy_isolated_size_int,
    }
    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return f"renderfin_bundle_v1_{digest}"


def _matches_render(server: RenderServer, token: str, task: Optional[RenderTask]) -> bool:
    """Allow explicitly advertised Qwen 2.1 graphs without enabling upscalers.

    Existing image workers use a shared scheduling token. A worker that
    has these Qwen nodes and weights but lacks ESRGAN can advertise the
    exact graph instead. The queue still applies model and client filters.
    """
    if routing.server_can_run(server, token):
        return True
    if token != routing.QWEN_IMAGE_SCHEDULING_TOKEN:
        return False
    graph = getattr(task, "workflow_file", "")
    if graph not in {"qwen_image21_edit_multi.json", "qwen_image21_edit.json", "qwen_image21_generate.json"}:
        return False
    return routing.server_can_run(server, graph)


class RenderQueue:
    def __init__(
        self,
        registry: ServerRegistry,
        *,
        db_path: Optional[Path] = None,
        client: Optional[httpx.AsyncClient] = None,
    ):
        self.registry = registry
        self.db_path = Path(db_path or config.DB_PATH)
        self._db: Optional[aiosqlite.Connection] = None
        self._client = client
        self._own_client = client is None
        self._tasks: Dict[str, RenderTask] = {}
        self._pump_task: Optional[asyncio.Task] = None
        self._stopped = asyncio.Event()
        self._last_dispatch = 0.0
        self._tick_count = 0
        self._finishers: Dict[str, asyncio.Task] = {}
        self._download_slots = asyncio.Semaphore(3)
        # A node that accepted health probes but failed the actual upload or
        # prompt submission must not be selected again on the next refresh.
        # Without a cooldown, one broken disk/proxy can spend all three task
        # attempts while healthy renderers sit unused.
        self._server_submit_cooldowns: Dict[str, float] = {}
        # (box, workflow token) -> until: a box whose ComfyUI lacks a node class
        # a workflow needs (missing_node_type) is kept off THAT workflow and
        # the task goes to another box (2026-09-29: worker-4090 advertised
        # gen_image.json without the QwenImage21Cache node; 3 identical
        # refusals failed the task instead of moving it).
        self._server_missing_nodes: Dict[Tuple[str, str], float] = {}
        # signature of a starved dispatch pass -> when it was last printed.
        self._starvation_logged: Dict[str, float] = {}
        # Tier preemption (2026-11-06): box -> when a higher tier last took it.
        self._tier_preempted_at: Dict[str, float] = {}
        # Broker rollout (RENDERFIN_WORKLOAD_BROKER_UNVERIFIED=unmanaged): managed
        # boxes whose identity did not verify, dispatched without a lease.
        self._broker_unmanaged: set = set()
        # GPU memory / hang recovery (2026-09-29, see renderfin.gpu_budget).
        # box -> (measured_at, vram_total, vram_free) from its /system_stats
        self._box_vram: Dict[str, Tuple[float, int, int]] = {}
        # (box, family) -> (smallest job that ran out of memory there, until)
        self._oom_ceilings: Dict[Tuple[str, str], Tuple[int, float]] = {}
        # box -> recent out-of-memory times (a second one soon means restart)
        self._box_ooms: Dict[str, List[float]] = {}
        # box -> until: a ComfyUI restart is in flight, keep work off it
        self._recovering: Dict[str, float] = {}
        self._restart_requested_at: Dict[str, float] = {}
        # task id -> start of the current stretch of unanswered polls, and
        # the earliest moment to ask that box again
        self._poll_failing_since: Dict[str, float] = {}
        self._poll_not_before: Dict[str, float] = {}
        self._hang_checked_at: Dict[str, float] = {}
        self._restart_poll_seconds = 5.0
        self._background: set = set()
        self._cancelling: set = set()
        # task id -> the job splitting its clip into pieces (Upscale 2x)
        self._upscale_splits: Dict[str, asyncio.Task] = {}

    # ---------- lifecycle ----------

    async def start(self) -> None:
        config.ensure_dirs()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(str(self.db_path))
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA busy_timeout=10000")
        await self._db.executescript(_SCHEMA)
        await self._db.commit()
        if self._client is None:
            self._client = httpx.AsyncClient(follow_redirects=True)
        await self._resurrect()
        self._sweep_upscale_sources()
        await self._reconcile_terminal_leases()
        if config.WIPE_QUEUE_ON_START:
            try:
                wiped = await self.reset_farm(reason="cancelled: server restarted — press Render again", spare_non_graph=True)
                print(f"[Renderfin][Queue] START WIPE: cancelled {wiped.get('cancelled_queued_int')} queued, "
                      f"{wiped.get('cancelled_running_int')} running; boxes {wiped.get('boxes_object')}")
                self.last_start_wipe = {k: v for k, v in wiped.items() if k != "task_ids_array"}
            except Exception as exc:
                print(f"[Renderfin][Queue] START WIPE failed: {exc}")
        else:
            # Owner rule 2026-10-11: a restart resumes. _resurrect above put
            # back what was queued or running; this brings back what a restart
            # cancelled anyway (an older release's wipe) a short while ago.
            try:
                resumed = await self.resume_after_restart(reason="renderfin start")
                self.last_start_resume = {k: v for k, v in resumed.items() if k != "skipped_array"}
                print(f"[Renderfin][Queue] START RESUME: {self._resurrect_counts} "
                      f"revived {resumed.get('revived_int')} cancelled-by-restart job(s)")
            except Exception as exc:
                print(f"[Renderfin][Queue] START RESUME failed: {exc}")
        self._stopped.clear()
        self._pump_task = asyncio.create_task(self._pump())

    async def stop(self) -> None:
        self._stopped.set()
        for finisher in list(self._finishers.values()):
            finisher.cancel()
        self._finishers.clear()
        for job in list(self._background):
            job.cancel()
        self._background.clear()
        for job in list(self._upscale_splits.values()):
            job.cancel()
        self._upscale_splits.clear()
        if self._pump_task:
            self._pump_task.cancel()
            try:
                await self._pump_task
            except (asyncio.CancelledError, Exception):
                pass
            self._pump_task = None
        if self._db:
            await self._db.close()
            self._db = None
        if self._own_client and self._client:
            await self._client.aclose()
            self._client = None

    async def _resurrect(self) -> None:
        assert self._db is not None
        # active tasks restart from Pending; recent finished tasks are loaded
        # read-only so in-flight character_gen jobs can resume against them
        day_ago = time.time() - 86400
        counts = {"queued_int": 0, "followed_int": 0, "requeued_int": 0, "exhausted_int": 0}
        self._resurrect_counts = counts
        async with self._db.execute(
            "SELECT payload FROM render_tasks WHERE status IN (?, ?) OR created_at > ?",
            (TASK_PENDING, TASK_RENDERING, day_ago),
        ) as cur:
            rows = await cur.fetchall()
        for (payload,) in rows:
            try:
                task = RenderTask(**json.loads(payload))
            except Exception as exc:
                print(f"[Renderfin][Queue] resurrect skip: {exc}")
                continue
            # Before durable backoff, old 404s had process-local timers only.
            # Preserve a retry window when upgrading those outstanding jobs.
            if (task.status == TASK_PENDING and task.submit_failures >= 2
                    and task.created_at < day_ago and not task.input_retry_at):
                task.input_retry_at = time.time() + 3600
                await self._persist(task)
            if task.status == TASK_RENDERING:
                # Keep following a render that is still identifiable on a known
                # server instead of burning GPU time on a fresh submit.
                still_known = bool(
                    task.server_name
                    and task.comfy_prompt_id
                    and (
                        self.registry.get(task.server_name) is not None
                        or (
                            task.managed_prompt
                            and task.workload_lease_id
                        )
                    )
                )
                if still_known:
                    # Keep the ORIGINAL clock. Restarting it hands a render a
                    # fresh 90-minute window on every service restart, so a
                    # render that is genuinely stuck never times out: it holds
                    # its box in _busy_servers forever, and the character_gen
                    # job re-attaches to it (its status is Rendering, not
                    # Error) and spends an attempt per window until it dies.
                    # One job was killed exactly this way on 2026-08-03.
                    task.started_at = task.started_at or time.time()
                    if not config.WIPE_QUEUE_ON_START:
                        # Followed on its box, not rendered twice (2026-10-11).
                        task.notice = config.RESUMED_NOTICE
                        task.recovery_log.append(f"followed@{task.server_name}")
                        counts["followed_int"] += 1
                elif config.WIPE_QUEUE_ON_START:
                    task.status = TASK_PENDING
                    task.server_name = ""
                    task.comfy_prompt_id = ""
                elif not await self._rearm_after_restart(task, why="restart"):
                    counts["exhausted_int"] += 1
                else:
                    counts["requeued_int"] += 1
                await self._persist(task)
            elif task.status == TASK_PENDING:
                counts["queued_int"] += 1
            self._tasks[task.id] = task
        if self._tasks:
            print(f"[Renderfin][Queue] resurrected {len(self._tasks)} task(s)")

    # ---------- public API ----------

    async def enqueue(
        self,
        prompt: RenderPrompt,
        *,
        queue_class: str = "interactive",
        logical_owner_task_id: str = "",
        prepare: Optional[Any] = None,
    ) -> RenderTask:
        token = routing.scheduling_token(prompt)
        workflow_file, forced = routing.resolve_workflow_file(prompt)
        ext = routing.output_extension(prompt)
        normalized_queue = (
            "collection_background"
            if str(queue_class or "").strip().lower() == "collection_background"
            else "interactive"
        )
        task = RenderTask(
            prompt=prompt,
            workflow=token,
            workflow_file=workflow_file,
            output_ext=ext,
            queue_class=normalized_queue,
            logical_owner_task_id=str(logical_owner_task_id or ""),
            workload_class=(
                "collection_background"
                if normalized_queue == "collection_background"
                else "comfy"
            ),
        )
        if priority.enabled():
            # The tier's broker class (mplus -> ai_vision, autorig ->
            # autorig_interactive, ...): it orders boxes by reserve role in
            # _pick_server; the broker itself is asked for broker_lease_class.
            task.workload_class = priority.workload_class(priority.task_tier(task))
        task.output_url = (
            f"{config.PUBLIC_BASE_URL}/render/{prompt.user_name}/{task.id}{ext}"
        )
        if prepare is not None:
            # Before the task is visible to the pump (Upscale 2x moves its
            # admitted clip in and attaches the plan here).
            prepare(task)
        self._tasks[task.id] = task
        await self._persist(task)
        # A node rendered again from another Render press (another tab, a
        # reopened link) replaces what the same node still has waiting: two
        # jobs for one socket would only ever keep the newer result.
        if prompt.graph_id and prompt.node_id and prompt.submit_session:
            stale = [
                other.id for other in self._tasks.values()
                if other.id != task.id and other.status == TASK_PENDING
                and other.prompt.graph_id == prompt.graph_id
                and other.prompt.node_id == prompt.node_id
                and other.prompt.submit_session != prompt.submit_session
                # Render pressed again without a change keeps the job that is
                # already waiting (2026-09-29): only a changed node replaces it.
                and (not prompt.node_signature or not other.prompt.node_signature
                     or other.prompt.node_signature != prompt.node_signature)
            ]
            for other_id in stale:
                await self.cancel(other_id, reason=GRAPH_SUPERSEDED_REASON)
            if stale:
                print(f"[Renderfin][Queue] graph {prompt.graph_id} node {prompt.node_id}: "
                      f"{len(stale)} queued job(s) replaced by a newer Render")
        return task

    # ---------- graph binding (2026-09-28) ----------

    def graph_tasks(self, graph_id: str) -> List[RenderTask]:
        graph_id = str(graph_id or "")
        if not graph_id:
            return []
        return [task for task in self.all_tasks() if task.prompt.graph_id == graph_id]

    def graph_summary(self, graph_id: str) -> Dict[str, Any]:
        """How much of the queue is this graph's, and how much is everybody else's."""
        mine = self.graph_tasks(graph_id)
        pending = [t for t in self._tasks.values() if t.status == TASK_PENDING]
        rendering = [t for t in self._tasks.values() if t.status == TASK_RENDERING]
        mine_pending = [t for t in mine if t.status == TASK_PENDING]
        mine_rendering = [t for t in mine if t.status == TASK_RENDERING]
        return {
            "graph_id_string": str(graph_id or ""),
            "queued_int": len(mine_pending),
            "running_int": len(mine_rendering),
            "other_queued_int": len(pending) - len(mine_pending),
            "other_running_int": len(rendering) - len(mine_rendering),
            "total_queued_int": len(pending),
            "total_running_int": len(rendering),
            "tasks_array": [
                {"id": t.id, "status": t.status, "node_id_string": t.prompt.node_id,
                 "node_signature_string": t.prompt.node_signature,
                 "submit_session_string": t.prompt.submit_session,
                 "workflow": t.workflow, "created_at": t.created_at}
                for t in mine if t.status in (TASK_PENDING, TASK_RENDERING)
            ],
        }

    async def cancel_stale_for_graph(
        self, graph_id: str, wanted: Dict[str, str], *, reason: str = "",
        identities: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        """Stand down this graph's queued jobs its current nodes do not want.

        `wanted` maps every node the graph still runs (present, not bypassed)
        to its current signature. A queued task whose node is missing from it,
        or whose signature at submit time differs, renders something the graph
        no longer shows, so it is cancelled. Running jobs are left alone: the
        GPU minutes are spent and the editor discards a stale result itself.
        A task submitted without a signature (an older editor, a node the
        stored graph did not have yet) is judged by node presence only.
        """
        reason = reason or GRAPH_STALE_REASON
        cancelled: List[Dict[str, str]] = []
        kept = 0
        for task in list(self._tasks.values()):
            if task.status != TASK_PENDING or task.prompt.graph_id != str(graph_id or ""):
                continue
            node_id = task.prompt.node_id
            current = wanted.get(node_id)
            if current is None:
                why = "node gone or bypassed"
            elif task.prompt.node_signature and str(current) != task.prompt.node_signature:
                why = "node changed"
            else:
                kept += 1
                continue
            if await self.cancel(task.id, reason=reason + " (" + why + ")"):
                cancelled.append({"id": task.id, "node_id_string": node_id, "why_string": why})
                if why == "node changed":
                    print(f"[Renderfin][Queue] graph {graph_id} node {node_id} changed: "
                          f"was {task.prompt.node_identity[:1200]} || now {(identities or {}).get(node_id, '')[:1200]}")
        if cancelled:
            print(f"[Renderfin][Queue] graph {graph_id}: {len(cancelled)} stale queued job(s) "
                  f"cancelled, {kept} kept")
        return {"graph_id_string": str(graph_id or ""), "cancelled_int": len(cancelled),
                "kept_int": kept, "cancelled_array": cancelled}

    async def cancel_graph_pending(self, graph_id: str, *, task_ids: Optional[List[str]] = None,
                                   reason: str = "") -> Dict[str, Any]:
        """Stand down every queued job of a graph (or the listed subset of them)."""
        reason = reason or "cancelled: this graph's queue was cleared"
        allowed = set(task_ids) if task_ids is not None else None
        cancelled = 0
        for task in list(self._tasks.values()):
            if task.status != TASK_PENDING or task.prompt.graph_id != str(graph_id or ""):
                continue
            if allowed is not None and task.id not in allowed:
                continue
            if await self.cancel(task.id, reason=reason):
                cancelled += 1
        running = sum(1 for t in self._tasks.values()
                      if t.status == TASK_RENDERING and t.prompt.graph_id == str(graph_id or ""))
        return {"graph_id_string": str(graph_id or ""), "cancelled_int": cancelled,
                "running_untouched_int": running}

    def get(self, task_id: str) -> Optional[RenderTask]:
        return self._tasks.get(task_id)

    def find_by_output_url(self, output_url: str) -> Optional[RenderTask]:
        output_url = (output_url or "").strip()
        for task in self._tasks.values():
            if task.output_url == output_url:
                return task
        return None

    def all_tasks(self) -> List[RenderTask]:
        return sorted(self._tasks.values(), key=lambda t: t.created_at, reverse=True)

    def queue_position(self, task_id: str) -> Dict[str, int]:
        """Where this task is in the line, and how long the line is.

        Only a task that is still waiting has a place in it; one already on a
        card is not queued behind anything.
        """
        return pending_queue_position(self._tasks.values(), task_id)

    async def cancel_all_pending(
        self, *, reason: str = "queue cleared by an administrator"
    ) -> Dict[str, int]:
        """Stand down everything that has not started; touch nothing that has.

        A render already on a card has spent real GPU minutes and its output is
        usually still wanted, so clearing the queue means clearing the *queue*.
        The list is taken before anything is cancelled, because the pump is
        free to start one of these while this runs; a task that begins in the
        meantime simply fails the Pending check and is left alone.
        """
        waiting = [task.id for task in self._tasks.values() if task.status == TASK_PENDING]
        cancelled = 0
        for task_id in waiting:
            task = self._tasks.get(task_id)
            if task is None or task.status != TASK_PENDING:
                continue
            if await self.cancel(task_id, reason=reason):
                cancelled += 1
        running = sum(1 for task in self._tasks.values() if task.status == TASK_RENDERING)
        return {
            "cancelled_int": cancelled,
            "running_untouched_int": running,
            "pending_seen_int": len(waiting),
        }

    # ---------- restart resume (owner rule 2026-10-11) ----------

    async def _free_box_after_restart(self, box: str, prompt_id: str) -> str:
        """Take this task's old prompt off its box before it is dispatched again.

        Only that prompt is touched: deleted while it waits, interrupted (and
        the card freed) while it runs. Another client's prompt is never hit.
        """
        server = self.registry.get(box) if box else None
        if server is None or self._client is None or not prompt_id:
            return "no box"
        ids = await comfy_adapter.running_prompt_ids(self._client, server, timeout=8.0)
        if ids is None:
            return "box did not answer"
        running, waiting = ids
        try:
            if prompt_id in waiting:
                base = comfy_adapter._validate_server_url(server.render_server_url)
                await self._client.post(f"{base}/queue", json={"delete": [prompt_id]}, timeout=10.0,
                                        auth=comfy_adapter._auth_for(server))
                return "deleted from the box queue"
            if prompt_id in running:
                await comfy_adapter.interrupt(self._client, server)
                await comfy_adapter.free_memory(self._client, server, timeout=10.0)
                return "interrupted and freed"
        except Exception as exc:
            return f"free failed: {exc}"[:160]
        return "already gone"

    async def _rearm_after_restart(self, task: RenderTask, *, why: str) -> bool:
        """Put an interrupted task back in the queue under its own id.

        The output URL is the task id, so the result lands where the caller
        already looks and nothing is rendered twice. False (and the task
        fails with RESTART_RESUME_EXHAUSTED) once the cap is used up.
        """
        box = str(task.server_name or "")
        old_prompt_id = str(task.comfy_prompt_id or "")
        if int(task.restart_resumes or 0) >= config.RESTART_RESUME_MAX:
            task.status = TASK_ERROR
            task.error = (f"{config.RESTART_RESUME_EXHAUSTED}: interrupted by "
                          f"{task.restart_resumes + 1} server restarts")
            task.notice = ""
            task.finished_at = time.time()
            await self._persist(task)
            print(f"[Renderfin][Queue] task {task.id} not resumed: restart cap {config.RESTART_RESUME_MAX} used up")
            return False
        freed = await self._free_box_after_restart(box, old_prompt_id) if box else "no box"
        task.restart_resumes = int(task.restart_resumes or 0) + 1
        task.recovery_log.append(f"{why}@{box or '-'}")
        if old_prompt_id and old_prompt_id not in task.retired_comfy_prompt_ids:
            task.retired_comfy_prompt_ids.append(old_prompt_id)
        task.status = TASK_PENDING
        task.error = ""
        task.notice = config.RESUMED_NOTICE
        task.server_name = ""
        task.comfy_prompt_id = ""
        task.started_at = 0
        task.finished_at = 0
        task.submit_failures = 0
        # A fresh admission identity, exactly as a lease retry does.
        task.workload_request_id = f"rf_{uuid.uuid4().hex}"
        task.workload_lease_id = ""
        task.workload_physical_resource_id = ""
        task.workload_node_id = ""
        task.workload_lease_state = "waiting"
        task.workload_heartbeat_at = 0
        task.managed_prompt = False
        task.host_comfy_registered = False
        task.artifact_sha256 = ""
        task.output_path = ""
        task.extra_outputs = {}
        task.output_meta = None
        await self._persist(task)
        print(f"[Renderfin][Queue] task {task.id} resumed after a restart "
              f"({task.restart_resumes}/{config.RESTART_RESUME_MAX}, was on {box or '-'}: {freed})")
        return True

    def _revive_refusal(self, task: RenderTask, now: float, window: Optional[float]) -> str:
        """'' when a restart cancelled this task and it may come back, else why not."""
        if task.status != TASK_ERROR:
            return "not cancelled (" + str(task.status) + ")"
        if not str(task.error or "").startswith("cancelled: server restarted"):
            return "not cancelled by a restart"
        if task.output_path:
            return "already has its output"
        if window is not None and now - float(task.finished_at or task.created_at or 0) > window:
            return "cancelled too long ago"
        if int(task.restart_resumes or 0) >= config.RESTART_RESUME_MAX:
            return "restart cap used up"
        graph, node = task.prompt.graph_id, task.prompt.node_id
        if graph and node and any(
            other.id != task.id and other.created_at > task.created_at
            and other.prompt.graph_id == graph and other.prompt.node_id == node
            for other in self._tasks.values()
        ):
            return "superseded by a newer Render of the same node"
        return ""

    async def resume_after_restart(
        self, *, task_ids: Optional[List[str]] = None, dry_run: bool = False,
        window_seconds: Optional[float] = None, reason: str = "",
    ) -> Dict[str, Any]:
        """Bring back the jobs a server restart cancelled (owner rule 2026-10-11).

        Without ids: every job a restart cancelled within the revive window.
        With ids: exactly those, whatever their age. Same task id, same output.
        """
        now = time.time()
        wanted = [str(t) for t in task_ids] if task_ids else None
        window = None if wanted else (config.RESTART_REVIVE_WINDOW_SECONDS
                                      if window_seconds is None else float(window_seconds))
        pool = ([self._tasks[t] for t in wanted if t in self._tasks] if wanted
                else sorted(self._tasks.values(), key=lambda t: t.created_at))
        revived: List[Dict[str, Any]] = []
        skipped: List[Dict[str, Any]] = []
        for task in pool:
            why = self._revive_refusal(task, now, window)
            if why:
                if wanted or str(task.error or "").startswith("cancelled: server restarted"):
                    skipped.append({"id": task.id, "why_string": why})
                continue
            row = {"id": task.id, "workflow": task.workflow, "user_name": task.prompt.user_name,
                   "graph_id_string": task.prompt.graph_id, "node_id_string": task.prompt.node_id,
                   "was_on_string": task.server_name, "output_url_string": task.output_url}
            if not dry_run:
                await self._rearm_after_restart(task, why="revive")
            revived.append(row)
        for missing in (t for t in (wanted or []) if t not in self._tasks):
            skipped.append({"id": missing, "why_string": "unknown task"})
        if revived and not dry_run:
            print(f"[Renderfin][Queue] RESUME ({reason or 'api'}): revived {len(revived)} "
                  f"job(s) a restart cancelled: {[r['id'] for r in revived]}")
        return {"dry_run_bool": bool(dry_run), "policy_string": config.RESTART_POLICY,
                "revived_int": len(revived), "revived_array": revived, "skipped_array": skipped[:50],
                "resume_cap_int": config.RESTART_RESUME_MAX}

    def farm_snapshot(self) -> Dict[str, Any]:
        """Everything queued or on a card, by box and by owner (for the reset dialog)."""
        active = [t for t in self._tasks.values() if t.status in (TASK_PENDING, TASK_RENDERING)]
        by_box: Dict[str, int] = {}
        by_owner: Dict[str, int] = {}
        by_workflow: Dict[str, int] = {}
        for task in active:
            if task.status == TASK_RENDERING:
                box = task.server_name or "?"
                by_box[box] = by_box.get(box, 0) + 1
            owner = str(getattr(task.prompt, "user_name", "") or "?")
            by_owner[owner] = by_owner.get(owner, 0) + 1
            workflow = str(task.workflow or "?")
            by_workflow[workflow] = by_workflow.get(workflow, 0) + 1
        return {
            "queued_int": sum(1 for t in active if t.status == TASK_PENDING),
            "running_int": sum(1 for t in active if t.status == TASK_RENDERING),
            "running_by_box_object": by_box,
            "by_owner_object": by_owner,
            "by_workflow_object": by_workflow,
            "task_ids_array": [t.id for t in active],
            "boxes_array": [s.render_server_name for s in self.registry.all()],
        }

    @staticmethod
    def _outside_the_farm_reset(task: RenderTask) -> bool:
        """Hunyuan 3D conversions and the Telegram character pipeline are not
        graph renders: a restart must not throw away their long jobs."""
        return (str(task.workflow or "") == routing.WORKFLOW_IMAGE_TO_3D
                or bool(getattr(task, "logical_owner_task_id", "")))

    async def reset_farm(self, *, dry_run: bool = False,
                         reason: str = "cancelled: farm reset by an administrator",
                         spare_non_graph: bool = False) -> Dict[str, Any]:
        """Cancel every queued and running task and empty each box's ComfyUI queue.

        Only the render-worker ComfyUI instances in this registry are touched
        (their prompt queue is cleared and the current prompt interrupted);
        results, caches and models stay where they are.
        """
        summary = self.farm_snapshot()
        if dry_run:
            summary["dry_run_bool"] = True
            # What a restart does with them (2026-10-11): nothing is cancelled.
            summary["restart_policy_string"] = config.RESTART_POLICY
            summary["on_restart_string"] = (
                "wiped" if config.WIPE_QUEUE_ON_START else
                "resumed: queued stay queued, running are followed on their box or re-queued "
                f"under the same id (at most {config.RESTART_RESUME_MAX}x per task)")
            return summary
        cancelled_queued = cancelled_running = 0
        for task_id in list(summary["task_ids_array"]):
            task = self._tasks.get(task_id)
            if task is None or task.status not in (TASK_PENDING, TASK_RENDERING):
                continue
            if spare_non_graph and self._outside_the_farm_reset(task):
                continue
            was_running = task.status == TASK_RENDERING
            if await self.cancel(task_id, reason=reason):
                if was_running:
                    cancelled_running += 1
                else:
                    cancelled_queued += 1
        boxes: Dict[str, str] = {}
        if self._client is not None:
            for server in self.registry.all():
                name = server.render_server_name
                if (server.status or "") != "online":
                    boxes[name] = "skipped (" + (server.status or "unknown") + ")"
                    continue
                try:
                    base = comfy_adapter._validate_server_url(server.render_server_url)
                    auth = comfy_adapter._auth_for(server)
                    await self._client.post(f"{base}/queue", json={"clear": True}, timeout=15.0, auth=auth)
                    await self._client.post(f"{base}/interrupt", timeout=15.0, auth=auth)
                    boxes[name] = "cleared"
                except Exception as exc:
                    boxes[name] = f"unreachable: {exc}"[:200]
        summary.update({
            "dry_run_bool": False,
            "cancelled_queued_int": cancelled_queued,
            "cancelled_running_int": cancelled_running,
            "boxes_object": boxes,
            "after_object": {k: v for k, v in self.farm_snapshot().items() if k != "task_ids_array"},
        })
        print(f"[Renderfin][Queue] FARM RESET: cancelled {cancelled_queued} queued, "
              f"{cancelled_running} running; boxes {boxes}")
        return summary

    async def cancel(self, task_id: str, *, reason: str = "cancelled") -> bool:
        """Stop a queued/running task and best-effort interrupt the worker."""
        task = self._tasks.get(task_id)
        if task is None or task.status in (TASK_DONE, TASK_ERROR):
            return False
        # Our own interrupt must not read as "interrupted from outside" (which
        # is retried) if the poller sees the history before _fail below runs.
        self._cancelling.add(task_id)
        try:
            if task.status == TASK_RENDERING and task.server_name and self._client is not None:
                server = self.registry.get(task.server_name)
                if server is not None:
                    try:
                        await comfy_adapter.interrupt(self._client, server)
                    except Exception as exc:
                        print(f"[Renderfin][Queue] interrupt {task.server_name} failed: {exc}")
            await self._fail(task, reason)
        finally:
            self._cancelling.discard(task_id)
        return True

    async def wait_for(self, task_id: str, timeout: float = 1800) -> RenderTask:
        """Convenience for in-process callers (character_gen)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            task = self._tasks.get(task_id)
            if task is None:
                raise KeyError(task_id)
            if task.status in (TASK_DONE, TASK_ERROR):
                return task
            await asyncio.sleep(2.0)
        raise TimeoutError(f"render task {task_id} timed out")

    # ---------- persistence ----------

    def _sweep_upscale_sources(self) -> int:
        """Remove kept Upscale 2x originals whose task is no longer queued or running."""
        root = _upscale_sources_root()
        live = {
            task.id for task in self._tasks.values()
            if task.status in (TASK_PENDING, TASK_RENDERING)
        }
        removed = 0
        for folder in (root.iterdir() if root.is_dir() else []):
            if folder.name in live:
                continue
            shutil.rmtree(folder, ignore_errors=True) if folder.is_dir() else folder.unlink(missing_ok=True)
            removed += 1
        try:
            from . import upscale_video

            removed += upscale_video.sweep_aged()
        except Exception as exc:
            print(f"[Renderfin][Queue] upscale sweep failed: {exc}")
        if removed:
            print(f"[Renderfin][Queue] swept {removed} orphaned upscale file(s)")
        return removed

    # ---------- Upscale 2x of a clip, in segments (2026-11-07) ----------

    @staticmethod
    def _upscale_waiting_for_split(task: RenderTask) -> bool:
        if (task.prompt.type or "").strip().lower() != UPSCALE_VIDEO_TYPE:
            return False
        return not (task.upscale_plan or {}).get("ready_bool")

    def _ensure_upscale_split(self, task: RenderTask) -> None:
        job = self._upscale_splits.get(task.id)
        if job is not None and not job.done():
            return
        self._upscale_splits[task.id] = asyncio.create_task(self._split_upscale(task))

    async def _split_upscale(self, task: RenderTask) -> None:
        """Admit (if not yet) and cut the clip into pieces, off the pump."""
        from . import upscale_video

        try:
            if task.upscale_plan is None:
                # Queued by a caller that did not admit the clip itself.
                task.stage_string = "checking the clip"
                assert self._client is not None
                task.upscale_plan = await upscale_video.admit(
                    self._client, str(task.prompt.control_video_url or ""),
                    upscale_video.source_path(task.id))
                task.segments_int = int(task.upscale_plan["segments_int"])
            task.stage_string = "splitting the clip into segments"
            plan = await upscale_video.split(task.id, task.upscale_plan)
            if task.status != TASK_PENDING:
                return  # cancelled meanwhile; its directory is swept
            task.upscale_plan = plan
            task.segments_int = int(plan["segments_int"])
            task.segments_done_int = 0
            task.stage_string = f"queued: {task.segments_int} segment(s)"
            await self._persist(task)
            print(f"[Renderfin][Queue] upscale {task.id}: {plan['frames_int']} frames at "
                  f"{plan['fps_string']} fps in {task.segments_int} segment(s) of "
                  f"{plan['frames_per_segment_int']}")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if task.status == TASK_PENDING:
                error = str(exc) if isinstance(exc, upscale_video.UpscaleError) \
                    else f"upscale_segment_failed: {exc}"
                await self._fail(task, error)
        finally:
            self._upscale_splits.pop(task.id, None)

    async def _finish_upscale_piece(
        self, task: RenderTask, server: RenderServer, data: bytes, out_path: Path
    ) -> bool:
        """Keep one enlarged piece; True once the whole clip is at ``out_path``.

        Before the last piece: the next one goes straight to the same box (or
        back to the queue when that fails). After it: the pieces are joined
        and given the source's own sound. A failure there fails the task; the
        rendered picture stays in the diagnostics folder, never at the output
        URL.
        """
        from . import upscale_video

        plan = task.upscale_plan
        if not plan or not plan.get("ready_bool"):
            # A single-prompt render queued by an older release: one piece.
            plan = None
        index = int(task.segments_done_int or 0)
        try:
            if plan is None:
                upscale_video.work_dir(task.id).mkdir(parents=True, exist_ok=True)
                (upscale_video.work_dir(task.id) / "joined.mp4").write_bytes(data)
            else:
                await upscale_video.store_output(task.id, plan, index, data)
        except upscale_video.UpscaleError as exc:
            await self._fail(task, str(exc))
            return False
        if plan is not None and index + 1 < int(plan["segments_int"]):
            await self._next_upscale_piece(task, server, index + 1)
            return False
        task.segments_done_int = int(plan["segments_int"]) if plan else 1
        task.segments_int = task.segments_int or 1
        task.stage_string = "joining segments and muxing the original audio"
        final = upscale_video.work_dir(task.id) / "final.mp4"
        try:
            if plan is None:
                source = upscale_video.source_path(task.id)
                if not source.is_file():
                    raise upscale_video.UpscaleError(
                        "audio_remux_failed", "the source clip is no longer on the server")
                try:
                    meta = await video_input.remux_source_audio(
                        upscale_video.work_dir(task.id) / "joined.mp4", source, final)
                except video_input.VideoInputError as exc:
                    raise upscale_video.UpscaleError("audio_remux_failed", str(exc)[-400:]) from None
                meta.update({"segments_int": 1})
            else:
                meta = await upscale_video.assemble(task.id, plan, final)
            _atomic_fsync_bytes(out_path, final.read_bytes())
        except Exception as exc:
            kept = upscale_video.keep_for_diagnostics(task.id)
            error = str(exc) if isinstance(exc, upscale_video.UpscaleError) \
                else f"audio_remux_failed: {exc}"
            print(f"[Renderfin][Queue] upscale {task.id} failed at the end ({error[:200]}); "
                  f"rendered picture kept in {kept}")
            await self._fail(task, error)
            return False
        task.output_path = str(out_path)
        task.output_meta = meta
        task.stage_string = "done"
        _drop_upscale_source(task.id)
        return True

    async def _next_upscale_piece(self, task: RenderTask, server: RenderServer, index: int) -> None:
        """Close the finished piece's prompt and submit piece ``index``."""
        from . import upscale_video

        if task.workload_lease_id and task.managed_prompt:
            try:
                await workload_lease.host_comfy_control(
                    self._client, server=server, action="complete",
                    prompt_id=task.comfy_prompt_id, logical_task_id=task.id,
                    lease_id=task.workload_lease_id, request_id=task.workload_request_id,
                    artifact_sha256=task.artifact_sha256)
            except Exception as exc:
                print(f"[Renderfin][Queue] piece prompt completion for {task.id} deferred: {exc}")
        # The finished prompt's lease is released as completed. The task stays
        # Rendering (the pump never dispatches it twice) with a fresh identity
        # and no prompt id: a restart from here re-queues it at this piece.
        if task.workload_lease_id:
            await self._release_workload(task, outcome="completed")
        old_prompt_id = str(task.comfy_prompt_id or "")
        if old_prompt_id and old_prompt_id not in task.retired_comfy_prompt_ids:
            task.retired_comfy_prompt_ids.append(old_prompt_id)
        task.comfy_prompt_id = ""
        task.started_at = 0
        task.artifact_sha256 = ""
        task.workload_request_id = f"rf_{uuid.uuid4().hex}"
        task.workload_lease_id = ""
        task.workload_lease_state = "waiting"
        task.managed_prompt = False
        task.host_comfy_registered = False
        task.segments_done_int = index
        task.stage_string = f"upscaling segment {index + 1}/{task.segments_int}"
        await self._persist(task)
        try:
            await self._ensure_workload_lease(task, server)
            await self._submit_task(task, server)
        except upscale_video.UpscaleError as exc:
            await self._fail(task, str(exc))
        except Exception as exc:
            print(f"[Renderfin][Queue] piece {index + 1} of {task.id} back to the queue: {exc}")
            await self._release_workload(task, outcome="released", retry=True)

    async def _persist(self, task: RenderTask) -> None:
        if self._db is None:
            return
        await self._db.execute(
            "INSERT INTO render_tasks(id, payload, status, created_at) VALUES(?,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET payload=excluded.payload, status=excluded.status",
            (task.id, task.model_dump_json(), task.status, task.created_at),
        )
        await self._db.commit()

    # ---------- pump ----------

    async def _pump(self) -> None:
        while not self._stopped.is_set():
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                print(f"[Renderfin][Queue] pump error: {exc}")
            try:
                await asyncio.wait_for(
                    self._stopped.wait(), timeout=config.PUMP_TICK_SECONDS
                )
            except asyncio.TimeoutError:
                pass

    async def tick(self) -> None:
        """One scheduler pass (kept separate for tests)."""
        # Finished jobs release their GPU before another walk of the backlog.
        await self._poll_rendering()
        self._tick_count += 1
        if self._tick_count % 200 == 0:
            counts: Dict[str, int] = {}
            for t in self._tasks.values():
                counts[t.status] = counts.get(t.status, 0) + 1
            print(f"[Renderfin][Queue] heartbeat tick={self._tick_count} tasks={counts}")
        if self._tick_count % config.STATUS_REFRESH_TICKS == 1:
            await self._refresh_servers()
        if self._tick_count % 10 == 1:
            await self._reconcile_terminal_leases()
        if self._tick_count % 600 == 0:
            self._sweep_upscale_sources()
        now = time.time()
        if now - self._last_dispatch >= config.DISPATCH_INTERVAL_SECONDS:
            # dispatch in parallel: keep going while there are pending tasks
            # AND free capable servers (one in-flight task per server)
            for _ in range(max(1, len(self.registry.all()))):
                if not await self._dispatch_one():
                    break
            self._last_dispatch = now

    @staticmethod
    def _uses_managed_artifact_spool(
        task: RenderTask, server: RenderServer
    ) -> bool:
        # Once a durable handshake has started, status-probe drift cannot send
        # the task back through legacy /view + /complete.
        return bool(task.managed_comfy_artifact_spool_state) or bool(
            task.managed_prompt
            and task.workload_lease_id
            and getattr(
                server, "managed_comfy_artifact_spool_required_bool", False
            )
        )

    @staticmethod
    def _managed_bundle_is_durable(task: RenderTask) -> bool:
        if not (
            task.output_path
            and workload_lease.verify_central_artifact(
                Path(task.output_path),
                expected_sha256=task.artifact_sha256,
                expected_size=task.managed_comfy_artifact_size_int,
            )
        ):
            return False
        ptype = str(task.prompt.type or "").strip().lower()
        if ptype in {"t_pose", "t_poses"}:
            return bool(
                task.managed_comfy_isolated_output_path
                and workload_lease.verify_central_artifact(
                    Path(task.managed_comfy_isolated_output_path),
                    expected_sha256=task.managed_comfy_isolated_sha256,
                    expected_size=task.managed_comfy_isolated_size_int,
                )
            )
        return True

    async def _ack_managed_artifact(
        self, task: RenderTask, server: RenderServer
    ) -> Dict[str, Any]:
        assert self._client is not None
        if not self._managed_bundle_is_durable(task):
            raise workload_lease.HostComfyArtifactWait(
                "central_managed_comfy_bundle_not_durable", 2
            )
        expected_receipt = _bundle_receipt_id(task)
        if (
            task.managed_comfy_central_persistence_receipt_id_string
            != expected_receipt
        ):
            raise workload_lease.HostComfyArtifactWait(
                "central_managed_comfy_bundle_receipt_mismatch", 2
            )
        return await workload_lease.host_comfy_ack_artifact(
            self._client,
            server=server,
            prompt_id=task.comfy_prompt_id,
            logical_task_id=task.id,
            lease_id=task.workload_lease_id,
            request_id=task.workload_request_id,
            artifact_sha256=task.artifact_sha256,
            artifact_size_int=task.managed_comfy_artifact_size_int,
            central_persistence_receipt_id_string=expected_receipt,
        )

    async def _reconcile_terminal_leases(self) -> None:
        """Finish a lost-response completion handshake after restart."""
        if self._client is None:
            return
        for task in list(self._tasks.values()):
            if not (
                task.status == TASK_DONE
                and task.artifact_sha256
                and task.managed_prompt
                and task.workload_lease_id
                and task.server_name
                and task.comfy_prompt_id
            ):
                continue
            server = self.registry.get(task.server_name)
            if server is None:
                continue
            try:
                if self._uses_managed_artifact_spool(task, server):
                    result = await self._ack_managed_artifact(task, server)
                    if _host_terminal_outcome(
                        result, task, action="ack"
                    ) != "completed":
                        continue
                else:
                    result = await workload_lease.host_comfy_control(
                        self._client,
                        server=server,
                        action="complete",
                        prompt_id=task.comfy_prompt_id,
                        logical_task_id=task.id,
                        lease_id=task.workload_lease_id,
                        request_id=task.workload_request_id,
                        artifact_sha256=task.artifact_sha256,
                    )
                    if _host_terminal_outcome(
                        result, task, action="complete"
                    ) != "completed":
                        continue
                await self._release_workload(task, outcome="completed")
            except Exception as exc:
                print(
                    f"[Renderfin][Queue] terminal lease reconciliation "
                    f"deferred for {task.id}: {exc}"
                )

    async def _refresh_servers(self) -> None:
        assert self._client is not None
        for server in self.registry.all():
            online = await comfy_adapter.check_server_online(self._client, server)
            identity_ok = await workload_lease.refresh_managed_identity(
                self._client, server
            )
            identity_ok = self._broker_identity_fallback(server, identity_ok)
            new_status = "online" if online and identity_ok else "offline"
            if server.status != new_status or workload_lease.managed_server(server):
                server.status = new_status
                self.registry.save(server)
        if config.OOM_RECOVERY_ENABLED:
            await self._refresh_box_vram()

    def _broker_identity_fallback(self, server: RenderServer, identity_ok: bool) -> bool:
        """RENDERFIN_WORKLOAD_BROKER_UNVERIFIED=unmanaged: a managed box whose
        machine identity did not verify keeps dispatching without a central
        lease (as with the broker off) instead of going offline. A box with a
        leased task still bound to it stays fail-closed: that lease must
        reconcile on the verified path."""
        name = server.render_server_name
        fallback = bool(
            not identity_ok
            and workload_lease.enabled()
            and workload_lease.managed_server(server)
            and config.WORKLOAD_BROKER_UNVERIFIED == "unmanaged"
            and not any(
                t.workload_lease_id and t.server_name == name
                for t in self._tasks.values()
                if t.status in (TASK_PENDING, TASK_RENDERING)
            )
        )
        if fallback:
            if name not in self._broker_unmanaged:
                print(f"[Renderfin][Queue] {name}: workload identity not verified; "
                      f"dispatching without a broker lease (RENDERFIN_WORKLOAD_BROKER_UNVERIFIED=unmanaged)")
            self._broker_unmanaged.add(name)
            return True
        if name in self._broker_unmanaged and identity_ok:
            print(f"[Renderfin][Queue] {name}: workload identity verified; broker leases resume")
        self._broker_unmanaged.discard(name)
        return identity_ok

    # ---------- GPU budget (2026-09-29) ----------

    async def _refresh_box_vram(self) -> None:
        """Measure each online box's VRAM from /system_stats every few minutes."""
        now = time.time()
        due = [
            server for server in self.registry.all()
            if server.status == "online"
            and now - self._box_vram.get(server.render_server_name, (0.0, 0, 0))[0]
            >= config.BOX_VRAM_REFRESH_SECONDS
        ]
        if not due:
            return
        results = await asyncio.gather(
            *(comfy_adapter.system_stats(self._client, server) for server in due),
            return_exceptions=True,
        )
        for server, stats in zip(due, results):
            total, free = gpu_budget.vram_from_stats(stats) if isinstance(stats, dict) else (0, 0)
            if total:
                self._box_vram[server.render_server_name] = (now, total, free)

    def _box_vram_bytes(self, server: RenderServer) -> int:
        """The card size: measured when the box told us, else the static table."""
        measured = self._box_vram.get(server.render_server_name)
        if measured and measured[1] > 0:
            return int(measured[1])
        gib = gpu_budget.static_vram_gb().get(server.render_server_name.lower())
        return int(gib * 2 ** 30) if gib else 0

    def _hard_fit(self, server: RenderServer, task: RenderTask) -> Tuple[bool, str]:
        """Is the job within this box's VRAM budget? (fits, why not)."""
        if not config.OOM_RECOVERY_ENABLED:
            return True, ""
        fam = gpu_budget.task_family(task)
        cost = gpu_budget.task_cost(task)
        vram = self._box_vram_bytes(server)
        budget = gpu_budget.budget_pxf(fam, vram)
        if budget is None or not cost or cost <= budget:
            return True, ""
        return False, (
            f"{vram / 2 ** 30:.0f} GB takes {budget / 1e6:.0f}M px-frames of "
            f"{fam}, this job is {cost / 1e6:.0f}M"
        )

    def _oom_ceiling(self, box: str, fam: Optional[str], now: float) -> Optional[int]:
        if not fam:
            return None
        entry = self._oom_ceilings.get((box, fam))
        if not entry:
            return None
        cost, until = entry
        if until <= now:
            self._oom_ceilings.pop((box, fam), None)
            return None
        return cost

    def _soft_reason(
        self, server: RenderServer, task: RenderTask, now: float
    ) -> Optional[Tuple[str, str]]:
        """Rules that keep a task off a box only while another box can take it."""
        if not config.OOM_RECOVERY_ENABLED:
            return None
        name = server.render_server_name
        if name in (task.avoid_servers or []):
            events = [event for event in task.recovery_log if event.endswith("@" + name)]
            return ("avoid", ", ".join(events[-2:]) or name)
        fam = gpu_budget.task_family(task)
        cost = gpu_budget.task_cost(task)
        ceiling = self._oom_ceiling(name, fam, now)
        if ceiling is not None and cost and cost >= ceiling:
            return ("oom-ceiling", f"{ceiling / 1e6:.0f}M px-frames")
        return None

    def _soft_relax(
        self,
        token: str,
        task: Optional[RenderTask],
        eligible_names: Optional[set[str]],
        now: float,
    ) -> bool:
        """May the task go back to a box it failed on?

        Only when no online box that can run it passes the soft rules while at
        least one passes the hard budget: then the same box, after its
        restart, is the only way to run the job ("otherwise on the same box
        after the restart"). A busy or restarting box that fits still counts
        as an alternative worth waiting for.
        """
        if task is None or not config.OOM_RECOVERY_ENABLED:
            return False
        if not task.avoid_servers and not self._oom_ceilings:
            return False
        live = [
            server for server in self.registry.all()
            if server.status == "online"
            and _matches_render(server, token, task)
            and (eligible_names is None or server.render_server_name in eligible_names)
            and self._hard_fit(server, task)[0]
        ]
        return bool(live) and all(
            self._soft_reason(server, task, now) is not None for server in live
        )

    def _too_large_for_farm(self, task: RenderTask) -> str:
        """Error text when no registered box that runs the token can hold the job."""
        if not config.OOM_RECOVERY_ENABLED:
            return ""
        fam = gpu_budget.task_family(task)
        cost = gpu_budget.task_cost(task)
        if not fam or not cost:
            return ""
        able = [s for s in self.registry.all() if _matches_render(s, task.workflow, task)]
        if not able:
            return ""
        best_name, best = gpu_budget.best_budget(
            (s.render_server_name, gpu_budget.budget_pxf(fam, self._box_vram_bytes(s)))
            for s in able
        )
        if best is None or cost <= best:
            return ""
        return (
            f"Too large for the render farm: {gpu_budget.describe_job(task)}; "
            f"the biggest box that runs it ({best_name}) takes {best / 1e6:.0f}M "
            f"- lower the size or the frame count"
        )

    def _autorig_waiting_for(self, server: RenderServer) -> str:
        """The id of an AutoRig task waiting that this priority box could run, else ''."""
        for other in self._tasks.values():
            if other.status == TASK_PENDING and is_autorig(other) and _matches_render(server, other.workflow, other):
                return other.id
        return ""

    async def _preempt_for_autorig(self, task: RenderTask) -> bool:
        """Owner 2026-10-15: an AutoRig task that waited AUTORIG_PREEMPT_SECONDS with
        no free capable box takes a priority box (worker-4090) from a running
        non-AutoRig render. The victim's prompt is taken off the box and the
        victim goes back to pending under its own id (its output URL stays), as
        a restart resume does, without spending its restart cap."""
        if not config.AUTORIG_PRIORITY or config.AUTORIG_PREEMPT_SECONDS <= 0 or not is_autorig(task):
            return False
        if time.time() - float(task.created_at or 0) < config.AUTORIG_PREEMPT_SECONDS:
            return False
        tiered = priority.enabled()
        boxes = priority.tier_boxes(priority.TIER_AUTORIG) if tiered else config.AUTORIG_PRIORITY_BOXES
        for victim in list(self._tasks.values()):
            box = str(victim.server_name or "")
            if victim.status != TASK_RENDERING or box not in boxes or is_autorig(victim):
                continue
            if tiered and priority.rank(priority.task_tier(victim)) <= priority.rank(priority.TIER_AUTORIG):
                continue                                  # tiers: never an M+ (or AutoRig) render
            server = self.registry.get(box)
            if server is None or server.status != "online" or not _matches_render(server, task.workflow, task):
                continue
            fits, _ = self._hard_fit(server, task)
            if not fits:
                continue
            freed = await self._requeue_preempted(victim, task, box, priority.TIER_AUTORIG,
                                                  count=False)
            print(f"[Renderfin][Queue] {box}: render {victim.id} ({victim.prompt.user_name}, {victim.workflow}) "
                  f"re-queued for AutoRig task {task.id} ({task.workflow}) after "
                  f"{int(time.time() - float(task.created_at or 0))} s waiting: {freed}")
            return True
        return False

    def _tier_waiting_for(self, server: RenderServer, tier: str) -> str:
        """The id of a waiting task of exactly this tier that this box could run, else ''."""
        for other in self._tasks.values():
            if (other.status == TASK_PENDING and priority.task_tier(other) == tier
                    and _matches_render(server, other.workflow, other)):
                return other.id
        return ""

    def _reserved_for_higher_tier(self, server: RenderServer, task: RenderTask) -> Optional[Tuple[str, str]]:
        """("reserved-<tier>", waiting task id) when this box is held for a tier
        above this task's and a task of that tier waits for it; else None."""
        if not priority.enabled():
            if server.render_server_name in config.AUTORIG_PRIORITY_BOXES and not is_autorig(task):
                held = self._autorig_waiting_for(server)
                if held:
                    return ("reserved-autorig", held)
            return None
        mine = priority.rank(priority.task_tier(task))
        for tier in priority.TIERS:
            if priority.rank(tier) >= mine:
                break
            if server.render_server_name not in priority.tier_boxes(tier):
                continue
            held = self._tier_waiting_for(server, tier)
            if held:
                return (f"reserved-{tier}", held)
        return None

    def _preempt_victim_refusal(self, victim: RenderTask, server: RenderServer, now: float) -> str:
        """Why this running task may not be preempted ('' when it may)."""
        if victim.workflow in config.TIER_NEVER_PREEMPT_WORKFLOWS:
            return "3d"
        if _preempt_immune(victim):
            return "preempted-enough"
        if int(victim.restart_resumes or 0) >= max(0, config.RESTART_RESUME_MAX - 1):
            return "near-restart-cap"
        if int(victim.submit_failures or 0) >= 2:
            return "near-submit-cap"
        if victim.workload_lease_id or victim.managed_prompt:
            # A broker-leased prompt is preempted by the broker, not by us.
            return "leased"
        expected = float(server.average_render_time or 0)
        started = float(victim.started_at or 0)
        if expected > 0 and started > 0 and now - started > config.TIER_PREEMPT_MAX_PROGRESS * expected:
            return "nearly-done"
        return ""

    async def _preempt_for_tier(self, task: RenderTask) -> bool:
        """A waiting mplus task with no free capable box takes a box held for M+
        (RENDERFIN_TIER_BOXES) from a running task of a strictly lower tier.
        An AutoRig task keeps the 2026-10-15 _preempt_for_autorig (worker-4090,
        45 s), which with tiers on spares M+ renders.

        Limits for M+ (owner 2026-11-06, audit §5.6): only after
        RENDERFIN_MPLUS_PREEMPT_SECONDS (15 s); at most one preemption per box per
        TIER_PREEMPT_BOX_INTERVAL_SECONDS; never a 3D job, a broker-leased one,
        one past 70 % of its box's average render time, one near its restart or
        submit caps, or one already preempted TIER_PREEMPT_MAX_PER_TASK times;
        expensive H3 video goes last. RENDERFIN_TIER_PRIORITY=0 runs the
        2026-10-15 _preempt_for_autorig instead.
        """
        if not priority.enabled():
            return await self._preempt_for_autorig(task)
        tier = priority.task_tier(task)
        if tier == priority.TIER_AUTORIG:
            # "4090 rules unchanged": AutoRig keeps the 2026-10-15 preemption
            # (45 s, its boxes, no extra limits); with tiers on it only spares
            # M+ renders, which rank above it.
            return await self._preempt_for_autorig(task)
        wait = float(config.TIER_PREEMPT_SECONDS.get(tier, 0) or 0)
        if wait <= 0:
            return False
        now = time.time()
        waited = now - float(task.created_at or 0)
        if waited < wait:
            return False
        boxes = priority.tier_boxes(tier)
        if not boxes:
            return False
        mine = priority.rank(tier)
        candidates = []
        for victim in list(self._tasks.values()):
            box = str(victim.server_name or "")
            if victim.status != TASK_RENDERING or box not in boxes:
                continue
            victim_tier = priority.task_tier(victim)
            if priority.rank(victim_tier) <= mine:
                continue
            if now - self._tier_preempted_at.get(box, 0.0) < config.TIER_PREEMPT_BOX_INTERVAL_SECONDS:
                continue
            server = self.registry.get(box)
            if server is None or server.status != "online" or not _matches_render(server, task.workflow, task):
                continue
            if self._preempt_victim_refusal(victim, server, now):
                continue
            fits, _ = self._hard_fit(server, task)
            if not fits:
                continue
            expected = float(server.average_render_time or 0)
            progress = ((now - float(victim.started_at or now)) / expected) if expected > 0 else 0.0
            candidates.append((
                1 if victim.workflow in config.TIER_EXPENSIVE_WORKFLOWS else 0,   # H3 video last
                -priority.rank(victim_tier),                                     # lowest tier first
                progress,                                                        # least work lost
                victim.id, victim, box,
            ))
        if not candidates:
            return False
        candidates.sort(key=lambda c: c[:4])
        *_, victim, box = candidates[0]
        victim_tier = priority.task_tier(victim)
        self._tier_preempted_at[box] = now
        freed = await self._requeue_preempted(victim, task, box, tier, count=True)
        print(f"[Renderfin][Queue] preempt tier={tier} {box}: render {victim.id} "
              f"(tier={victim_tier}, {victim.prompt.user_name}, {victim.workflow}, "
              f"preemptions={victim.preemptions}) re-queued for {tier} task {task.id} "
              f"({task.workflow}) after {int(waited)} s waiting: {freed}")
        return True

    async def _requeue_preempted(self, victim: RenderTask, task: RenderTask, box: str,
                                 tier: str, *, count: bool) -> str:
        """Take the victim's prompt off the box and put it back in the queue under
        its own id (its output URL stays), as a restart resume does, without
        spending its restart cap."""
        freed = await self._free_box_after_restart(box, str(victim.comfy_prompt_id or ""))
        old_prompt_id = str(victim.comfy_prompt_id or "")
        victim.recovery_log.append(f"preempted-for-{tier}:{task.id}@{box}")
        if count:
            victim.preemptions = int(victim.preemptions or 0) + 1
        if old_prompt_id and old_prompt_id not in victim.retired_comfy_prompt_ids:
            victim.retired_comfy_prompt_ids.append(old_prompt_id)
        victim.status = TASK_PENDING
        victim.error = ""
        victim.notice = (config.MPLUS_PREEMPTED_NOTICE if tier == priority.TIER_MPLUS
                         else config.AUTORIG_PREEMPTED_NOTICE)
        victim.server_name = ""
        victim.comfy_prompt_id = ""
        victim.started_at = 0
        victim.finished_at = 0
        victim.submit_failures = 0
        victim.workload_request_id = f"rf_{uuid.uuid4().hex}"
        victim.workload_lease_id = ""
        victim.workload_physical_resource_id = ""
        victim.workload_node_id = ""
        victim.workload_lease_state = "waiting"
        victim.workload_heartbeat_at = 0
        victim.managed_prompt = False
        victim.host_comfy_registered = False
        victim.artifact_sha256 = ""
        victim.output_path = ""
        victim.extra_outputs = {}
        victim.output_meta = None
        await self._persist(victim)
        return freed

    def _busy_servers(self) -> Dict[str, str]:
        busy: Dict[str, str] = {}
        for task in self._tasks.values():
            if task.status == TASK_RENDERING and task.server_name:
                busy[task.server_name] = task.id
        return busy

    def _exclusion_reason(
        self,
        server: RenderServer,
        token: str,
        busy: Dict[str, str],
        eligible_names: Optional[set[str]],
        now: float,
        task: Optional[RenderTask] = None,
        relax_soft: bool = False,
    ) -> Optional[Tuple[str, str]]:
        """Why this box cannot take this token right now, or None if it can.

        Single source of truth for the dispatch filters: _pick_server selects
        on it and the starvation log explains with it, so the two can never
        drift into saying different things about the same fleet.
        """
        if server.status != "online":
            return ("offline", server.status or "unknown")
        if not _matches_render(server, token, task):
            return ("cannot-run", token)
        key, banned = excluded_boxes(task)
        if server.render_server_name in banned:   # a hard rule: never relaxed by starvation
            return ("excluded-for-client", key)
        if eligible_names is not None and server.render_server_name not in eligible_names:
            return ("missing-model", "")
        if task is not None:
            fits, why = self._hard_fit(server, task)
            if not fits:
                return ("too-large", why)
        recovering_until = self._recovering.get(server.render_server_name, 0)
        if recovering_until > now:
            return ("recovering", _utc_stamp(recovering_until))
        if task is not None and not relax_soft:
            soft = self._soft_reason(server, task, now)
            if soft is not None:
                return soft
        if server.render_server_name in busy:
            return ("busy", busy[server.render_server_name])
        if task is not None:
            reserved = self._reserved_for_higher_tier(server, task)
            if reserved is not None:
                return reserved
        if self._server_missing_nodes.get((server.render_server_name, token), 0) > now:
            return ("missing-node", token)
        until = self._server_submit_cooldowns.get(server.render_server_name, 0)
        if until > now:
            return ("cooling", _utc_stamp(until))
        return None

    def _pick_server(
        self,
        token: str,
        depths: Optional[Dict[str, int]] = None,
        task: Optional[RenderTask] = None,
        eligible_names: Optional[set[str]] = None,
    ) -> Optional[RenderServer]:
        """Least-loaded box first, fastest box to break the tie.

        Sorting on average_render_time alone picks the box that is *historically*
        quickest, which is not the box that will finish first: these ComfyUI
        machines also serve renderfin.com, and that backlog is invisible to our
        own dispatch records. One t_pose render was handed to a box with fifteen
        other prompts queued while another sat completely idle, and the job it
        belonged to burned all three of its attempts on render timeouts.

        A box we could not ask sorts as unknown rather than empty, so a probe
        failure can never make a box look like the attractive choice.
        """
        busy = self._busy_servers()
        depths = depths or {}
        now = time.time()
        self._server_submit_cooldowns = {
            name: until
            for name, until in self._server_submit_cooldowns.items()
            if until > now
        }
        relax = self._soft_relax(token, task, eligible_names, now)
        candidates = [
            s
            for s in self.registry.all()
            if self._exclusion_reason(
                s, token, busy, eligible_names, now, task=task, relax_soft=relax
            ) is None
        ]
        if task is not None and task.workload_lease_id and task.workload_physical_resource_id:
            bound = [
                server
                for server in candidates
                if workload_lease.server_identity(server)[1]
                == task.workload_physical_resource_id
            ]
            return bound[0] if bound else None
        workload_class = str(
            getattr(task, "workload_class", "") or "comfy"
        )
        if not priority.enabled() and workload_class not in ("comfy", "collection_background"):
            # Rollback: a task tagged while tiers were on sorts as before.
            workload_class = "comfy"
        # Tiers: M+ goes to its held boxes first, everything else uses them
        # last, so they stay free (and warm) for M+. Nothing changes without
        # an mplus entry in RENDERFIN_TIER_BOXES.
        mplus_boxes = priority.tier_boxes(priority.TIER_MPLUS) if priority.enabled() else frozenset()
        is_mplus = bool(mplus_boxes) and task is not None and priority.task_tier(task) == priority.TIER_MPLUS
        candidates.sort(
            key=lambda s: (
                ((0 if s.render_server_name in mplus_boxes else 1) if is_mplus
                 else (1 if s.render_server_name in mplus_boxes else 0)),
                workload_lease.server_role_rank(
                    workload_class,
                    getattr(s, "reserve_role_string", "shared"),
                ),
                depths.get(s.render_server_name, _UNKNOWN_DEPTH),
                s.average_render_time or 1e9,
            )
        )
        return candidates[0] if candidates else None

    def _starvation_report(
        self,
        task: RenderTask,
        eligible_names: Optional[set[str]] = None,
    ) -> Tuple[str, str]:
        """(throttle key, human text) for a task no box would take.

        _pick_server answers None for five different reasons and used to say
        nothing at all, so a fleet quarantined by one bad request looked
        exactly like an empty queue: Pending tasks, idle boxes, not a single
        journal line between the failure and the cooldown expiry.
        """
        token = task.workflow
        servers = sorted(self.registry.all(), key=lambda s: s.render_server_name)
        if not servers:
            return (f"{token}|no-servers", "no render servers are registered")
        busy = self._busy_servers()
        now = time.time()
        keys: List[str] = []
        parts: List[str] = []
        relax = self._soft_relax(token, task, eligible_names, now)
        for server in servers:
            reason = self._exclusion_reason(
                server, token, busy, eligible_names, now, task=task, relax_soft=relax
            )
            if reason is None:
                # It passed every filter, so the only thing left that can have
                # excluded it is the workload lease binding this task to one
                # physical GPU.
                reason = ("unbound", task.workload_physical_resource_id or "unknown")
            kind, detail = reason
            keys.append(f"{server.render_server_name}={_exclusion_key(kind, detail)}")
            parts.append(
                f"{server.render_server_name} {_exclusion_text(kind, detail)}"
            )
        return (f"{token}|" + ",".join(keys), "; ".join(parts))

    def _log_starvation(self, stalls: Dict[str, Tuple[str, str, int]]) -> None:
        """Print one throttled line per distinct stall, not per waiting task.

        A thirty-task backlog stalled on the same four boxes is one fact, and
        the journal is told it once. The key carries the cooldown deadlines,
        so a new quarantine is a new fact and is printed immediately.
        """
        if not stalls:
            return
        now = time.time()
        interval = config.STARVATION_LOG_INTERVAL_SECONDS
        for key, (token, text, waiting) in stalls.items():
            last = self._starvation_logged.get(key, 0.0)
            if now - last < interval:
                continue
            self._starvation_logged[key] = now
            print(
                f"[Renderfin][Queue] no server for {waiting} pending task(s) "
                f"on {token}: {text}"
            )
        # Forget stalls that have not recurred for two intervals, so the
        # throttle map cannot grow with every cooldown the fleet ever had.
        self._starvation_logged = {
            key: when
            for key, when in self._starvation_logged.items()
            if now - when < interval * 2
        }

    async def _queue_depths(self) -> Dict[str, int]:
        """Ask every online box how much work it is already sitting on."""
        servers = [s for s in self.registry.all() if s.status == "online"]
        if not servers:
            return {}
        depths: Dict[str, int] = {}
        results = await asyncio.gather(
            *(comfy_adapter.queue_depth(self._client, s) for s in servers),
            return_exceptions=True,
        )
        for server, depth in zip(servers, results):
            if isinstance(depth, int):
                depths[server.render_server_name] = depth
        return depths

    async def _dispatch_one(self) -> bool:
        pending = dispatch_order(self._tasks.values())
        if not pending:
            return False
        depths = await self._queue_depths()
        stalls: Dict[str, Tuple[str, str, int]] = {}
        try:
            return await self._dispatch_pending(pending, depths, stalls)
        finally:
            self._log_starvation(stalls)

    async def _dispatch_pending(
        self,
        pending: List[RenderTask],
        depths: Dict[str, int],
        stalls: Dict[str, Tuple[str, str, int]],
    ) -> bool:
        poll_due = time.monotonic() + 3.0
        live = [s for s in self.registry.all() if s.status == "online"]
        faults: Dict[str, int] = {}
        for task in pending:
            if time.monotonic() >= poll_due:
                await self._poll_rendering()
                await asyncio.sleep(0)
                poll_due = time.monotonic() + 3.0
            if task.status != TASK_PENDING or task.input_retry_at > time.time():
                continue
            if faults.get(task.workflow, 0) >= 6:
                continue
            if self._upscale_waiting_for_split(task):
                self._ensure_upscale_split(task)
                continue
            too_big = self._too_large_for_farm(task)
            if too_big:
                # No box that runs this workflow can hold it: say so now
                # instead of letting it sit Pending or run out of memory.
                await self._fail(task, too_big)
                continue
            # Don't open a model-inventory connection to each offline box
            # once for every pending prompt. A single unreachable host was
            # adding 10 seconds * 2200 requests to each status poll.
            candidates = [s for s in live if s.status == "online"
                          and _matches_render(s, task.workflow, task)]
            eligible = await model_eligibility.eligible_names(
                self._client, candidates, task.prompt
            ) if candidates else set()
            if task.status != TASK_PENDING:
                continue
            server = self._pick_server(task.workflow, depths, task, eligible)
            if server is None and await self._preempt_for_tier(task):
                return False                                  # the next pass puts it on the freed box
            if server is None:
                key, text = self._starvation_report(task, eligible)
                token, _, waiting = stalls.get(key, (task.workflow, text, 0))
                stalls[key] = (token, text, waiting + 1)
                continue
            try:
                await self._ensure_workload_lease(task, server)
                await self._submit_task(task, server)
                return True
            except upscale_video.UpscaleError as exc:
                # Upscale 2x: the clip, not the box; the code leads the error.
                await self._release_workload(task, outcome="released", retry=True)
                await self._fail(task, str(exc))
                continue
            except comfy_adapter.ComfyCapacityWait as exc:
                # The render node atomically switched to Hunyuan after our
                # queue probe. Keep the render pending without charging a
                # submit failure; the next server refresh re-enables it after
                # ComfyUI is restored.
                print(
                    f"[Renderfin][Queue] capacity wait {task.id} on "
                    f"{server.render_server_name}: {exc}"
                )
                await self._persist(task)
                server.status = "offline"
                self.registry.save(server)
                return False
            except workload_lease.WorkloadCapacityWait as exc:
                # Central admission wait: keep request id/FIFO position and do
                # not start render timeout or spend submit_failures.
                task.workload_lease_state = "waiting"
                task.started_at = 0
                await self._persist(task)
                print(
                    f"[Renderfin][Queue] workload wait {task.id} on "
                    f"{server.render_server_name}: {exc.status}"
                )
                return False
            except ManagedComfyCleanupPending as exc:
                # Unknown network result after host registration is fail-closed:
                # keep the exact binding/lease and let the poller or TTL
                # watchdog prove cleanup. No retry/deadline is consumed.
                print(f"[Renderfin][Queue] managed cleanup pending {task.id}: {exc}")
                await self._persist(task)
                return False
            except (ValueError, KeyError) as exc:
                # bad workflow/template/prompt: the task is broken, not the box
                print(f"[Renderfin][Queue] task {task.id} rejected: {exc}")
                await self._fail(task, f"invalid render request: {exc}")
                continue
            except Exception as exc:
                # Two completely different failures used to land here and were
                # treated identically. A request the fleet cannot satisfy - an
                # image_url that 404s, a control video that will not download,
                # a prompt ComfyUI refuses to validate - is reproduced byte for
                # byte by the next box, so quarantining the box it happened to
                # hit punishes a healthy machine and, one attempt at a time,
                # the whole fleet. Only a failure that describes the box earns
                # a cooldown.
                request_fault = errors.is_request_fault(exc)
                await self._release_workload(task, outcome="released", retry=True)
                if "missing_node_type" in str(exc):
                    # The box, not the request: its ComfyUI lacks a node this
                    # workflow needs. Keep it off this workflow for a while and
                    # let another box take the task without spending a retry.
                    until = time.time() + MISSING_NODE_EXCLUDE_SECONDS
                    self._server_missing_nodes[(server.render_server_name, task.workflow)] = until
                    print(
                        f"[Renderfin][Queue] {server.render_server_name} lacks a node for "
                        f"{task.workflow} ({str(exc)[:160]}); kept off it until {_utc_stamp(until)}, "
                        f"task {task.id} goes to another box"
                    )
                    await self._persist(task)
                    continue
                task.submit_failures += 1
                if request_fault:
                    if "404" in str(exc) and "download" in str(exc).lower():
                        faults[task.workflow] = faults.get(task.workflow, 0) + 1
                        if time.time() - task.created_at > 86400 and task.submit_failures < 3:
                            task.input_retry_at = time.time() + 3600
                    print(
                        f"[Renderfin][Queue] submit {task.id} to "
                        f"{server.render_server_name} failed (bad request, "
                        f"{server.render_server_name} stays in rotation): {exc}"
                    )
                    if task.submit_failures >= 3:
                        await self._fail(task, f"bad render request 3x: {exc}")
                    else:
                        await self._persist(task)
                    continue
                until = time.time() + config.SUBMIT_FAILURE_COOLDOWN_SECONDS
                print(
                    f"[Renderfin][Queue] submit {task.id} to "
                    f"{server.render_server_name} failed (worker fault, "
                    f"cooling until {_utc_stamp(until)}): {exc}"
                )
                self._server_submit_cooldowns[server.render_server_name] = until
                if task.submit_failures >= 3:
                    await self._fail(task, f"submit failed 3x: {exc}")
                else:
                    await self._persist(task)
                server.status = "render_error"
                self.registry.save(server)
                continue
        return False

    async def _ensure_workload_lease(
        self, task: RenderTask, server: RenderServer
    ) -> Dict[str, Any]:
        assert self._client is not None
        if (not workload_lease.enabled() or not workload_lease.managed_server(server)
                or (server.render_server_name in self._broker_unmanaged and not task.workload_lease_id)):
            task.managed_prompt = False
            task.host_comfy_registered = False
            return {}
        if task.workload_lease_id:
            try:
                await workload_lease.heartbeat(
                    self._client,
                    lease_id=task.workload_lease_id,
                    owner_task_id=task.id,
                    request_id=task.workload_request_id,
                    server=server,
                )
            except workload_lease.WorkloadPreempted:
                await self._release_workload(task, outcome="preempted", retry=True)
                raise workload_lease.WorkloadCapacityWait("preemption_requested", 2)
            task.workload_lease_state = "active"
            task.workload_heartbeat_at = time.time()
            await self._persist(task)
            return {
                "lease_id_string": task.workload_lease_id,
                "request_id_string": task.workload_request_id,
                "physical_resource_id_string": task.workload_physical_resource_id,
                "node_id_string": task.workload_node_id,
            }
        lease = await workload_lease.acquire(
            self._client,
            server=server,
            workload_class=priority.broker_lease_class(task.workload_class),
            owner_task_id=task.id,
            request_id=task.workload_request_id,
            metadata={
                "logical_owner_task_id": task.logical_owner_task_id,
                "workflow": task.workflow,
                "queue_class": task.queue_class,
                "managed_prompt": True,
            },
        )
        if not lease:
            task.managed_prompt = False
            return {}
        task.workload_lease_id = str(lease.get("lease_id_string") or "")
        task.workload_physical_resource_id = str(
            lease.get("physical_resource_id_string") or ""
        )
        task.workload_node_id = str(lease.get("node_id_string") or "")
        task.workload_lease_state = "active"
        task.workload_heartbeat_at = time.time()
        task.managed_prompt = True
        # Commit before POST /prompt. A restart resumes this exact lease.
        await self._persist(task)
        return lease

    async def _release_workload(
        self,
        task: RenderTask,
        *,
        outcome: str,
        retry: bool = False,
    ) -> None:
        assert self._client is not None
        lease_id = str(task.workload_lease_id or "")
        request_id = str(task.workload_request_id or "")
        if retry:
            old_prompt_id = str(task.comfy_prompt_id or "")
            if old_prompt_id and old_prompt_id not in task.retired_comfy_prompt_ids:
                task.retired_comfy_prompt_ids.append(old_prompt_id)
            task.status = TASK_PENDING
            task.server_name = ""
            task.comfy_prompt_id = ""
            task.started_at = 0
            task.finished_at = 0
            task.workload_request_id = f"rf_{uuid.uuid4().hex}"
            task.workload_lease_id = ""
            task.workload_physical_resource_id = ""
            task.workload_node_id = ""
            task.workload_lease_state = "waiting"
            task.workload_heartbeat_at = 0
            task.managed_prompt = False
            task.managed_comfy_progress_signature = ""
            task.managed_comfy_progress_percent = -1.0
            task.managed_comfy_last_progress_at = 0
            task.managed_comfy_host_stale_at = 0
            task.managed_comfy_watchdog_requested_at = 0
            task.artifact_sha256 = ""
            task.output_path = ""
            task.extra_outputs = {}
            task.output_meta = None
            task.managed_comfy_artifact_spool_state = ""
            task.managed_comfy_artifact_relative_path_string = ""
            task.managed_comfy_artifact_size_int = 0
            task.managed_comfy_artifact_spool_protocol_string = ""
            task.managed_comfy_central_persistence_receipt_id_string = ""
            task.managed_comfy_isolated_output_path = ""
            task.managed_comfy_isolated_sha256 = ""
            task.managed_comfy_isolated_size_int = 0
            # This commit retires the old prompt/binding before its central
            # lease is released. A crash can therefore delay capacity via TTL,
            # but can never make old and new prompts run concurrently.
            await self._persist(task)
        release_confirmed = not lease_id and not request_id
        if lease_id:
            try:
                await workload_lease.release(
                    self._client,
                    lease_id=lease_id,
                    owner_task_id=task.id,
                    request_id=request_id,
                    outcome=outcome,
                )
                release_confirmed = True
            except Exception as exc:
                print(f"[Renderfin][Queue] lease release {task.id} deferred to TTL: {exc}")
        elif retry is False and request_id:
            try:
                await workload_lease.cancel_waiter(
                    self._client,
                    request_id=request_id,
                    owner_task_id=task.id,
                )
                release_confirmed = True
            except Exception as exc:
                print(f"[Renderfin][Queue] waiter cancel {task.id} deferred: {exc}")
        if not retry and release_confirmed:
            task.workload_lease_state = outcome
            if outcome in {"completed", "preempted", "released"}:
                task.host_comfy_registered = False
                task.workload_lease_id = ""
                task.workload_physical_resource_id = ""
                task.workload_node_id = ""
                task.workload_heartbeat_at = 0
        await self._persist(task)

    async def _managed_watchdog_reason(
        self,
        task: RenderTask,
        host_status: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Persist real progress and return a reason when exact recall is due."""
        now = time.time()
        timeout = max(
            60.0, float(config.MANAGED_COMFY_NO_PROGRESS_TIMEOUT_SECONDS or 3600)
        )
        dirty = False
        observation = _host_managed_progress(host_status or {}, task, now=now)
        if observation:
            stale_at = observation.get("stale_at")
            if (
                observation.get("stale")
                and isinstance(stale_at, (int, float))
                and max(0.0, float(task.started_at or 0) - 60.0)
                <= float(stale_at)
                <= now + 60.0
                and float(stale_at) > task.managed_comfy_host_stale_at
            ):
                task.managed_comfy_host_stale_at = float(stale_at)
                dirty = True

            signature = str(observation.get("signature") or "")
            previous_signature = task.managed_comfy_progress_signature
            advanced = False
            if signature and signature != previous_signature:
                task.managed_comfy_progress_signature = signature
                dirty = True
                # An initial observation after a service upgrade is not proof
                # that progress happened now.  A later state/stage/marker
                # change is.  Percentage >0 and an explicit host timestamp are
                # handled independently below.
                if previous_signature and (
                    str(observation.get("state") or "")
                    in {"running", "rendering", "executing", "processing"}
                    or bool(observation.get("stage"))
                    or bool(observation.get("marker"))
                ):
                    advanced = True

            percent = observation.get("percent")
            if isinstance(percent, (int, float)):
                percent = float(percent)
                if percent > task.managed_comfy_progress_percent:
                    if percent > 0:
                        advanced = True
                    task.managed_comfy_progress_percent = percent
                    dirty = True

            host_progress_at = observation.get("last_progress_at")
            if isinstance(host_progress_at, (int, float)) and float(
                host_progress_at
            ) > task.managed_comfy_last_progress_at:
                task.managed_comfy_last_progress_at = float(host_progress_at)
                dirty = True
                advanced = False  # the authoritative host time already won
            elif advanced:
                task.managed_comfy_last_progress_at = now
                dirty = True

        if not task.managed_comfy_last_progress_at and task.started_at:
            # Establish the durable baseline without manufacturing progress.
            task.managed_comfy_last_progress_at = float(task.started_at)
            dirty = True
        if dirty:
            await self._persist(task)

        if observation.get("stale"):
            return "host_reported_stale"
        host_no_progress = observation.get("no_progress_seconds")
        if isinstance(host_no_progress, (int, float)) and float(
            host_no_progress
        ) >= timeout:
            return f"host_no_progress_{float(host_no_progress):.0f}s"
        baseline = float(
            task.managed_comfy_last_progress_at or task.started_at or 0
        )
        if baseline and now - baseline >= timeout:
            return f"central_no_progress_{now - baseline:.0f}s"
        return ""

    async def _recall_managed_prompt(
        self,
        task: RenderTask,
        server: RenderServer,
        *,
        reason: str,
    ) -> None:
        """Exactly stop one managed prompt and retry the same logical task.

        A missing/ambiguous acknowledgement keeps the old binding fail-closed.
        Host Completed always wins and follows the old prompt to its artifact.
        """
        old_prompt_id = str(task.comfy_prompt_id or "")
        now = time.time()
        if (
            task.managed_comfy_watchdog_requested_at
            and now - task.managed_comfy_watchdog_requested_at < 15.0
        ):
            return
        task.managed_comfy_watchdog_requested_at = now
        await self._persist(task)
        try:
            host_result = await workload_lease.host_comfy_control(
                self._client,
                server=server,
                action="preempt",
                prompt_id=old_prompt_id,
                logical_task_id=task.id,
                lease_id=task.workload_lease_id,
                request_id=task.workload_request_id,
            )
            host_outcome = _host_terminal_outcome(
                host_result, task, action="preempt"
            )
        except Exception as exc:
            print(
                f"[Renderfin][Queue] managed watchdog proof deferred for "
                f"{task.id}/{old_prompt_id}: {exc}"
            )
            return

        # The authenticated bridge is necessary but not sufficient proof: its
        # terminal receipt must echo all four identities for this exact prompt.
        if not _host_managed_progress(host_result, task):
            print(
                f"[Renderfin][Queue] managed watchdog exact receipt missing for "
                f"{task.id}/{old_prompt_id}: {host_result}"
            )
            return
        if host_outcome == "completed":
            try:
                state, entry = await comfy_adapter.poll_history(
                    self._client, server, old_prompt_id
                )
                if state not in {"success", "completed"}:
                    print(
                        f"[Renderfin][Queue] watchdog Completed for {task.id} "
                        f"but history is {state}; retaining exact binding"
                    )
                    return
                await self._finish(
                    task, server, entry or {}, skip_lease_heartbeat=True
                )
            except Exception as exc:
                # Completion is authoritative; artifact transport failure must
                # not turn it into a second render or spend a retry.
                print(
                    f"[Renderfin][Queue] watchdog completed artifact deferred "
                    f"for {task.id}: {exc}"
                )
            return
        if host_outcome not in {"preempted", "released"}:
            print(
                f"[Renderfin][Queue] managed watchdog outcome ambiguous for "
                f"{task.id}/{old_prompt_id}: {host_result}"
            )
            return

        await self._release_workload(task, outcome="preempted", retry=True)
        print(
            f"[Renderfin][Queue] managed watchdog recalled {old_prompt_id} "
            f"({reason}); same task {task.id} returned Pending attempt-neutrally"
        )

    async def _submit_task(self, task: RenderTask, server: RenderServer) -> None:
        assert self._client is not None
        prompt = task.prompt
        workflow_file, forced = routing.resolve_workflow_file(prompt)
        runtime_name = routing.resolve_runtime_workflow(server, workflow_file)
        template_path = config.WORKFLOWS_DIR / runtime_name
        if not template_path.is_file():
            # A missing template is the request's fault when the prompt named
            # the file itself, and the box's fault when this worker's
            # workflow_overrides rewrote a canonical name to something we do
            # not ship - only then can a peer still run the same task.
            overridden = (server.workflow_overrides or {}).get(workflow_file)
            missing = (
                comfy_adapter.ComfyAdapterError
                if overridden and overridden != workflow_file
                else comfy_adapter.ComfyRequestError
            )
            raise missing(f"workflow template missing: {runtime_name}")
        template_text = template_path.read_text(encoding="utf-8")

        image_filename = ""
        reference_urls = list(getattr(prompt, "reference_image_urls", []) or [])
        is_avatar_workflow = workflow_file == _AVATAR_WORKFLOW
        is_multiref_workflow = multiref.is_multiref_workflow(workflow_file)
        if is_avatar_workflow and not reference_urls:
            raise comfy_adapter.ComfyRequestError(
                "Avatar workflow requires 1 to 4 reference images"
            )
        if is_multiref_workflow:
            try:
                multiref.check_reference_count(workflow_file, len(reference_urls))
            except ValueError as exc:
                raise comfy_adapter.ComfyRequestError(str(exc)) from None
        if reference_urls and not (is_avatar_workflow or is_multiref_workflow):
            raise comfy_adapter.ComfyRequestError(
                "reference_image_urls require gen_image_flux2_avatar.json "
                "or a multi-reference workflow"
            )
        if not (is_avatar_workflow or is_multiref_workflow) and (prompt.image_url or "").strip():
            name, data = await comfy_adapter.download_input_image(self._client, prompt.image_url)
            image_filename = await comfy_adapter.upload_image(self._client, server, name, data)
        image_end_filename = ""
        control_video_filename = ""
        control_url = str(getattr(prompt, "control_video_url", "") or "").strip()
        controlled_video = workflow_file in {
            "gen_video_ltx23_control_by_url.json", "gen_video_ltx23_pose_by_url.json",
            "gen_video_ltx23_depth_by_url.json", "gen_video_wan_animate2_by_url.json",
            "gen_video_ltx25_crossview_by_url.json",
            "upscale_video_x2.json"}
        if bool(control_url) != controlled_video:
            raise comfy_adapter.ComfyRequestError(
                "A video control workflow requires its driving video"
            )
        if control_url and workflow_file == UPSCALE_VIDEO_WORKFLOW:
            # One piece of the admitted clip (renderfin.upscale_video): its own
            # frame rate, no sound - the source's audio is muxed back at the end.
            from . import upscale_video
            if self._upscale_waiting_for_split(task):
                raise upscale_video.UpscaleError(
                    "upscale_segment_failed", "the clip is not split into segments yet")
            index = int(task.segments_done_int or 0)
            name, data = upscale_video.read_input(task.id, index)
            task.stage_string = f"upscaling segment {index + 1}/{task.segments_int}"
            control_video_filename = await comfy_adapter.upload_image(self._client, server, name, data)
        elif control_url:
            from .video_input import download_prepare_video
            name, data = await download_prepare_video(
                self._client, control_url, prompt.frame_count)
            control_video_filename = await comfy_adapter.upload_image(self._client, server, name, data)
        if (getattr(prompt, "image_url_end", "") or "").strip():
            name, data = await comfy_adapter.download_input_image(self._client, prompt.image_url_end)
            image_end_filename = await comfy_adapter.upload_image(self._client, server, name, data)
        video_prefix_filename = ""
        prefix_url = str(getattr(prompt, "video_prefix_url", "") or "").strip()
        if prefix_url:
            # The clip this video continues: its last frames and their sound go
            # to the template's prefix guide (MiniMax H3), pruned when absent.
            from .video_input import download_prepare_prefix
            name, data = await download_prepare_prefix(
                self._client, prefix_url, int(getattr(prompt, "video_prefix_frames", 22) or 22))
            video_prefix_filename = await comfy_adapter.upload_image(self._client, server, name, data)
        reference_filenames: List[str] = []
        for reference_url in reference_urls:
            name, data = await comfy_adapter.download_input_image(
                self._client, reference_url
            )
            reference_filenames.append(
                await comfy_adapter.upload_image(self._client, server, name, data)
            )

        if forced:
            width, height = forced
        elif (prompt.type or "").strip().lower() in routing.ENHANCE_TYPES:
            width, height = routing.clamp_enhance_dims(
                prompt.main_size_width, prompt.main_size_height)
        elif routing.is_image_request(prompt):
            width, height = routing.clamp_image_dims(prompt.main_size_width, prompt.main_size_height)
        else:
            width, height = routing.clamp_video_dims(prompt.main_size_width, prompt.main_size_height)

        from .runtime_settings import apply_runtime_settings
        workflow = templating.render_workflow_text(
            template_text,
            width=width,
            height=height,
            prompt=prompt.prompt,
            negative_prompt=prompt.negative_prompt,
            pose_prompt=prompt.pose_prompt,
            image_filename=image_filename,
            image_end_filename=image_end_filename,
            control_video_filename=control_video_filename,
            video_prefix_filename=video_prefix_filename,
            output_prefix=task.id,
            workflow_type=prompt.type,
            frames=prompt.frame_count,
            fps=int(getattr(prompt, "fps", 24) or 24),
            seed=prompt.noise_seed or None,
            checkpoint=model_eligibility.local_name(
                server, "checkpoint", getattr(prompt, "checkpoint", "") or ""),
            upscale_model=getattr(prompt, "upscale_model", "") or "",
            lora=getattr(prompt, "lora", "") or "",
            lora_strength=(getattr(prompt, "lora_strength", 0) or None),
            loras=list(getattr(prompt, "loras", None) or []),
        )
        if is_avatar_workflow:
            _inject_avatar_reference_images(workflow, reference_filenames)
        elif is_multiref_workflow:
            multiref.inject_references(workflow_file, workflow, reference_filenames,
                                       list(getattr(prompt, "reference_strengths", None) or []))
        apply_runtime_settings(workflow, prompt, width, height)
        if prompt.h3_roll_source_id:
            from . import h3_roll
            reference = h3_roll.resolve_source(self, prompt)
            samples = await asyncio.to_thread(h3_roll.control_samples, reference, width, height)
            guides = []
            for at, data in samples:
                name = await comfy_adapter.upload_image(
                    self._client, server, f"roll_{task.id}_{at}.png", data)
                guides.append((at, name))
            if task.status != TASK_PENDING:
                return
            h3_roll.apply_guides(workflow, guides)
        if music.is_music(prompt):
            music.apply_music_settings(workflow, prompt)
        if stream_decode.has_video_decode_chain(workflow):
            # Decode straight to disk where the box has our streaming node;
            # elsewhere refuse clips the in-RAM decode chain cannot hold.
            box = await stream_decode.probe(
                self._client,
                comfy_adapter._validate_server_url(server.render_server_url),
                comfy_adapter._auth_for(server),
            )
            if box["stream"]:
                stream_decode.to_streaming(workflow)
            else:
                too_big = stream_decode.ram_guard_error(
                    width, height, templating._ltxv_frames(prompt.frame_count), box["ram_total"])
                if too_big:
                    raise comfy_adapter.ComfyAdapterError(too_big)
            stream_decode.apply_decode_policy(workflow, box["vram_total"])
        prompt_id = task.comfy_prompt_id or str(uuid.uuid4())
        task.comfy_prompt_id = prompt_id
        task.server_name = server.render_server_name
        task.status = TASK_RENDERING
        task.started_at = time.time()
        if task.managed_prompt and task.workload_lease_id:
            task.managed_comfy_progress_signature = json.dumps(
                {"state": "submitted", "stage": "", "marker": ""},
                sort_keys=True,
                separators=(",", ":"),
            )
            task.managed_comfy_progress_percent = -1.0
            task.managed_comfy_last_progress_at = task.started_at
            task.managed_comfy_host_stale_at = 0
            task.managed_comfy_watchdog_requested_at = 0
        # Durable identity first: the host registration and Comfy submit both
        # use this caller-supplied prompt_id. A crash never leaves an accepted
        # prompt that the Renderfin DB cannot identify.
        await self._persist(task)
        managed_identity = (
            {
                "logical_task_id": task.id,
                "lease_id": task.workload_lease_id,
                "request_id": task.workload_request_id,
            }
            if task.managed_prompt and task.workload_lease_id
            else None
        )
        if managed_identity:
            try:
                expected_submission_sha256 = (
                    comfy_adapter.managed_submission_sha256(
                        workflow,
                        managed_identity=managed_identity,
                        prompt_id=prompt_id,
                    )
                )
                registration = await workload_lease.host_comfy_control(
                    self._client,
                    server=server,
                    action="register",
                    prompt_id=prompt_id,
                    logical_task_id=task.id,
                    lease_id=task.workload_lease_id,
                    request_id=task.workload_request_id,
                    expected_canonical_submission_sha256=(
                        expected_submission_sha256
                    ),
                )
                registration_outcome = _host_terminal_outcome(
                    registration, task, action="register"
                )
            except workload_lease.HostComfyReceiptMismatch as exc:
                # The host may have processed register, but its response cannot
                # prove which prompt reached a terminal boundary. Preserve the
                # exact binding and retry the idempotent registration.
                task.started_at = 0
                task.managed_comfy_last_progress_at = 0
                await self._persist(task)
                raise ManagedComfyCleanupPending(str(exc)) from exc
            except workload_lease.WorkloadCapacityWait:
                # A known retryable rejection means no host registration was
                # granted. Retire the preallocated binding before releasing
                # central admission; attempts and stage clock remain neutral.
                await self._release_workload(
                    task, outcome="released", retry=True
                )
                raise
            except Exception as exc:
                # A timeout may have reached the host even though way-fr did
                # not receive the response. Preserve exact identity/lease and
                # let reconciliation prove whether registration exists.
                task.started_at = 0
                task.managed_comfy_last_progress_at = 0
                await self._persist(task)
                raise ManagedComfyCleanupPending(
                    f"host register outcome unknown: {exc}"
                ) from exc
            if registration_outcome in {"preempted", "released"}:
                await self._release_workload(
                    task, outcome="preempted", retry=True
                )
                raise workload_lease.WorkloadCapacityWait(
                    "managed_prompt_already_preempted", 1
                )
            if registration_outcome == "completed":
                # Never resubmit a terminal prompt id. Follow its durable
                # history/artifact path; completion will win central release.
                task.host_comfy_registered = True
                task.started_at = task.started_at or time.time()
                await self._persist(task)
                return
            task.host_comfy_registered = True
            await self._persist(task)
        try:
            returned_prompt_id = await comfy_adapter.submit(
                self._client,
                server,
                workflow,
                managed_identity=managed_identity,
                prompt_id=prompt_id,
            )
        except Exception as submit_exc:
            if managed_identity:
                try:
                    cleanup = await workload_lease.host_comfy_control(
                        self._client,
                        server=server,
                        action="preempt",
                        prompt_id=prompt_id,
                        logical_task_id=task.id,
                        lease_id=task.workload_lease_id,
                        request_id=task.workload_request_id,
                    )
                    if _host_terminal_outcome(
                        cleanup, task, action="preempt"
                    ) not in {
                        "preempted",
                        "released",
                    }:
                        raise RuntimeError(f"ambiguous cleanup outcome: {cleanup}")
                    task.host_comfy_registered = False
                    if isinstance(submit_exc, comfy_adapter.ComfyCapacityWait):
                        await self._release_workload(
                            task, outcome="released", retry=True
                        )
                except Exception as cleanup_exc:
                    print(
                        f"[Renderfin][Queue] host registration cleanup {task.id} "
                        f"deferred: {cleanup_exc}"
                    )
                    raise ManagedComfyCleanupPending(str(cleanup_exc)) from submit_exc
            raise submit_exc
        task.comfy_prompt_id = returned_prompt_id
        self._server_submit_cooldowns.pop(server.render_server_name, None)
        await self._persist(task)
        print(f"[Renderfin][Queue] task {task.id} -> {server.render_server_name} ({runtime_name})")

    async def _poll_rendering(self) -> None:
        assert self._client is not None
        for task in list(self._tasks.values()):
            if task.status != TASK_RENDERING:
                continue
            # Once a completed history entry is being downloaded, that
            # finisher exclusively owns lease heartbeat/terminal transition.
            # The regular poller must not concurrently preempt the same task.
            if task.id in self._finishers and not self._finishers[task.id].done():
                continue
            if task.workload_lease_id:
                server = self.registry.get(task.server_name)
                if server is None:
                    # A missing registry/tunnel is not proof that the managed
                    # host stopped. Preserve exact prompt+lease fail-closed;
                    # never clear/requeue onto a second physical GPU.
                    print(
                        f"[Renderfin][Queue] managed server {task.server_name} "
                        f"missing for {task.id}; preserving exact binding"
                    )
                    continue
                if task.managed_comfy_artifact_spool_state in {
                    "prepared",
                    "staged",
                    "central_persisted",
                    "acknowledged",
                }:
                    # Recovery no longer depends on Comfy /history once the
                    # exact primary path and any required isolated companion
                    # are durably recorded. Retry the same stage/GET/ACK
                    # identity directly; do not let artifact_spooled heartbeat
                    # gating hide the recovery path.
                    self._finishers[task.id] = asyncio.create_task(
                        self._finish_guarded(task, server, {})
                    )
                    continue
                if task.managed_prompt and not task.host_comfy_registered:
                    try:
                        # The earlier register response was unknown. Retry the
                        # idempotent register and caller-supplied prompt_id;
                        # started_at stays zero until this succeeds.
                        await self._submit_task(task, server)
                    except (
                        workload_lease.WorkloadCapacityWait,
                        comfy_adapter.ComfyCapacityWait,
                        ManagedComfyCleanupPending,
                    ) as exc:
                        print(
                            f"[Renderfin][Queue] managed submit recovery "
                            f"waiting for {task.id}: {exc}"
                        )
                    except Exception as exc:
                        print(
                            f"[Renderfin][Queue] managed submit recovery failed "
                            f"closed for {task.id}: {exc}"
                        )
                    continue
                host_heartbeat: Dict[str, Any] = {}
                host_completion_proven = False
                try:
                    await workload_lease.heartbeat(
                        self._client,
                        lease_id=task.workload_lease_id,
                        owner_task_id=task.id,
                        request_id=task.workload_request_id,
                        server=server,
                    )
                    host_heartbeat = await workload_lease.host_comfy_control(
                        self._client,
                        server=server,
                        action="heartbeat",
                        prompt_id=task.comfy_prompt_id,
                        logical_task_id=task.id,
                        lease_id=task.workload_lease_id,
                        request_id=task.workload_request_id,
                    )
                    host_heartbeat_outcome = _host_terminal_outcome(
                        host_heartbeat, task, action="heartbeat"
                    )
                    if host_heartbeat_outcome in {"preempted", "released"}:
                        old_prompt_id = task.comfy_prompt_id
                        await self._release_workload(
                            task, outcome="preempted", retry=True
                        )
                        print(
                            f"[Renderfin][Queue] host TTL/watchdog retired "
                            f"{old_prompt_id}; same task {task.id} returned Pending"
                        )
                        continue
                    if host_heartbeat_outcome == "completed":
                        host_completion_proven = True
                    task.workload_heartbeat_at = time.time()
                except (
                    workload_lease.WorkloadPreempted,
                    workload_lease.WorkloadLeaseTerminal,
                ):
                    if not task.managed_prompt:
                        print(
                            f"[Renderfin][Queue] fail-closed preempt proof missing "
                            f"for {task.id}/{task.comfy_prompt_id}"
                        )
                        continue
                    old_prompt_id = task.comfy_prompt_id
                    try:
                        host_result = await workload_lease.host_comfy_control(
                            self._client,
                            server=server,
                            action="preempt",
                            prompt_id=old_prompt_id,
                            logical_task_id=task.id,
                            lease_id=task.workload_lease_id,
                            request_id=task.workload_request_id,
                        )
                        host_outcome = _host_terminal_outcome(
                            host_result, task, action="preempt"
                        )
                    except Exception as exc:
                        print(
                            f"[Renderfin][Queue] fail-closed host preempt proof "
                            f"missing for {task.id}/{old_prompt_id}: {exc}"
                        )
                        continue
                    if host_outcome == "completed":
                        # The prompt crossed its terminal boundary before the
                        # stop request. Continue to history/artifact download;
                        # durable completion will release central admission.
                        host_completion_proven = True
                    elif host_outcome in {"preempted", "released"}:
                        await self._release_workload(
                            task, outcome="preempted", retry=True
                        )
                        print(
                            f"[Renderfin][Queue] centrally preempted {task.id}; "
                            f"old prompt {old_prompt_id} will never be polled/reposted"
                        )
                        continue
                    else:
                        print(
                            f"[Renderfin][Queue] fail-closed ambiguous host "
                            f"preempt outcome for {task.id}: {host_result}"
                        )
                        continue
                except workload_lease.WorkloadCapacityWait as exc:
                    print(f"[Renderfin][Queue] lease heartbeat wait {task.id}: {exc.status}")
                    watchdog_reason = await self._managed_watchdog_reason(task)
                    if watchdog_reason:
                        await self._recall_managed_prompt(
                            task, server, reason=watchdog_reason
                        )
                    continue
                except Exception as exc:
                    print(f"[Renderfin][Queue] lease heartbeat failed {task.id}: {exc}")
                    watchdog_reason = await self._managed_watchdog_reason(task)
                    if watchdog_reason:
                        await self._recall_managed_prompt(
                            task, server, reason=watchdog_reason
                        )
                    continue
                if task.managed_prompt and not host_completion_proven:
                    watchdog_reason = await self._managed_watchdog_reason(
                        task, host_heartbeat
                    )
                    if watchdog_reason:
                        await self._recall_managed_prompt(
                            task, server, reason=watchdog_reason
                        )
                        continue
            unmanaged = not (task.managed_prompt and task.workload_lease_id)
            recovery = unmanaged and config.OOM_RECOVERY_ENABLED
            if task.id in self._cancelling:
                continue  # cancel() is interrupting it; its _fail decides
            if (unmanaged and not task.comfy_prompt_id and
                    time.time() - task.started_at > config.TASK_TIMEOUT_SECONDS):
                # No prompt was accepted, so there is no history to retrieve.
                await self._fail(task, "render timeout")
                continue
            server = self.registry.get(task.server_name)
            if server is None:
                await self._fail(task, f"server {task.server_name} vanished")
                continue
            if recovery and self._poll_not_before.get(task.id, 0) > time.time():
                # This box did not answer the last poll: ask again later and
                # briefly rather than stall the pump on its 30 s timeout.
                continue
            try:
                if recovery:
                    state, entry = await comfy_adapter.poll_history(
                        self._client, server, task.comfy_prompt_id,
                        timeout=(
                            config.POLL_FAILURE_TIMEOUT_SECONDS
                            if task.id in self._poll_failing_since
                            else 30.0
                        ),
                        strict=True,
                    )
                else:
                    state, entry = await comfy_adapter.poll_history(
                        self._client, server, task.comfy_prompt_id
                    )
            except Exception as exc:
                print(f"[Renderfin][Queue] poll {task.id} failed: {exc!r}")
                if recovery:
                    await self._note_unanswered_poll(task, server)
                continue
            # A delayed poll or restart must not discard a completed job.
            # Inspect the exact prompt first. A transport fault is not proof
            # that the worker failed to finish.
            if (unmanaged and state in ("pending", "unknown")
                    and time.time() - task.started_at > config.TASK_TIMEOUT_SECONDS):
                await self._fail(task, "render timeout")
                continue
            if state == "unavailable":
                print(f"[Renderfin][Queue] poll {task.id} failed: {task.server_name} answered 5xx")
                await self._note_unanswered_poll(task, server)
                continue
            self._poll_failing_since.pop(task.id, None)
            self._poll_not_before.pop(task.id, None)
            if state == "unknown":
                # the worker has no record of this prompt: either it is queued
                # but not started, or the worker forgot it (restart/crash).
                # Only /queue distinguishes the two, and a forgotten prompt
                # would otherwise hold this server for the whole timeout.
                try:
                    still_queued = await comfy_adapter.queue_contains(
                        self._client, server, task.comfy_prompt_id
                    )
                except Exception as exc:
                    print(f"[Renderfin][Queue] queue check {task.id} failed: {exc!r}")
                    if recovery:
                        await self._note_unanswered_poll(task, server)
                    continue
                if still_queued:
                    if recovery:
                        await self._check_long_running(task, server)
                    continue
                if task.managed_prompt and task.workload_lease_id:
                    try:
                        host_result = await workload_lease.host_comfy_control(
                            self._client,
                            server=server,
                            action="preempt",
                            prompt_id=task.comfy_prompt_id,
                            logical_task_id=task.id,
                            lease_id=task.workload_lease_id,
                            request_id=task.workload_request_id,
                        )
                        host_outcome = _host_terminal_outcome(
                            host_result, task, action="preempt"
                        )
                    except Exception as exc:
                        print(
                            f"[Renderfin][Queue] vanished prompt {task.id} "
                            f"not retired without host proof: {exc}"
                        )
                        continue
                    if host_outcome == "completed":
                        # History may lag the host terminal ledger. Keep the
                        # exact old identity and retry; never create hidden work.
                        continue
                    if host_outcome not in {"preempted", "released"}:
                        print(
                            f"[Renderfin][Queue] vanished prompt {task.id} has "
                            f"ambiguous host outcome: {host_result}"
                        )
                        continue
                    old_prompt_id = task.comfy_prompt_id
                    await self._release_workload(
                        task, outcome="preempted", retry=True
                    )
                    print(
                        f"[Renderfin][Queue] vanished managed prompt {old_prompt_id} "
                        f"retired; same task {task.id} returned Pending"
                    )
                    continue
                print(
                    f"[Renderfin][Queue] task {task.id} vanished from "
                    f"{task.server_name}; requeueing"
                )
                if (
                    recovery
                    and gpu_budget.task_family(task)
                    and task.server_name not in task.avoid_servers
                ):
                    # A video prompt that took its ComfyUI down with it (a GPU
                    # driver reset crashes the process) should try another
                    # box first; the same box stays allowed when it is the
                    # only one that can run the job.
                    task.avoid_servers.append(task.server_name)
                    task.recovery_log.append(f"vanished@{task.server_name}")
                task.status = TASK_PENDING
                task.server_name = ""
                task.comfy_prompt_id = ""
                task.started_at = 0
                await self._persist(task)
                continue
            if state == "pending":
                continue
            if state == "error":
                failure = gpu_budget.classify_failure(entry) if recovery else None
                if failure == "oom":
                    await self._handle_oom(task, server, entry or {})
                    continue
                if failure == "gpu_fault":
                    await self._handle_gpu_fault(task, server, entry or {})
                    continue
                if failure == "interrupted":
                    # Stopped by somebody else's /interrupt (renderfin's own
                    # cancel marks the task Error before this poll can run):
                    # Raptor, 2026-09-29 14:54, a 13-minute H3 render.
                    box = server.render_server_name
                    if await self._requeue_for_recovery(
                        task, kind="interrupted", box=box,
                        final_error=(
                            f"The render was interrupted on {box} and the retries "
                            f"are used up - press Render again"
                        ),
                    ):
                        print(
                            f"[Renderfin][Queue] task {task.id} was interrupted on {box} "
                            f"from outside renderfin; retry "
                            f"{task.hang_retries}/{config.HANG_MAX_RETRIES}"
                        )
                    continue
                err = ""
                if entry:
                    err = json.dumps(entry.get("status", {}))[:500]
                await self._fail(task, _readable_comfy_error(task, entry) + f" | details: comfy error: {err}")
                continue
            # Finish (download artifacts) off the pump so a slow transfer cannot
            # stall dispatch or status polling for every other task.
            if task.id in self._finishers and not self._finishers[task.id].done():
                continue
            self._finishers[task.id] = asyncio.create_task(
                self._finish_guarded(task, server, entry or {})
            )

    # ---------- GPU memory / hang recovery (2026-09-29) ----------

    def _spawn(self, coro) -> None:
        """Run box care (free VRAM, restart ComfyUI, wait) off the pump."""
        job = asyncio.create_task(coro)
        self._background.add(job)
        job.add_done_callback(self._background.discard)

    async def _requeue_for_recovery(
        self, task: RenderTask, *, kind: str, box: str, final_error: str
    ) -> bool:
        """Send the same task back to Pending, away from `box`, within its cap.

        Returns False (and fails the task with `final_error` plus its retry
        history) once the cap for this kind of failure is used up.
        """
        if kind == "oom":
            task.oom_retries += 1
            exhausted = task.oom_retries > config.OOM_MAX_RETRIES
        else:
            task.hang_retries += 1
            exhausted = task.hang_retries > config.HANG_MAX_RETRIES
        task.recovery_log.append(f"{kind}@{box}")
        if box and box not in task.avoid_servers:
            task.avoid_servers.append(box)
        self._poll_failing_since.pop(task.id, None)
        self._poll_not_before.pop(task.id, None)
        self._hang_checked_at.pop(task.id, None)
        if exhausted:
            await self._fail(
                task, f"{final_error} [tried: {', '.join(task.recovery_log)}]"
            )
            return False
        old_prompt_id = str(task.comfy_prompt_id or "")
        if old_prompt_id and old_prompt_id not in task.retired_comfy_prompt_ids:
            task.retired_comfy_prompt_ids.append(old_prompt_id)
        task.status = TASK_PENDING
        task.server_name = ""
        task.comfy_prompt_id = ""
        task.started_at = 0
        task.finished_at = 0
        await self._persist(task)
        return True

    async def _handle_oom(
        self, task: RenderTask, server: RenderServer, entry: Dict[str, Any]
    ) -> None:
        """Out of GPU memory: remember it, free the card, retry the task."""
        box = server.render_server_name
        now = time.time()
        fam = gpu_budget.task_family(task)
        cost = gpu_budget.task_cost(task)
        if fam and cost:
            previous = self._oom_ceiling(box, fam, now)
            self._oom_ceilings[(box, fam)] = (
                min(previous, cost) if previous else cost,
                now + config.OOM_CEILING_TTL_SECONDS,
            )
        recent = [t for t in self._box_ooms.get(box, []) if now - t < 1800] + [now]
        self._box_ooms[box] = recent
        prompt = task.prompt
        frames = gpu_budget.model_frames(prompt.frame_count)
        details = json.dumps((entry or {}).get("status", {}))[:500]
        boxes = [e.split("@", 1)[1] for e in task.recovery_log if e.startswith("oom@")] + [box]
        final_error = (
            f"Out of GPU memory at {prompt.main_size_width}x{prompt.main_size_height}x"
            f"{frames} frames on {', '.join(dict.fromkeys(boxes))} "
            f"({task.oom_retries + 1} attempts) - lower the size or the frame count"
            f" | details: comfy error: {details}"
        )
        requeued = await self._requeue_for_recovery(
            task, kind="oom", box=box, final_error=final_error
        )
        # The prompt is gone from the card, so the card can be cleaned now.
        self._spawn(self._after_oom(server, repeated=len(recent) >= 2))
        if requeued:
            fits, why = self._hard_fit(server, task)
            print(
                f"[Renderfin][Queue] task {task.id} ran out of GPU memory on {box} "
                f"({gpu_budget.describe_job(task) if fam else 'image'}); retry "
                f"{task.oom_retries}/{config.OOM_MAX_RETRIES} "
                + ("on a box with more VRAM" if not fits else
                   "on another box, or on this one after its restart")
            )

    async def _handle_gpu_fault(
        self, task: RenderTask, server: RenderServer, entry: Dict[str, Any]
    ) -> None:
        """The GPU/CUDA context failed under the job: move the job, restart the box.

        No size ceiling is learned - the job was not too big, the process was
        sick (f15 2026-09-29 15:06, "Fault failed: 2" on a 544x960 Qwen edit
        after seven out-of-memory errors in the same ComfyUI process).
        """
        box = server.render_server_name
        prompt_id = task.comfy_prompt_id
        readable = _readable_comfy_error(task, entry)
        details = json.dumps((entry or {}).get("status", {}))[:500]
        if await self._requeue_for_recovery(
            task, kind="gpu_fault", box=box,
            final_error=f"{readable} (GPU fault, retries used up) | details: comfy error: {details}",
        ):
            print(
                f"[Renderfin][Queue] task {task.id} hit a GPU fault on {box} ({readable}); "
                f"retry {task.hang_retries}/{config.HANG_MAX_RETRIES} on another box"
            )
        self._spawn(self._restart_comfy(
            server, reason=f"GPU fault: {readable[:160]}",
            own_prompt_ids={prompt_id} if prompt_id else set(),
        ))

    async def _after_oom(self, server: RenderServer, *, repeated: bool) -> None:
        """Free the box's VRAM; restart its ComfyUI when it still looks sick."""
        box = server.render_server_name
        freed = await comfy_adapter.free_memory(self._client, server)
        await asyncio.sleep(min(3.0, self._restart_poll_seconds))
        stats = await comfy_adapter.system_stats(self._client, server, timeout=10.0)
        total, free = gpu_budget.vram_from_stats(stats) if stats else (0, 0)
        if total:
            self._box_vram[box] = (time.time(), total, free)
        sick: List[str] = []
        if stats is None:
            sick.append("no answer to /system_stats after /free")
        elif total and free < config.UNHEALTHY_FREE_VRAM_SHARE * total:
            sick.append(f"only {free / 2 ** 30:.1f} of {total / 2 ** 30:.1f} GB free after /free")
        if repeated:
            sick.append("second out-of-memory within 30 min")
        print(
            f"[Renderfin][Queue] {box} after out-of-memory: /free "
            f"{'ok' if freed else 'failed'}, "
            + (f"{free / 2 ** 30:.1f}/{total / 2 ** 30:.1f} GB free" if total else "VRAM unknown")
            + (f"; restart wanted: {'; '.join(sick)}" if sick else "")
        )
        if sick:
            await self._restart_comfy(server, reason="; ".join(sick))

    def _restart_refusal(self, box: str) -> str:
        name = box.lower()
        if name in {b.lower() for b in config.NEVER_RESTART_BOXES}:
            return "the owner's workstation is never restarted by the farm"
        if name not in config.COMFY_RESTART_BOXES:
            return "not in RENDERFIN_COMFY_RESTART_BOXES"
        last = self._restart_requested_at.get(box, 0.0)
        if time.time() - last < config.COMFY_RESTART_MIN_INTERVAL_SECONDS:
            return f"already restarted {time.time() - last:.0f}s ago"
        return ""

    async def _restart_comfy(
        self,
        server: RenderServer,
        *,
        reason: str,
        own_prompt_ids: Optional[set] = None,
    ) -> bool:
        """Restart this box's ComfyUI through ComfyUI-Manager and wait for it.

        Refused for boxes outside the allow-list (never worker-4090), for a
        box that renders another renderfin task, and for a box whose queue
        holds prompts that are not ours (renderfin.com shares these boxes).
        A box whose HTTP server is dead cannot take the request at all; its
        own watchdog has to restart it (deploy/onlyrender comfy watchdog).
        """
        box = server.render_server_name
        refusal = self._restart_refusal(box)
        if not refusal:
            other = self._busy_servers().get(box)
            if other:
                refusal = f"busy with task {other}"
        if refusal:
            print(f"[Renderfin][Queue] {box} ComfyUI restart not done ({refusal}): {reason}")
            return False
        # Reserve the box before the first await, so the pump cannot hand it
        # a new task while we look at its queue.
        self._recovering[box] = time.time() + config.COMFY_RESTART_WAIT_SECONDS
        snapshot = await comfy_adapter.running_prompt_ids(self._client, server)
        if snapshot is not None:
            foreign = [
                pid for pid in snapshot[0] + snapshot[1]
                if pid not in (own_prompt_ids or set())
            ]
            if foreign:
                self._recovering.pop(box, None)
                print(
                    f"[Renderfin][Queue] {box} ComfyUI restart not done "
                    f"({len(foreign)} other prompt(s) in its queue): {reason}"
                )
                return False
        self._restart_requested_at[box] = time.time()
        outcome = await comfy_adapter.request_restart(self._client, server)
        print(f"[Renderfin][Queue] {box} ComfyUI restart {outcome} ({reason})")
        if outcome != "requested":
            self._recovering.pop(box, None)
            return False
        return await self._await_comfy_back(server)

    async def _await_comfy_back(self, server: RenderServer) -> bool:
        """Keep the box out of rotation until its restarted ComfyUI answers."""
        box = server.render_server_name
        started = time.time()
        deadline = started + config.COMFY_RESTART_WAIT_SECONDS
        went_down = False
        while time.time() < deadline:
            await asyncio.sleep(self._restart_poll_seconds)
            stats = await comfy_adapter.system_stats(self._client, server, timeout=5.0)
            if stats is None:
                went_down = True
                continue
            if not went_down and time.time() - started < 30.0:
                continue  # the old process may still be on its way out
            total, free = gpu_budget.vram_from_stats(stats)
            if total:
                self._box_vram[box] = (time.time(), total, free)
            self._recovering.pop(box, None)
            print(
                f"[Renderfin][Queue] {box} ComfyUI answering again "
                f"{time.time() - started:.0f}s after the restart request"
                + ("" if went_down else " (it never stopped answering)")
            )
            return True
        print(
            f"[Renderfin][Queue] {box} ComfyUI did not answer within "
            f"{config.COMFY_RESTART_WAIT_SECONDS:.0f}s of the restart request; "
            f"it stays out of rotation until it answers (box watchdog or owner)"
        )
        return False

    async def _note_unanswered_poll(self, task: RenderTask, server: RenderServer) -> None:
        """Count a stretch of unanswered polls; move the task when it is too long.

        f5, 2026-09-29: a GPU driver reset at 14:19:32 left its ComfyUI a
        one-thread process that kept the port open and never answered again.
        The task stayed Rendering for the whole 90-minute timeout, and every
        poll first waited its full 30 s, stalling the pump.
        """
        now = time.time()
        first = self._poll_failing_since.setdefault(task.id, now)
        self._poll_not_before[task.id] = now + config.POLL_FAILURE_BACKOFF_SECONDS
        silent = now - first
        if silent < config.UNREACHABLE_REQUEUE_SECONDS:
            return
        box = server.render_server_name
        prompt_id = task.comfy_prompt_id
        print(
            f"[Renderfin][Queue] {box} has not answered for {silent:.0f}s while "
            f"rendering task {task.id}; moving the task and asking for a ComfyUI restart"
        )
        if await self._requeue_for_recovery(
            task, kind="hang", box=box,
            final_error=(
                f"The render box {box} stopped answering while rendering this job "
                f"and the retries are used up - press Render again"
            ),
        ):
            print(
                f"[Renderfin][Queue] task {task.id} returned Pending "
                f"(retry {task.hang_retries}/{config.HANG_MAX_RETRIES}) after {box} stopped answering"
            )
        # Best effort: a ComfyUI that does not answer HTTP usually cannot take
        # the Manager's restart either; the box watchdog is the real cure.
        self._spawn(self._restart_comfy(
            server, reason=f"not answering for {silent:.0f}s",
            own_prompt_ids={prompt_id} if prompt_id else set(),
        ))

    async def _check_long_running(self, task: RenderTask, server: RenderServer) -> None:
        """A prompt executing far longer than its size predicts is hung."""
        fam = gpu_budget.task_family(task)
        if not fam or not task.started_at:
            return
        now = time.time()
        if now - self._hang_checked_at.get(task.id, 0.0) < 60.0:
            return
        limit = gpu_budget.hang_after_seconds(
            fam, self._box_vram_bytes(server), gpu_budget.task_cost(task),
            factor=config.HANG_FACTOR, floor=config.HANG_MIN_SECONDS,
            ceiling=config.TASK_TIMEOUT_SECONDS,
        )
        elapsed = now - float(task.started_at)
        if limit is None or elapsed < limit:
            return
        self._hang_checked_at[task.id] = now
        snapshot = await comfy_adapter.running_prompt_ids(self._client, server)
        if snapshot is None:
            return  # unanswered polls have their own rule
        running, _pending = snapshot
        if task.comfy_prompt_id not in running:
            return  # still waiting behind other clients' prompts: queued, not hung
        box = server.render_server_name
        prompt_id = task.comfy_prompt_id
        print(
            f"[Renderfin][Queue] task {task.id} has run {elapsed:.0f}s on {box} "
            f"(limit {limit:.0f}s for {gpu_budget.describe_job(task)}); "
            f"interrupting it as hung"
        )
        if running == [prompt_id]:
            try:
                await comfy_adapter.interrupt(self._client, server)
            except Exception as exc:
                print(f"[Renderfin][Queue] interrupt {box} failed: {exc}")
        if await self._requeue_for_recovery(
            task, kind="hang", box=box,
            final_error=(
                f"The render hung on {box} (no result after {elapsed / 60:.0f} min) "
                f"and the retries are used up - lower the size or the frame count"
            ),
        ):
            print(
                f"[Renderfin][Queue] task {task.id} returned Pending "
                f"(retry {task.hang_retries}/{config.HANG_MAX_RETRIES}) after hanging on {box}"
            )
        self._spawn(self._restart_comfy(
            server, reason=f"prompt ran {elapsed:.0f}s (limit {limit:.0f}s)",
            own_prompt_ids={prompt_id},
        ))

    async def _validate_tpose_bundle_bytes(
        self,
        task: RenderTask,
        server: RenderServer,
        *,
        primary_data: bytes,
        isolated_data: bytes,
        primary_artifact: Optional[Dict[str, str]] = None,
        isolated_artifact: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        assert self._client is not None
        reference_data: Optional[bytes] = None
        try:
            _reference_name, reference_data = await comfy_adapter.download_input_image(
                self._client, task.prompt.image_url
            )
            return image_quality.validate_tpose_bundle(
                primary_data,
                isolated_data,
                reference_data,
            )
        except image_quality.RenderArtifactQualityError as exc:
            report = dict(exc.report)
            report["context"] = {
                "task_id": task.id,
                "server_name": server.render_server_name,
                "prompt_id": task.comfy_prompt_id,
                "primary_artifact": dict(primary_artifact or {}),
                "isolated_artifact": dict(isolated_artifact or {}),
            }
            try:
                archived = image_quality.archive_rejected_bundle(
                    config.DATA_DIR / "rejected" / "tpose" / task.id,
                    primary_bytes=primary_data,
                    isolated_bytes=isolated_data,
                    reference_bytes=reference_data,
                    report=report,
                    label=server.render_server_name or "unknown-server",
                )
                print(
                    f"[Renderfin][Queue] rejected T-pose bundle {task.id} "
                    f"archived at {archived}"
                )
            except Exception as archive_exc:
                # Archiving is evidence preservation, not permission to accept
                # bytes that already failed the quality contract.
                print(
                    f"[Renderfin][Queue] rejected bundle archive failed for "
                    f"{task.id}: {archive_exc}"
                )
            raise
        except Exception as exc:
            raise image_quality.RenderArtifactQualityError(
                "control_mask_reference_unavailable",
                "the exact T-pose control input could not be loaded for validation",
                {
                    "schema": "renderfin.tpose_bundle_quality.v1",
                    "passed": False,
                    "task_id": task.id,
                    "server_name": server.render_server_name,
                    "error_type": type(exc).__name__,
                },
            ) from exc

    async def _reject_artifact_quality(
        self,
        task: RenderTask,
        server: RenderServer,
        exc: image_quality.RenderArtifactQualityError,
    ) -> None:
        """Retire one exact bad Comfy result and quarantine its producer."""

        cooldown = max(
            60.0,
            float(os.getenv("RENDERFIN_RENDER_QUALITY_COOLDOWN_SECONDS", "3600")),
        )
        self._server_submit_cooldowns[server.render_server_name] = (
            time.time() + cooldown
        )
        server.status = "render_quality_error"
        self.registry.save(server)
        error = (
            f"render artifact quality rejected on {server.render_server_name}: "
            f"{exc}"
        )

        host_outcome = ""
        if task.managed_prompt and task.workload_lease_id:
            if (
                task.managed_comfy_artifact_spool_state == "central_persisted"
                and self._managed_bundle_is_durable(task)
            ):
                acknowledgement = await self._ack_managed_artifact(task, server)
                host_outcome = _host_terminal_outcome(
                    acknowledgement, task, action="ack"
                )
                if host_outcome != "completed":
                    raise workload_lease.HostComfyArtifactWait(
                        "bad_artifact_archive_ack_not_completed", 2
                    )
                task.managed_comfy_artifact_spool_state = "acknowledged"
            else:
                terminal = await workload_lease.host_comfy_control(
                    self._client,
                    server=server,
                    action="preempt",
                    prompt_id=task.comfy_prompt_id,
                    logical_task_id=task.id,
                    lease_id=task.workload_lease_id,
                    request_id=task.workload_request_id,
                )
                host_outcome = _host_terminal_outcome(
                    terminal, task, action="preempt"
                )
                if host_outcome not in {"completed", "preempted", "released"}:
                    raise workload_lease.HostComfyArtifactWait(
                        "bad_artifact_terminal_proof_pending", 2
                    )

        task.status = TASK_ERROR
        task.error = error[:1000]
        task.finished_at = time.time()
        await self._persist(task)
        if task.workload_lease_id:
            await self._release_workload(
                task,
                outcome=("completed" if host_outcome == "completed" else "preempted"),
            )
        print(
            f"[Renderfin][Queue] task {task.id} rejected by quality gate; "
            f"{server.render_server_name} cooled down for {int(cooldown)}s"
        )

    async def _finish_guarded(self, task: RenderTask, server: RenderServer, entry: dict) -> None:
        try:
            async with self._download_slots:
                await self._finish(task, server, entry)
        except asyncio.CancelledError:
            raise
        except image_quality.RenderArtifactQualityError as exc:
            try:
                await self._reject_artifact_quality(task, server, exc)
            except Exception as reject_exc:
                # Keep the exact managed binding when terminal proof/ACK is
                # temporarily unavailable. The next poll retries this same
                # artifact and never admits a duplicate prompt.
                print(
                    f"[Renderfin][Queue] quality rejection deferred for "
                    f"{task.id}: {reject_exc}"
                )
        except (
            comfy_adapter.ComfyCapacityWait,
            workload_lease.WorkloadCapacityWait,
        ) as exc:
            # The prompt has already completed and its history entry is durable,
            # but a shared node may grant Hunyuan the GPU lease before we fetch
            # /view.  Keep following the same prompt: once Comfy is restored the
            # next poll will retry the artifact without spending a render attempt
            # or holding the character job in a long fleet-error cooldown.
            print(f"[Renderfin][Queue] task {task.id} artifact gated; retrying: {exc}")
        except (
            workload_lease.WorkloadPreempted,
            workload_lease.WorkloadLeaseTerminal,
        ):
            server = self.registry.get(task.server_name)
            if server is None or not task.managed_prompt:
                print(f"[Renderfin][Queue] fail-closed artifact preempt for {task.id}")
                return
            try:
                old_prompt_id = task.comfy_prompt_id
                host_result = await workload_lease.host_comfy_control(
                    self._client,
                    server=server,
                    action="preempt",
                    prompt_id=old_prompt_id,
                    logical_task_id=task.id,
                    lease_id=task.workload_lease_id,
                    request_id=task.workload_request_id,
                )
                host_outcome = _host_terminal_outcome(
                    host_result, task, action="preempt"
                )
                if host_outcome == "completed":
                    await self._finish(
                        task, server, entry, skip_lease_heartbeat=True
                    )
                elif host_outcome in {"preempted", "released"}:
                    await self._release_workload(
                        task, outcome="preempted", retry=True
                    )
                    print(
                        f"[Renderfin][Queue] artifact-stage preempted {task.id}; "
                        f"retired prompt {old_prompt_id}"
                    )
                else:
                    print(
                        f"[Renderfin][Queue] artifact preempt outcome ambiguous: "
                        f"{host_result}"
                    )
            except Exception as exc:
                print(f"[Renderfin][Queue] artifact preempt proof deferred: {exc}")
        except Exception as exc:
            await self._fail(task, f"artifact download failed: {exc}")
        finally:
            self._finishers.pop(task.id, None)

    async def _finish(
        self,
        task: RenderTask,
        server: RenderServer,
        entry: dict,
        *,
        skip_lease_heartbeat: bool = False,
    ) -> None:
        assert self._client is not None
        if self._uses_managed_artifact_spool(task, server):
            await self._finish_managed_spooled(task, server, entry)
            return
        preferred = ""
        ptype = (task.prompt.type or "").strip().lower()
        if ptype in ("t_pose", "t_poses", "inpaint"):
            preferred = "_Isolated_"
        artifacts = comfy_adapter.resolve_artifacts(
            entry, output_ext=task.output_ext, preferred_fragment=preferred
        )
        if not artifacts:
            raise _artifact_contract_error(
                task,
                "real_output_artifact_missing",
                "history contains no non-temporary output artifact",
                [],
            )
        history_artifacts = artifacts
        if ptype in {"t_pose", "t_poses"}:
            artifacts = [
                artifact
                for artifact in history_artifacts
                if _artifact_owned_by_task(artifact, task.id)
            ]
            if not artifacts:
                raise _artifact_contract_error(
                    task,
                    "task_owned_artifact_missing",
                    "history contains no T-pose output owned by this logical task",
                    history_artifacts,
                )

        user_dir = config.RENDER_DIR / task.prompt.user_name
        user_dir.mkdir(parents=True, exist_ok=True)

        # Primary artifact: for t_pose the primary is the FULL render (no
        # _Isolated_ fragment) at output_url; the isolated one is stored as an
        # extra output. For inpaint the C# primary IS the isolated file.
        primary = artifacts[0]
        isolated: List[Dict[str, str]] = []
        if ptype in ("t_pose", "t_poses"):
            non_isolated = [
                a for a in artifacts if "_isolated_" not in a.get("filename", "").lower()
            ]
            isolated = [
                a for a in artifacts if "_isolated_" in a.get("filename", "").lower()
            ]
            if not non_isolated or not isolated:
                raise _artifact_contract_error(
                    task,
                    "tpose_output_bundle_incomplete",
                    "T-pose output requires task-owned FULL and _Isolated_ images",
                    artifacts,
                )
            primary = non_isolated[0]

        if task.workload_lease_id and not skip_lease_heartbeat:
            await workload_lease.heartbeat(
                self._client,
                lease_id=task.workload_lease_id,
                owner_task_id=task.id,
                request_id=task.workload_request_id,
                server=server,
                ttl_seconds=900,
            )
            host_heartbeat = await workload_lease.host_comfy_control(
                self._client,
                server=server,
                action="heartbeat",
                prompt_id=task.comfy_prompt_id,
                logical_task_id=task.id,
                lease_id=task.workload_lease_id,
                request_id=task.workload_request_id,
                ttl_seconds=900,
            )
            _host_terminal_outcome(host_heartbeat, task, action="heartbeat")
        data = await comfy_adapter.download_artifact(self._client, server, primary)
        iso_data: Optional[bytes] = None
        if ptype in ("t_pose", "t_poses"):
            iso_data = await comfy_adapter.download_artifact(
                self._client, server, isolated[0]
            )
            await self._validate_tpose_bundle_bytes(
                task,
                server,
                primary_data=data,
                isolated_data=iso_data,
                primary_artifact=primary,
                isolated_artifact=isolated[0],
            )

        out_path = user_dir / f"{task.id}{task.output_ext}"
        if ptype == UPSCALE_VIDEO_TYPE:
            # A piece of the clip; the output URL gets the whole clip, with the
            # source's own sound, only after the last one.
            if not await self._finish_upscale_piece(task, server, data, out_path):
                return
        else:
            _atomic_fsync_bytes(out_path, data)
            task.output_path = str(out_path)
        if task.output_ext == ".png":
            _jpeg_sibling(out_path)

        if ptype in ("t_pose", "t_poses"):
            assert iso_data is not None
            iso_path = user_dir / f"{task.id}_Isolated.png"
            _atomic_fsync_bytes(iso_path, iso_data)
            task.extra_outputs["isolated"] = (
                f"{config.PUBLIC_BASE_URL}/render/{task.prompt.user_name}/{task.id}_Isolated.png"
            )

        elapsed = time.time() - task.started_at
        server.average_render_time = (
            elapsed
            if not server.average_render_time
            else (server.average_render_time * 0.7 + elapsed * 0.3)
        )
        self.registry.save(server)

        task.status = TASK_DONE
        task.finished_at = time.time()
        task.artifact_sha256 = hashlib.sha256(data).hexdigest()
        # Artifact and terminal state are durable before either the host-local
        # or central lease is released. Completion therefore wins a concurrent
        # preemption/restart race without re-rendering the logical task.
        await self._persist(task)
        if task.workload_lease_id:
            try:
                completion = await workload_lease.host_comfy_control(
                    self._client,
                    server=server,
                    action="complete",
                    prompt_id=task.comfy_prompt_id,
                    logical_task_id=task.id,
                    lease_id=task.workload_lease_id,
                    request_id=task.workload_request_id,
                    artifact_sha256=task.artifact_sha256,
                )
                if _host_terminal_outcome(
                    completion, task, action="complete"
                ) != "completed":
                    raise workload_lease.WorkloadCapacityWait(
                        "host_comfy_complete_receipt_pending", 2
                    )
                await self._release_workload(task, outcome="completed")
            except Exception as exc:
                print(
                    f"[Renderfin][Queue] completed {task.id}; lease release "
                    f"deferred to watchdog/TTL: {exc}"
                )
        print(f"[Renderfin][Queue] task {task.id} done in {elapsed:.0f}s -> {task.output_url}")

    async def _finish_managed_spooled(
        self,
        task: RenderTask,
        server: RenderServer,
        entry: Dict[str, Any],
    ) -> None:
        """Complete the exact host spool v1 handshake without GPU ambiguity.

        For t-pose, `_Isolated_` must be centrally fsynced first because the
        v1 host spool intentionally accepts one artifact per four-part prompt
        identity. The FULL primary is then staged, streamed to a central
        fsynced file and ACKed with a deterministic receipt covering both.
        """

        assert self._client is not None
        state = str(task.managed_comfy_artifact_spool_state or "").strip()
        allowed_states = {
            "",
            "prepared",
            "staged",
            "central_persisted",
            "acknowledged",
        }
        if state not in allowed_states:
            raise workload_lease.HostComfyArtifactWait(
                "central_managed_comfy_spool_state_invalid", 2
            )
        ptype = str(task.prompt.type or "").strip().lower()
        user_dir = config.RENDER_DIR / task.prompt.user_name
        user_dir.mkdir(parents=True, exist_ok=True)
        out_path = user_dir / f"{task.id}{task.output_ext}"

        if not task.managed_comfy_artifact_relative_path_string:
            preferred = "_Isolated_" if ptype in {"t_pose", "t_poses", "inpaint"} else ""
            artifacts = comfy_adapter.resolve_artifacts(
                entry,
                output_ext=task.output_ext,
                preferred_fragment=preferred,
            )
            if not artifacts:
                raise _artifact_contract_error(
                    task,
                    "real_output_artifact_missing",
                    "managed history contains no non-temporary output artifact",
                    [],
                )
            history_artifacts = artifacts
            if ptype in {"t_pose", "t_poses"}:
                artifacts = [
                    artifact
                    for artifact in history_artifacts
                    if _artifact_owned_by_task(artifact, task.id)
                ]
                if not artifacts:
                    raise _artifact_contract_error(
                        task,
                        "task_owned_artifact_missing",
                        "managed history contains no T-pose output owned by this logical task",
                        history_artifacts,
                    )
            primary = artifacts[0]
            if ptype in {"t_pose", "t_poses"}:
                non_isolated = [
                    artifact
                    for artifact in artifacts
                    if "_isolated_"
                    not in str(artifact.get("filename") or "").lower()
                ]
                isolated = [
                    artifact
                    for artifact in artifacts
                    if "_isolated_"
                    in str(artifact.get("filename") or "").lower()
                ]
                if not non_isolated or not isolated:
                    raise _artifact_contract_error(
                        task,
                        "tpose_output_bundle_incomplete",
                        "managed T-pose output requires task-owned FULL and _Isolated_ images",
                        artifacts,
                    )
                primary = non_isolated[0]
                # The singular spool cannot safely detach until this required
                # companion exists durably on central storage.
                isolated_data = await comfy_adapter.download_artifact(
                    self._client, server, isolated[0]
                )
                isolated_path = user_dir / f"{task.id}_Isolated.png"
                isolated_sha, isolated_size = _atomic_fsync_bytes(
                    isolated_path, isolated_data
                )
                task.managed_comfy_isolated_output_path = str(isolated_path)
                task.managed_comfy_isolated_sha256 = isolated_sha
                task.managed_comfy_isolated_size_int = isolated_size
                task.extra_outputs["isolated"] = (
                    f"{config.PUBLIC_BASE_URL}/render/"
                    f"{task.prompt.user_name}/{task.id}_Isolated.png"
                )
            task.managed_comfy_artifact_relative_path_string = (
                _managed_artifact_relative_path(primary)
            )
            task.managed_comfy_artifact_spool_state = "prepared"
            # Persist path provenance and the isolated checksum before stage:
            # a crash after host detach can resume without /view.
            await self._persist(task)
            state = "prepared"

        if ptype in {"t_pose", "t_poses"}:
            if not (
                task.managed_comfy_isolated_output_path
                and workload_lease.verify_central_artifact(
                    Path(task.managed_comfy_isolated_output_path),
                    expected_sha256=task.managed_comfy_isolated_sha256,
                    expected_size=task.managed_comfy_isolated_size_int,
                )
            ):
                raise workload_lease.HostComfyArtifactWait(
                    "central_managed_comfy_isolated_not_durable", 2
                )
            task.extra_outputs["isolated"] = (
                f"{config.PUBLIC_BASE_URL}/render/"
                f"{task.prompt.user_name}/{task.id}_Isolated.png"
            )

        if state == "prepared":
            staged = await workload_lease.host_comfy_stage_artifact(
                self._client,
                server=server,
                prompt_id=task.comfy_prompt_id,
                logical_task_id=task.id,
                lease_id=task.workload_lease_id,
                request_id=task.workload_request_id,
                artifact_relative_path_string=(
                    task.managed_comfy_artifact_relative_path_string
                ),
            )
            stage_outcome = _host_terminal_outcome(
                staged, task, action="stage"
            )
            if stage_outcome == "completed":
                # Completed wins and the old binding remains authoritative,
                # but ACK can only have happened after a durable local record.
                # With no such record here, fail closed instead of inventing
                # persistence or re-rendering.
                raise workload_lease.HostComfyArtifactWait(
                    "host_comfy_stage_completed_without_central_receipt", 2
                )
            task.artifact_sha256 = str(
                staged.get("artifact_sha256") or ""
            ).strip().lower()
            task.managed_comfy_artifact_size_int = int(
                staged.get("artifact_size_int") or 0
            )
            task.managed_comfy_artifact_spool_protocol_string = str(
                staged.get("artifact_spool_protocol_string") or ""
            ).strip()
            task.managed_comfy_artifact_spool_state = "staged"
            await self._persist(task)
            state = "staged"

        if state == "staged":
            await workload_lease.host_comfy_download_artifact(
                self._client,
                server=server,
                prompt_id=task.comfy_prompt_id,
                logical_task_id=task.id,
                lease_id=task.workload_lease_id,
                request_id=task.workload_request_id,
                destination_path=out_path,
                expected_sha256=task.artifact_sha256,
                expected_size_int=task.managed_comfy_artifact_size_int,
            )
            task.output_path = str(out_path)
            if task.output_ext == ".png" and ptype not in {"t_pose", "t_poses"}:
                _jpeg_sibling(out_path)
            task.managed_comfy_central_persistence_receipt_id_string = (
                _bundle_receipt_id(task)
            )
            task.managed_comfy_artifact_spool_state = "central_persisted"
            # The fsynced bundle checksums and receipt must survive a process
            # crash before the host is allowed to tombstone/delete its bytes.
            await self._persist(task)
            state = "central_persisted"

        if state in {"central_persisted", "acknowledged"} and ptype in {
            "t_pose",
            "t_poses",
        }:
            primary_data = out_path.read_bytes()
            isolated_path = Path(task.managed_comfy_isolated_output_path)
            isolated_data = isolated_path.read_bytes()
            await self._validate_tpose_bundle_bytes(
                task,
                server,
                primary_data=primary_data,
                isolated_data=isolated_data,
                primary_artifact={
                    "filename": PurePosixPath(
                        task.managed_comfy_artifact_relative_path_string
                    ).name,
                    "subfolder": str(
                        PurePosixPath(
                            task.managed_comfy_artifact_relative_path_string
                        ).parent
                    ),
                    "type": "output",
                },
                isolated_artifact={
                    "filename": isolated_path.name,
                    "type": "central",
                },
            )
            if task.output_ext == ".png":
                _jpeg_sibling(out_path)

        if state == "central_persisted":
            acknowledgement = await self._ack_managed_artifact(task, server)
            if _host_terminal_outcome(
                acknowledgement, task, action="ack"
            ) != "completed":
                raise workload_lease.HostComfyArtifactWait(
                    "host_comfy_artifact_ack_not_completed", 2
                )
            task.managed_comfy_artifact_spool_state = "acknowledged"
            state = "acknowledged"

        if state != "acknowledged" or not self._managed_bundle_is_durable(task):
            raise workload_lease.HostComfyArtifactWait(
                "central_managed_comfy_bundle_completion_unproven", 2
            )

        elapsed = max(0.0, time.time() - float(task.started_at or time.time()))
        server.average_render_time = (
            elapsed
            if not server.average_render_time
            else (server.average_render_time * 0.7 + elapsed * 0.3)
        )
        self.registry.save(server)
        task.status = TASK_DONE
        task.finished_at = time.time()
        await self._persist(task)
        try:
            await self._release_workload(task, outcome="completed")
        except Exception as exc:
            print(
                f"[Renderfin][Queue] spooled completion {task.id}; central "
                f"lease release deferred to reconciliation/TTL: {exc}"
            )
        print(
            f"[Renderfin][Queue] task {task.id} spooled bundle done in "
            f"{elapsed:.0f}s -> {task.output_url}"
        )

    async def _fail(self, task: RenderTask, error: str) -> None:
        if task.managed_prompt and task.workload_lease_id:
            if self._client is None or not task.server_name or not task.comfy_prompt_id:
                # An incomplete local control identity is itself ambiguous.  It
                # cannot authorize releasing the central lease or forgetting a
                # potentially live managed prompt.
                print(
                    f"[Renderfin][Queue] managed failure proof deferred for "
                    f"{task.id}: exact host control identity is unavailable"
                )
                await self._persist(task)
                return
            server = self.registry.get(task.server_name)
            if server is None:
                # Losing the registry/tunnel is not proof that the host prompt
                # stopped.  Preserve the exact binding so restart/recovery can
                # reconcile it without admitting duplicate GPU work.
                print(
                    f"[Renderfin][Queue] managed failure proof deferred for "
                    f"{task.id}: server {task.server_name} is unavailable"
                )
                await self._persist(task)
                return
            try:
                host_result = await workload_lease.host_comfy_control(
                    self._client,
                    server=server,
                    action="preempt",
                    prompt_id=task.comfy_prompt_id,
                    logical_task_id=task.id,
                    lease_id=task.workload_lease_id,
                    request_id=task.workload_request_id,
                )
                host_outcome = _host_terminal_outcome(
                    host_result, task, action="preempt"
                )
            except Exception as exc:
                # A timeout, bridge failure, or ambiguous response cannot
                # authorize a DB Error transition or central lease release.
                # The next poll retries the same exact prompt identity.
                print(
                    f"[Renderfin][Queue] managed failure proof deferred for "
                    f"{task.id}: {exc}"
                )
                await self._persist(task)
                return

            if host_outcome == "completed":
                # Completion wins the timeout/error race.  Keep the old prompt
                # and lease, obtain its history entry, then use the normal
                # download + checksum + durable Done + complete/release path.
                try:
                    state, entry = await comfy_adapter.poll_history(
                        self._client, server, task.comfy_prompt_id
                    )
                    if state not in {"success", "completed"}:
                        print(
                            f"[Renderfin][Queue] completed managed prompt "
                            f"{task.id} history is not ready ({state}); retaining binding"
                        )
                        await self._persist(task)
                        return
                    await self._finish(
                        task,
                        server,
                        entry or {},
                        skip_lease_heartbeat=True,
                    )
                except Exception as exc:
                    # Host completion is already proven.  Artifact retrieval
                    # may be temporarily gated or incomplete, but it must never
                    # turn the logical task into Error or cause a re-render.
                    print(
                        f"[Renderfin][Queue] completed managed prompt "
                        f"{task.id} artifact completion deferred: {exc}"
                    )
                    await self._persist(task)
                return

            if host_outcome not in {"preempted", "released"}:
                print(
                    f"[Renderfin][Queue] managed failure proof ambiguous for "
                    f"{task.id}: {host_result}"
                )
                await self._persist(task)
                return

            # Exact host Preempted/Released proof is the only managed failure
            # result that permits the logical task to become Error.  Release
            # central admission only after that proof, using the matching
            # terminal outcome rather than a generic release.
            task.status = TASK_ERROR
            task.error = error[:1000]
            task.finished_at = time.time()
            await self._persist(task)
            _drop_upscale_source(task.id)
            await self._release_workload(task, outcome="preempted")
            print(f"[Renderfin][Queue] task {task.id} FAILED after exact preempt: {error[:200]}")
            return

        task.status = TASK_ERROR
        task.error = error[:1000]
        task.finished_at = time.time()
        await self._persist(task)
        _drop_upscale_source(task.id)
        if self._client is not None:
            await self._release_workload(task, outcome="released")
        print(f"[Renderfin][Queue] task {task.id} FAILED: {error[:200]}")


def _readable_comfy_error(task, entry) -> str:
    """One line a person can act on, from a ComfyUI execution_error (2026-09-27)."""
    info = {}
    try:
        for message in (entry or {}).get("status", {}).get("messages", []) or []:
            if isinstance(message, (list, tuple)) and len(message) > 1 and message[0] == "execution_error":
                info = message[1] or {}
    except Exception:
        info = {}
    kind = str(info.get("exception_type") or "")
    text = str(info.get("exception_message") or "").strip().splitlines()
    node = str(info.get("node_type") or "")
    prompt = getattr(task, "prompt", None)
    size = ""
    try:
        w, h = int(prompt.main_size_width or 0), int(prompt.main_size_height or 0)
        frames = int(getattr(prompt, "frame_count", 0) or 0)
        if w and h:
            size = f" at {w}x{h}" + (f"x{frames} frames" if frames and not str(prompt.type or "").strip() else "")
    except Exception:
        pass
    box = getattr(task, "server_name", "") or "the render box"
    if "OutOfMemory" in kind or "out of memory" in " ".join(text).lower():
        return f"Out of GPU memory on {box}{size} - lower the size or the frame count"
    first = text[0][:200] if text else ""
    return f"{node or 'The workflow'} failed on {box}{size}: {kind or 'error'}" + (f" - {first}" if first else "")
