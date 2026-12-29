"""Public HTTP surface of the renderfin service (C#-compatible /api-render)."""
from __future__ import annotations

import json
import uuid
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from .models import TASK_PENDING, RenderPrompt, RenderServer

router = APIRouter(prefix="/renderfin")

# cancel-if-pending records its reason as the task's error text.
CANCEL_REASON_DEFAULT = "cancelled by the composition"
CANCEL_REASON_MAX_CHARS = 300


def _queue(request: Request):
    return request.app.state.render_queue


def _registry(request: Request):
    return request.app.state.registry


def _chargen(request: Request):
    return request.app.state.character_gen


def _looks_like_server(body: Dict[str, Any]) -> bool:
    return bool(
        body.get("render_server_url")
        or body.get("render_operation")
        or (body.get("render_server_name") and "prompt" not in body and "image_url" not in body)
    )


@router.get("/health")
async def health(request: Request) -> Dict[str, Any]:
    from . import config, hunyuan_client

    queue = _queue(request)
    tasks = queue.all_tasks()
    pool = hunyuan_client.workers()
    config_error = bool(config.hunyuan_workers_last_error())
    dedicated = [worker["name"] for worker in pool if worker.get("pool") == "dedicated"]
    shared = [worker["name"] for worker in pool if worker.get("pool") != "dedicated"]
    return {
        "ok": True,
        "servers": len(_registry(request).all()),
        "pending": sum(1 for t in tasks if t.status == "Pending"),
        "rendering": sum(1 for t in tasks if t.status == "Rendering"),
        "hunyuan_workers": [w["name"] for w in pool],
        "hunyuan_pools": {
            "dedicated": dedicated,
            "shared_converter": shared,
            "shared_reserved": hunyuan_client.RESERVED_FOR_OTHER_WORK,
            "ordinary_conversion_waiting": hunyuan_client.ordinary_conversion_waiting(),
        },
        "hunyuan_path": (
            "converter-api" if pool else
            "parked-config-error" if config_error else
            "comfy-fallback"
        ),
        "hunyuan_config_error": config_error,
        "active_jobs": len(_chargen(request).active_jobs()),
        "tiers": _tiers_summary(tasks),
    }


def _tiers_summary(tasks) -> Dict[str, Any]:
    """Tier settings (no secrets) and what each tier has waiting / running."""
    from . import priority

    counts: Dict[str, Dict[str, int]] = {}
    for task in tasks:
        if task.status not in ("Pending", "Rendering"):
            continue
        row = counts.setdefault(priority.task_tier(task), {"pending": 0, "rendering": 0})
        row["pending" if task.status == "Pending" else "rendering"] += 1
    return {**priority.describe(), "counts": counts}


@router.get("/api-render/tasks/{task_id}")
async def api_render_task(request: Request, task_id: str) -> Dict[str, Any]:
    queue = _queue(request)
    task = queue.get(task_id)
    if task is None:
        raise HTTPException(status_code=404, detail="render task not found")
    # A waiting caller is told where in the line it is, not merely that there
    # is a line. Zero means "not waiting": rendering, finished or failed.
    return {**task.public_dict(), **queue.queue_position(task_id)}


@router.get("/api-render")
async def api_render_get(request: Request) -> Dict[str, Any]:
    return {
        "servers": [s.model_dump() for s in _registry(request).all()],
        "tasks": [t.public_dict() for t in _queue(request).all_tasks()[:100]],
    }


@router.post("/api-render/cancel-if-pending")
async def api_render_cancel_if_pending(request: Request) -> Dict[str, Any]:
    """Stand a task down, but only while it is still waiting for a card.

    Deliberately narrower than the queue's own cancel, which also interrupts a
    render in progress. A job that has started has already spent GPU minutes
    and its result is still wanted; only the queue ahead of it is waste.
    """
    try:
        body = json.loads(await request.body() or b"{}")
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail=f"invalid json: {exc}") from None
    task_id = str(body.get("task_id") or "").strip()
    if not task_id:
        raise HTTPException(status_code=400, detail="task_id is required")
    # The reason becomes the task's error text, which is what a caller polling
    # the task sees. An operator standing down a task no box can ever take
    # says why, so the ledger and the poller are told the truth rather than
    # the node editor's default wording.
    reason = " ".join(str(body.get("reason") or "").split())[:CANCEL_REASON_MAX_CHARS]
    if not reason:
        reason = CANCEL_REASON_DEFAULT
    queue = _queue(request)
    task = queue.get(task_id)
    if task is None:
        return {"cancelled": False, "status": "unknown", "reason": "no such task"}
    if task.status != TASK_PENDING:
        return {"cancelled": False, "status": task.status,
                "reason": "already started or finished"}
    cancelled = await queue.cancel(task_id, reason=reason)
    return {"cancelled": bool(cancelled), "status": TASK_PENDING, "reason": reason}


@router.post("/api-render/cancel-pending")
async def api_render_cancel_pending(request: Request) -> Dict[str, Any]:
    """Clear the whole queue, leaving every running render alone.

    Deliberately takes no task list: whoever asks for this wants the farm
    free, and enumerating ids from outside would race the pump. Access is the
    caller's business - this port is bound to localhost, and the public site
    only reaches it through an endpoint that requires an administrator.
    nginx does publish /renderfin/ though, so a forwarded request is refused.
    """
    if request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for"):
        raise HTTPException(status_code=403, detail="clearing the queue is not public")
    return await _queue(request).cancel_all_pending()


@router.get("/api-render/graph/{graph_id}")
async def api_render_graph(request: Request, graph_id: str) -> Dict[str, Any]:
    """This graph's share of the queue: its queued/running jobs and the rest."""
    return _queue(request).graph_summary(graph_id)


@router.post("/api-render/cancel-stale-graph")
async def api_render_cancel_stale_graph(request: Request) -> Dict[str, Any]:
    """Stand down queued jobs a saved graph no longer wants (2026-09-28).

    Body: {"graph_id": ..., "wanted": {node_id: signature, ...}, "reason": ...}.
    The site calls this after every save of a graph; it decides what "wanted"
    means (present, not bypassed, current signature). Only queued jobs go;
    a job on a card finishes and the editor drops a stale result itself.
    """
    try:
        body = json.loads(await request.body() or b"{}")
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail=f"invalid json: {exc}") from None
    graph_id = str(body.get("graph_id") or "").strip()
    wanted = body.get("wanted")
    if not graph_id or not isinstance(wanted, dict):
        raise HTTPException(status_code=400, detail="graph_id and wanted{} are required")
    reason = " ".join(str(body.get("reason") or "").split())[:CANCEL_REASON_MAX_CHARS]
    identities = body.get("identities") if isinstance(body.get("identities"), dict) else {}
    return await _queue(request).cancel_stale_for_graph(
        graph_id, {str(k): str(v) for k, v in wanted.items()}, reason=reason,
        identities={str(k): str(v) for k, v in identities.items()})


@router.post("/api-render/cancel-graph")
async def api_render_cancel_graph(request: Request) -> Dict[str, Any]:
    """Stand down every queued job of one graph (the editor's button).

    Body: {"graph_id": ..., "task_ids": [...optional subset...], "reason": ...}.
    Ownership is the site's business (it passes the subset the caller owns).
    """
    try:
        body = json.loads(await request.body() or b"{}")
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail=f"invalid json: {exc}") from None
    graph_id = str(body.get("graph_id") or "").strip()
    if not graph_id:
        raise HTTPException(status_code=400, detail="graph_id is required")
    task_ids = body.get("task_ids")
    if task_ids is not None and not isinstance(task_ids, list):
        raise HTTPException(status_code=400, detail="task_ids must be a list")
    reason = " ".join(str(body.get("reason") or "").split())[:CANCEL_REASON_MAX_CHARS]
    return await _queue(request).cancel_graph_pending(
        graph_id, task_ids=[str(t) for t in task_ids] if task_ids is not None else None,
        reason=reason)


@router.get("/api-render/last-start-wipe")
async def api_render_last_start_wipe(request: Request) -> Dict[str, Any]:
    """What the last start wiped (owner rule: every restart clears the queue)."""
    return getattr(_queue(request), "last_start_wipe", None) or {"note_string": "no wipe at the last start"}


@router.post("/api-render/resume")
async def api_render_resume(request: Request, dry_run: int = Query(default=0),
                            task_id: List[str] = Query(default=[]),
                            window_seconds: float = Query(default=-1.0)) -> Dict[str, Any]:
    """Bring back jobs a server restart cancelled, under their own ids (2026-10-11).

    Localhost only, like reset. `dry_run=1` lists what would come back.
    """
    if request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for"):
        raise HTTPException(status_code=403, detail="the restart resume is not public")
    return await _queue(request).resume_after_restart(
        task_ids=[t for t in task_id if t] or None, dry_run=bool(dry_run),
        window_seconds=None if window_seconds < 0 else window_seconds, reason="api")


@router.get("/api-render/last-start-resume")
async def api_render_last_start_resume(request: Request) -> Dict[str, Any]:
    """What the last renderfin start resumed (owner rule 2026-10-11)."""
    from . import config as _config
    queue = _queue(request)
    return {"policy_string": _config.RESTART_POLICY,
            "resurrect_object": getattr(queue, "_resurrect_counts", None) or {},
            "revive_object": getattr(queue, "last_start_resume", None) or {}}


@router.post("/api-render/reset")
async def api_render_reset(request: Request, dry_run: int = Query(default=0),
                           spare_non_graph: int = Query(default=0),
                           reason: str = Query(default="")) -> Dict[str, Any]:
    """Cancel everything queued and running and clear every box's ComfyUI queue.

    Localhost only, like cancel-pending: the site reaches it through an
    administrator endpoint (ai_queue_admin.py).
    """
    # nginx publishes this service under /renderfin/ and sets X-Real-IP on
    # everything it forwards; only a direct loopback call (the site's admin
    # endpoint) may reset the farm.
    if request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for"):
        raise HTTPException(status_code=403, detail="the farm reset is not public")
    kwargs = {"reason": reason[:200]} if reason else {}
    return await _queue(request).reset_farm(dry_run=bool(dry_run), spare_non_graph=bool(spare_non_graph), **kwargs)


@router.get("/api-render/broker-preflight")
async def api_render_broker_preflight(request: Request) -> Dict[str, Any]:
    """Would every managed box pass the workload-broker identity check?

    Runs workload_lease.refresh_managed_identity(force=True) on a copy of each
    managed box, so it changes nothing and works while
    RENDERFIN_WORKLOAD_BROKER_ENABLED=0 - the check to run before turning the
    broker on (a box that fails goes offline, or with
    RENDERFIN_WORKLOAD_BROKER_UNVERIFIED=unmanaged runs without a lease).
    Localhost only; it reports no tokens.
    """
    if request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for"):
        raise HTTPException(status_code=403, detail="the broker preflight is not public")
    import httpx

    from . import config, workload_lease

    rows: List[Dict[str, Any]] = []
    queue = _queue(request)
    client = getattr(queue, "_client", None)
    own = client is None
    if own:
        client = httpx.AsyncClient()
    try:
        for server in _registry(request).all():
            if not workload_lease.managed_server(server):
                continue
            probe = server.model_copy(deep=True)
            try:
                ok = await workload_lease.refresh_managed_identity(client, probe, force=True)
                error = ""
            except Exception as exc:  # the preflight reports, it never raises
                ok, error = False, type(exc).__name__
            rows.append({
                "render_server_name": server.render_server_name,
                "status_string": server.status,
                "identity_ok_bool": bool(ok),
                "identity_verified_bool": bool(probe.workload_identity_verified_bool),
                "physical_resource_id_string": probe.physical_resource_id_string,
                "reserve_role_string": probe.reserve_role_string,
                "central_control_ready_bool": bool(probe.managed_comfy_central_control_ready_bool),
                "artifact_spool_required_bool": bool(probe.managed_comfy_artifact_spool_required_bool),
                "artifact_spool_ready_bool": bool(probe.managed_comfy_artifact_spool_ready_bool),
                "error_string": error,
            })
    finally:
        if own:
            await client.aclose()
    return {
        "broker_enabled_bool": workload_lease.enabled(),
        "unverified_policy_string": config.WORKLOAD_BROKER_UNVERIFIED,
        "managed_boxes_array": rows,
        "all_verified_bool": all(r["identity_ok_bool"] for r in rows),
    }


@router.post("/api-render")
async def api_render_post(request: Request) -> Dict[str, Any]:
    try:
        body = json.loads(await request.body() or b"{}")
    except json.JSONDecodeError as exc:
        raise HTTPException(status_code=400, detail=f"invalid json: {exc}")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="body must be a json object")

    if _looks_like_server(body):
        server = RenderServer(**{k: v for k, v in body.items() if k in RenderServer.model_fields})
        result = _registry(request).handle_operation(server)
        return result

    prompt = RenderPrompt(**{k: v for k, v in body.items() if k in RenderPrompt.model_fields})
    if not (prompt.prompt or "").strip() and not (prompt.image_url or "").strip():
        raise HTTPException(status_code=400, detail="prompt or image_url required")
    # nginx publishes /renderfin/: a forwarded body may not name itself M+
    # without the M+ key (the site's own loopback calls are trusted).
    from . import priority
    prompt.priority_class = priority.sanitize_priority_class(prompt.priority_class, request.headers)
    if prompt.h3_roll_source_id:
        from . import h3_roll
        try:
            h3_roll.resolve_source(_queue(request), prompt)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from None
    if (prompt.type or "").strip().lower() == "upscale_video_x2":
        return await _enqueue_upscale_video(request, prompt)
    task = await _queue(request).enqueue(prompt)
    return {"output_url": task.output_url, "task_id": task.id}


async def _enqueue_upscale_video(request: Request, prompt: RenderPrompt) -> Dict[str, Any]:
    """Upscale 2x of a clip: admit it now, so a clip that cannot be done is
    refused here (HTTP 422, ``detail.error_string``: video_too_long,
    video_too_large, unsupported_codec, video_unavailable) instead of failing
    in the queue. The clip is then split into pieces off the request."""
    import shutil

    import httpx

    from . import upscale_video

    queue = _queue(request)
    staging = upscale_video.staging_root() / uuid.uuid4().hex
    staged = staging / "source"
    client = getattr(queue, "_client", None)
    own = client is None
    if own:
        client = httpx.AsyncClient()
    try:
        try:
            plan = await upscale_video.admit(client, prompt.control_video_url, staged)
        except upscale_video.UpscaleError as exc:
            raise HTTPException(status_code=422, detail={
                "error_string": exc.code, "message_string": str(exc)[len(exc.code) + 2:],
            }) from None

        def attach(task) -> None:
            target = upscale_video.source_path(task.id)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(staged), str(target))
            task.upscale_plan = plan
            task.segments_int = int(plan["segments_int"])
            task.stage_string = "splitting the clip into segments"

        task = await queue.enqueue(prompt, prepare=attach)
        if hasattr(queue, "_ensure_upscale_split"):
            queue._ensure_upscale_split(task)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
        if own:
            await client.aclose()
    return {"output_url": task.output_url, "task_id": task.id,
            "segments_int": task.segments_int,
            "frames_estimate_int": int(plan.get("frames_estimate_int") or 0),
            "fps_string": plan.get("fps_string", "")}


@router.api_route("/api-render-get-task-by-url", methods=["GET", "POST"])
async def api_render_get_task_by_url(
    request: Request, url: Optional[str] = Query(default=None)
) -> Any:
    target = (url or "").strip()
    if not target and request.method == "POST":
        try:
            body = json.loads(await request.body() or b"{}")
            target = str(body.get("url") or body.get("output_url") or "").strip()
        except json.JSONDecodeError:
            target = ""
    if not target:
        raise HTTPException(status_code=400, detail="url required")
    task = _queue(request).find_by_output_url(target)
    if task is None:
        raise HTTPException(status_code=404, detail="task not found")
    return [task.public_dict()]


class CharacterGenRequest(BaseModel):
    prompt: str
    prompt_b: str = ""
    negative_prompt: str = ""
    mask_url: str = ""
    mask_url_b: str = ""
    user_name: str = "autorig-bot"
    source_task_id: str = ""
    telegram_chat_id: int = 0


class CharacterGenFromImageRequest(BaseModel):
    image_url: str = ""
    user_name: str = "autorig-bot"
    source_task_id: str = ""


class CharacterCollectionMemberRequest(BaseModel):
    index: int
    title: str
    prompt: str
    prompt_b: str = ""
    negative_prompt: str = ""
    mask_url: str = ""
    mask_url_b: str = ""


class CharacterCollectionRequest(BaseModel):
    collection_guid: str
    collection_title: str
    collection_description: str
    collection_tags: List[str]
    members: List[CharacterCollectionMemberRequest]
    user_name: str = "autorig-bot"
    source_task_id: str = ""
    telegram_chat_id: int = 0
    telegram_status_message_id: int = 0


class TelegramContextRequest(BaseModel):
    chat_id: int = 0
    message_id: int = 0
    status_message_id: int = 0


@router.post("/api-character-gen")
async def api_character_gen(request: Request, body: CharacterGenRequest) -> Dict[str, Any]:
    if not body.prompt.strip():
        raise HTTPException(status_code=400, detail="prompt required")
    job = await _chargen(request).create(
        prompt=body.prompt,
        prompt_b=body.prompt_b,
        negative_prompt=body.negative_prompt,
        mask_url=body.mask_url,
        mask_url_b=body.mask_url_b,
        user_name=body.user_name,
        source_task_id=body.source_task_id,
        telegram_chat_id=body.telegram_chat_id,
    )
    return job.public_dict()


@router.post("/api-character-gen/collection")
async def api_character_gen_collection(
    request: Request, body: CharacterCollectionRequest
) -> Dict[str, Any]:
    try:
        guid = str(uuid.UUID(body.collection_guid))
    except (ValueError, TypeError, AttributeError):
        raise HTTPException(status_code=400, detail="collection_guid must be a UUID")
    if len(body.members) != 15:
        raise HTTPException(status_code=400, detail="collection must contain exactly 15 members")
    indexes = [int(member.index) for member in body.members]
    if sorted(indexes) != list(range(1, 16)) or len(set(indexes)) != 15:
        raise HTTPException(status_code=400, detail="member indexes must be unique 1..15")
    if not body.collection_title.strip() or not body.collection_description.strip():
        raise HTTPException(status_code=400, detail="collection metadata is incomplete")
    if any(not member.prompt.strip() or not member.title.strip() for member in body.members):
        raise HTTPException(status_code=400, detail="every member needs title and prompt")

    jobs = await _chargen(request).create_collection(
        collection_guid=guid,
        collection_title=body.collection_title.strip()[:256],
        collection_description=body.collection_description.strip()[:2000],
        collection_tags=[str(tag).strip()[:64] for tag in body.collection_tags if str(tag).strip()][
            :20
        ],
        members=[member.model_dump() for member in sorted(body.members, key=lambda item: item.index)],
        user_name=body.user_name,
        source_task_id=body.source_task_id,
        telegram_chat_id=body.telegram_chat_id,
        telegram_status_message_id=body.telegram_status_message_id,
    )
    return {
        "collection_guid": guid,
        "collection_size": len(jobs),
        "jobs": [job.public_dict() for job in jobs],
    }


@router.post("/api-character-gen/from-image")
async def api_character_gen_from_image(
    request: Request, body: CharacterGenFromImageRequest
) -> Dict[str, Any]:
    """Generate a 3D model from a picture the caller already has.

    The Hunyuan API fetches the image itself, so the url has to be publicly
    reachable over plain http(s) - a data url or an internal path fails inside
    the worker, far from here, as a generic generation error.
    """
    image_url = (body.image_url or "").strip()
    if not image_url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="image_url must be a public http(s) url")
    job = await _chargen(request).create_from_image(
        image_url=image_url,
        user_name=body.user_name,
        source_task_id=body.source_task_id,
    )
    return job.public_dict()


@router.get("/api-character-gen")
async def api_character_gen_list(request: Request) -> Dict[str, Any]:
    """Jobs a client may still be waiting on — used to re-attach bot watchers."""
    return {"jobs": [j.public_dict() for j in _chargen(request).active_jobs()]}


@router.post("/api-character-gen/{job_id}/telegram-context")
async def api_character_gen_telegram_context(
    request: Request, job_id: str, body: TelegramContextRequest
) -> Dict[str, Any]:
    job = await _chargen(request).set_telegram_context(
        job_id,
        chat_id=body.chat_id,
        message_id=body.message_id,
        status_message_id=body.status_message_id,
    )
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job.public_dict()


@router.get("/api-character-gen/{job_id}")
async def api_character_gen_status(request: Request, job_id: str) -> Dict[str, Any]:
    job = _chargen(request).get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job.public_dict()


@router.post("/api-character-gen/{job_id}/approve-image")
async def api_character_gen_approve_image(
    request: Request, job_id: str, variant: str = Query(default="a")
) -> Dict[str, Any]:
    job, transitioned = await _chargen(request).approve_image(job_id, variant)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    payload = job.public_dict()
    payload["transitioned"] = transitioned
    return payload


@router.post("/api-character-gen/{job_id}/resume")
async def api_character_gen_resume(request: Request, job_id: str) -> Dict[str, Any]:
    job, transitioned = await _chargen(request).resume(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    payload = job.public_dict()
    payload["transitioned"] = transitioned
    return payload


@router.post("/api-character-gen/{job_id}/regenerate-image")
async def api_character_gen_regenerate_image(request: Request, job_id: str) -> Dict[str, Any]:
    job, transitioned = await _chargen(request).regenerate_image(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    payload = job.public_dict()
    payload["transitioned"] = transitioned
    return payload


@router.post("/api-character-gen/{job_id}/discard")
async def api_character_gen_discard(request: Request, job_id: str) -> Dict[str, Any]:
    job = await _chargen(request).discard(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job.public_dict()


@router.post("/api-character-gen/kick")
async def api_character_gen_kick(request: Request) -> Dict[str, Any]:
    """The farm is fixed: stop serving out backoffs chosen for a broken one."""
    manager = _chargen(request)
    revived = await manager.revive_failed()
    refunded = await manager.refund_attempts()
    kicked = await manager.kick_parked()
    return {"revived": revived, "refunded": refunded, "kicked": kicked}


@router.post("/api-character-gen/sweep-chats")
async def api_character_gen_sweep_chats(request: Request) -> Dict[str, Any]:
    """Empty the private chats and let the next pass re-post the live queue.

    Same thing the service does at startup. Exposed so the operator can ask for
    it from the chat without anyone restarting a service by hand.
    """
    delivery = getattr(request.app.state, "delivery", None)
    if delivery is None:
        raise HTTPException(status_code=503, detail="delivery service not running")
    removed = await delivery.sweep_private_chats()
    return {"removed": removed}


@router.post("/api-character-gen/cleanup-for-task/{task_id}")
async def api_character_gen_cleanup_for_task(request: Request, task_id: str) -> Dict[str, Any]:
    """Take a finished job's cards back out of the private chat.

    Called once the conversion the job was submitted as has reached its end,
    which is the point where the job is genuinely done and its buttons are
    dead weight. Unknown task ids are fine: most conversions have no job.
    """
    manager = _chargen(request)
    job = manager.job_for_task(task_id)
    if job is None:
        return {"cleaned": 0, "job_id": None}
    delivery = getattr(request.app.state, "delivery", None)
    if delivery is None:
        raise HTTPException(status_code=503, detail="delivery service not running")
    cleaned = await delivery.cleanup_chat(job)
    return {"cleaned": cleaned, "job_id": job.id}


@router.post("/api-character-gen/{job_id}/mark-submitted")
async def api_character_gen_mark_submitted(
    request: Request, job_id: str, task_id: str = Query(default="")
) -> Dict[str, Any]:
    job = await _chargen(request).mark_submitted(job_id, task_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job.public_dict()
