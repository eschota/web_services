"""
AutoRig Online - Main FastAPI Application
=========================================
API for automatic 3D model rigging service.
"""
import os
import uuid
import shutil
import asyncio
import time
import math
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict, Any, Tuple, Set, Callable
import hashlib
import hmac
import secrets
import json
import base64
import tempfile
import zipfile
import re
import html
from pathlib import Path
from contextlib import asynccontextmanager
from urllib.parse import urlparse, urlsplit, quote, unquote, parse_qsl, urlencode
from starlette.background import BackgroundTask

from fastapi import FastAPI, Request, Response, Depends, HTTPException, UploadFile, File, Form, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import RedirectResponse, JSONResponse, FileResponse, HTMLResponse, Response
from fastapi.middleware.gzip import GZipMiddleware
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, delete, or_, update, text
from sqlalchemy.exc import IntegrityError
from slowapi import Limiter
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded

from config import (
    APP_NAME, APP_URL, DEBUG, SECRET_KEY,
    DATABASE_URL,
    UPLOAD_DIR, MAX_UPLOAD_SIZE_MB,
    RATE_LIMIT_TASKS_PER_MINUTE, RATE_LIMIT_AGENT_REGISTER, is_admin_email,
    ANON_FREE_LIMIT,
    TELEGRAM_BOT_TOKEN, TELEGRAM_BOT_USERNAME,
    VIEWER_DEFAULT_SETTINGS_PATH,
    MIN_FREE_SPACE_GB, CLEANUP_CHECK_INTERVAL_CYCLES, CLEANUP_MIN_AGE_HOURS,
    UPLOAD_PRESSURE_CLEANUP_MIN_AGE_HOURS,
    NEW_TASK_MIN_FREE_GB, NEW_TASK_PURGE_TASKS_MAX_FREED_GB,
    AUTOMATIC_TASK_DB_DELETION,
    STUCK_HOUR_MINUTES,
    STUCK_HOUR_MAX_REQUEUES,
    GALLERY_DB_PURGE_INTERVAL_CYCLES,
    GALLERY_UPSTREAM_PURGE_BATCH,
    GALLERY_UPSTREAM_PURGE_ROUNDS,
    TASK_CACHE_MAX_GB,
    GA_MEASUREMENT_ID, GA_API_SECRET,
    GUMROAD_PRODUCT_CREDITS,
    BLENDER_PLUGIN_AB_VARIANTS,
    AUTORIG_DONATION_PRODUCT_KEYS,
    AUTORIG_SUBSCRIPTION_PRODUCT_KEYS,
    AUTORIG_SUBSCRIPTION_PRICE_USD,
    AUTORIG_TASK_PACK_PRODUCT_KEY,
    AUTORIG_TASK_PACK_TASKS,
    AUTORIG_TASK_PACK_PRICE_USD,
    subscription_offer,
    DONATION_GOAL_USD,
    DONATION_BASELINE_USD,
    AUTORIG_CRYPTO_TIERS,
    CRYPTO_RECEIVE_NETWORKS,
    CRYPTO_ALLOWED_TIER_KEYS,
    CRYPTO_ALLOWED_NETWORK_IDS,
    CRYPTO_DISCOUNT_FRACTION,
    CRYPTO_BTC_USD_RATE,
    RATE_LIMIT_CRYPTO_SUBMIT,
    YOUTUBE_REFRESH_TOKEN,
    SUPPORT_CHAT_MESSAGE_MAX_CHARS,
    RESEND_WEBHOOK_SECRET,
    RATE_LIMIT_SUPPORT_CHAT_SESSION,
    RATE_LIMIT_SUPPORT_CHAT_MESSAGE,
    RATE_LIMIT_SUPPORT_CHAT_MESSAGES_POLL,
    AUTORIG_MIGRATION_READ_ONLY,
    ARTIFACT_CACHE_RESERVE_GB,
)
from viewer_environment import build_viewer_environment_from_settings
from viewer_theme_contract import validate_viewer_theme_lighting
from worker_artifact_urls import canonical_worker_artifact_url, is_viewer_artifact_url
from worker_transport import worker_http_client
import paid_llm
from farm_llm_api import router as farm_llm_router
from artifact_cache import (
    ArtifactSource,
    creation_block_reason as artifact_creation_block_reason,
    lookup_cached_artifact,
    run_retention as run_artifact_cache_retention,
    start_artifact_cache_workers,
    stop_artifact_cache_workers,
    worker_identity as artifact_worker_identity,
)
from model_sale_offers import build_router as build_model_sale_router
from database import (
    init_db, get_db, AsyncSessionLocal, User, AnonSession, ApiKey, Task, TaskLike, TaskFilePurchase,
    Scene, SceneLike, Feedback, WorkerEndpoint, YoutubeCredentials,
    TaskAnimationPurchase, TaskAnimationBundlePurchase, TaskAnimalAnimationPackPurchase,
    GumroadPurchase, PurchaseCheckoutIntent, RoadmapVote,
    CryptoPaymentReport, EmailCampaignClick, EmailCampaignSend, EmailDeliveryEvent,
    SupportChatSession,
    SupportChatMessage,
    AnimalAnimationApprovedClip,
    AnimalAnimationCandidate,
    AnimalAnimationFittingJob,
    AnimalAnimationLibraryActivation,
    AnimalAnimationLibraryArtifact,
    AnimalAnimationLibraryVersion,
    TaskAnimationCorrection,
    reset_admin_overlay_counters,
    get_or_create_admin_overlay_counters,
    get_public_gallery_stats,
)
from models import (
    TaskCreateResponse, TaskStatusResponse,
    TaskHistoryItem, TaskHistoryResponse,
    UserInfo, UserNotificationSettingsUpdate, AnonInfo, AuthStatusResponse,
    ApiKeyItem, ApiKeyListResponse, ApiKeyCreateResponse,
    AdminUserListItem, AdminUserListResponse,
    AdminBalanceUpdate, AdminBalanceResponse,
    AdminUserTaskItem, AdminUserTasksResponse,
    AdminStatsResponse, AdminOverlayMetricsResponse, AdminTaskListItem, AdminTaskListResponse,
    AdminTaskInspectResponse, AdminBulkTaskIdsRequest, AdminBulkRestartCountRecentRequest,
    AdminBulkAffectedResponse,
    AdminWorkerItem, AdminWorkerListResponse, AdminWorkerCreate, AdminWorkerUpdate,
    AdminTaskCacheMaxUpdate,
    WorkerQueueInfo, QueueStatusResponse,
    GalleryItem, GalleryResponse, LikeResponse, TaskCardInfo,
    PurchaseStateResponse, PurchaseRequest, PurchaseResponse,
    AnimalRigVariantsResponse, AnimalRigVariantItem, AnimalVariantFileState,
    AnimationCatalogItem, AnimationCatalogResponse,
    AnimationPurchaseRequest, AnimationPurchaseResponse,
    # Scene models
    SceneCreateRequest, SceneAddModelRequest, SceneUpdateRequest,
    SceneResponse, SceneModelInfo, TransformData,
    # Feedback models
    FeedbackCreateRequest, FeedbackItem, FeedbackListResponse,
    DonationStatsResponse, RoadmapVotesResponse, RoadmapVoteRequest,
    CryptoBuyConfigResponse, CryptoNetworkItem, CryptoTierItem,
    CryptoPaymentSubmitRequest, CryptoPaymentSubmitResponse,
    # Scene list models
    SceneListItem, SceneListResponse, SceneLikeResponse,
    AgentRegisterRequest, AgentRegisterResponse, AgentMeResponse,
    SupportChatSessionPostRequest,
    SupportChatSessionPostResponse,
    SupportChatMessagePostRequest,
    SupportChatMessagePostResponse,
    SupportChatMessageItem,
    SupportChatMessagesPollResponse,
)
from workers import (
    get_global_queue_status,
    quarantine_worker,
    clear_worker_quarantine,
    is_worker_quarantined,
    normalize_task_type,
    get_backend_worker_processing_counts,
    get_worker_effective_active,
)
from content_moderation import build_free3d_similar_query, schedule_task_poster_classification
from animal_submission_policy import (
    animal_detection_accepted,
    animal_preset_topology_compatible,
    animal_rejection_code,
    detected_animal_type,
)
from rig_v2_vision_policy import extract_vision_assessment
from viewer_theme_vision import analyze_backdrop_theme_with_openai
from auth import (
    get_google_auth_url, exchange_code_for_tokens, get_google_user_info,
    create_session, get_user_by_session, delete_session,
    get_or_create_user, get_or_create_anon_session,
    increment_anon_usage, can_create_task_anon, can_create_task_user,
    get_remaining_credits_anon, decrement_user_credits
)
from tasks import (
    create_conversion_task, update_task_progress, start_task_on_worker,
    get_task_by_id, get_user_tasks,
    get_all_users, update_user_balance,
    get_gallery_items, format_time_ago,
    find_and_reset_stale_tasks,
    find_and_retry_failed_collection_tasks,
    reset_stale_task,
    find_file_by_pattern,
    get_stalled_processing_tasks_by_worker,
    get_task_no_progress_minutes,
    resolve_prepared_glb_source_url,
    admin_requeue_task_to_created,
    persist_validated_worker_viewer_artifacts,
    reconcile_task_viewer_artifacts,
)
from task_priority import (
    PREEMPTION_ENABLED,
    QUEUE_CLASS_BACKGROUND,
    QUEUE_CLASS_INTERACTIVE,
    background_dispatch_budget,
    backfill_active_collection_tasks,
    dispatch_fifo_candidate,
    dispatch_queue_statement,
    dispatch_sort_key,
    metrics_snapshot as priority_metrics_snapshot,
    preempt_background_task,
    recover_incomplete_preemptions,
    select_preemption_victims,
    worker_supports_preemption,
)
from fleet_admission import fleet_admission_lock
from scheduler_wakeup import enqueue_wake, start_wake_listener, wait_for_wake

from animation_corrections import (
    MAX_PAYLOAD_BYTES as ANIMATION_CORRECTION_MAX_PAYLOAD_BYTES,
    AnimationCorrectionValidationError,
    canonical_json as canonical_animation_correction_json,
    load_json_object as load_animation_correction_json,
    payload_sha256 as animation_correction_sha256,
    validate_animation_corrections,
)
from animation_correction_exports import (
    EXPORT_TOKEN as ANIMATION_CORRECTION_EXPORT_TOKEN,
    apply_export_result as apply_animation_correction_export_result,
    dispatch_animation_correction_export,
    normalize_source_sha256 as normalize_animation_correction_source_sha256,
)


import re
import httpx

from ai_fleet import router as ai_fleet_router
from ai_graph import router as ai_graph_router
from ai_video_tools import router as ai_video_tools_router
from ai_controlnet_api import router as ai_controlnet_router
from ai_model_catalogue import router as ai_model_catalogue_router
from ai_services import router as ai_services_router
from ai_vision_api import router as ai_vision_router
from media_edit_api import router as media_edit_router
from namecheap_remote_api import router as namecheap_remote_router
from animal_animation_library import (
    ANIMAL_CLIP_IDS,
    ANIMAL_RIG_TYPES,
    AnimationCandidateCreateRequest,
    AnimationCandidateDecisionRequest,
    AnimationFittingJobCreateRequest,
    AnimationLibraryArtifactPutRequest,
    AnimationLibraryCreateRequest,
    AnimationLibraryError,
    AnimationLibraryRollbackRequest,
    activate_library_version,
    activation_for_task,
    activations_for_task,
    add_fitting_candidate,
    canonical_animation_id,
    create_fitting_job,
    create_library_version,
    current_activation as current_animation_library_activation,
    decide_fitting_candidate,
    find_library_version,
    get_fitting_job_payload,
    manifest_sha256 as calculate_animation_manifest_sha256,
    parse_matrix_animation_artifact,
    put_library_artifact,
    rollback_library_version,
    serialize_candidate,
    serialize_fitting_job,
    serialize_library_version,
    validate_animation_manifest,
    validate_glb_animation_contract,
)


def _env_feature_enabled(name: str, default: bool = False) -> bool:
    raw = str(os.getenv(name, "1" if default else "0")).strip().lower()
    return raw in {"1", "true", "yes", "on"}


BONE_CORRECTION_ENABLED = _env_feature_enabled("BONE_CORRECTION_ENABLED")
ANIMATION_FITTING_ENABLED = _env_feature_enabled("ANIMATION_FITTING_ENABLED")


def _require_feature_enabled(enabled: bool, feature_name: str) -> None:
    if not enabled:
        raise HTTPException(status_code=410, detail=f"{feature_name} is temporarily disabled")

# Throttle poster-classification recovery triggers from GET /api/task (per task_id).
_poster_recovery_throttle: Dict[str, float] = {}
POSTER_RECOVERY_THROTTLE_SEC = 20.0
PREFLIGHT_RENDER_DIR = Path("/var/autorig/preflight-renders")
PREFLIGHT_RENDER_MAX_BYTES = 6 * 1024 * 1024


async def get_dispatchable_workers(db: AsyncSession, queue_status, *, allow_quarantined: bool = False) -> List[Any]:
    """
    Return workers that are free according to both worker API and backend DB.
    The DB overlay avoids burst dispatch races where several tasks pick the same
    worker before its live /api-converter-glb counters update.
    """
    backend_processing = await get_backend_worker_processing_counts(db)
    return [
        w
        for w in (queue_status.workers if queue_status else [])
        if (
            w.available
            and (get_worker_effective_active(w, backend_processing) < w.max_concurrent)
            and ((w.total_pending or 0) <= 0)
            and (w.queue_size <= 0)
            and (allow_quarantined or not is_worker_quarantined(w.url))
        )
    ]


def _pop_preflight_render_image_from_meta(meta: Optional[Dict[str, Any]]) -> Optional[str]:
    if not isinstance(meta, dict):
        return None
    for key in (
        "preflight_render_jpg_base64_string",
        "preflight_render_image_jpg_base64_string",
        "preview_image_jpg_base64_string",
    ):
        value = meta.pop(key, None)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def _decode_preflight_render_image(data_url_or_b64: str) -> bytes:
    raw = (data_url_or_b64 or "").strip()
    if "," in raw and raw.lower().startswith("data:image/"):
        raw = raw.split(",", 1)[1]
    if not raw:
        raise ValueError("empty preflight render image")

    def _decode_candidate(candidate: str) -> bytes:
        return base64.b64decode(candidate, validate=True)

    compact = re.sub(r"\s+", "", raw)
    try:
        data = _decode_candidate(compact)
    except Exception:
        # Multipart form parsing can turn literal '+' characters in a data URL
        # into spaces. Try that repair only after strict decoding fails.
        repaired = re.sub(r"\s+", "+", raw)
        data = _decode_candidate(repaired)

    if len(data) > PREFLIGHT_RENDER_MAX_BYTES:
        raise ValueError("preflight render image too large")
    if not (data.startswith(b"\xff\xd8\xff") or data.startswith(b"\x89PNG\r\n\x1a\n") or data.startswith(b"RIFF")):
        raise ValueError("unsupported preflight render image")
    return data


def _save_preflight_render_image(task_id: str, data_url_or_b64: Optional[str]) -> None:
    if not data_url_or_b64:
        return
    try:
        image_bytes = _decode_preflight_render_image(data_url_or_b64)
        PREFLIGHT_RENDER_DIR.mkdir(parents=True, exist_ok=True)
        tmp_path = PREFLIGHT_RENDER_DIR / f"{task_id}.tmp"
        final_path = PREFLIGHT_RENDER_DIR / f"{task_id}.jpg"
        tmp_path.write_bytes(image_bytes)
        tmp_path.replace(final_path)
        print(f"[PreflightRender] Saved render image for task {task_id}: {final_path} ({len(image_bytes)} bytes)")
    except Exception as e:
        print(f"[PreflightRender] Failed to save render image for task {task_id}: {e}")



def _task_needs_poster_classification(task) -> bool:
    if getattr(task, "status", None) != "done":
        return False
    if getattr(task, "content_classified_at", None) is None:
        return True
    cv = getattr(task, "content_classifier_version", None) or ""
    return ":pipeline_error" in cv or ":fetch_error" in cv or ":poster_pending" in cv


def _schedule_poster_recovery_throttled(task_id: str) -> None:
    now = time.monotonic()
    last = _poster_recovery_throttle.get(task_id, 0.0)
    if now - last < POSTER_RECOVERY_THROTTLE_SEC:
        return
    _poster_recovery_throttle[task_id] = now
    if len(_poster_recovery_throttle) > 5000:
        for k in list(_poster_recovery_throttle.keys())[:2500]:
            del _poster_recovery_throttle[k]
    schedule_task_poster_classification(task_id)


_viewer_reconcile_schedule_throttle: Dict[str, float] = {}


async def _run_viewer_artifact_reconciliation(task_id: str) -> None:
    try:
        async with AsyncSessionLocal() as background_db:
            task = await get_task_by_id(background_db, task_id)
            if not task or task.status != "done":
                return
            await reconcile_task_viewer_artifacts(background_db, task)
    except Exception as error:
        print(
            f"[ViewerArtifacts] Late reconciliation failed for {task_id}: "
            f"{type(error).__name__}: {error}"
        )


def _schedule_viewer_artifact_reconciliation(task_id: str) -> None:
    now = time.monotonic()
    last = _viewer_reconcile_schedule_throttle.get(task_id, 0.0)
    if now - last < 300.0:
        return
    _viewer_reconcile_schedule_throttle[task_id] = now
    if len(_viewer_reconcile_schedule_throttle) > 5000:
        for key in list(_viewer_reconcile_schedule_throttle.keys())[:2500]:
            _viewer_reconcile_schedule_throttle.pop(key, None)
    asyncio.create_task(_run_viewer_artifact_reconciliation(task_id))

def _url_path_endswith_glb(url: str) -> bool:
    """True if URL path ends with .glb (query/fragment ignored)."""
    from urllib.parse import urlparse

    try:
        path = urlparse(url or "").path or ""
    except Exception:
        path = url or ""
    return path.lower().endswith(".glb")


FACE_RIG_ANALYZE_HEAD_PROXY_URL = os.getenv(
    "FACE_RIG_ANALYZE_HEAD_PROXY_URL",
    "https://worker-0001.free3d.online/api/face-rig/analyze-head",
)
_face_rig_analysis_locks: Dict[str, asyncio.Lock] = {}


def _get_face_rig_analysis_lock(task_id: str) -> asyncio.Lock:
    lock = _face_rig_analysis_locks.get(task_id)
    if lock is None:
        lock = asyncio.Lock()
        _face_rig_analysis_locks[task_id] = lock
    return lock


def _load_face_rig_analysis(task: Task) -> Optional[dict]:
    raw = getattr(task, "face_rig_analysis", None)
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except Exception:
        return None
    return data if isinstance(data, dict) else None

# =============================================================================
# Google Analytics 4 Helper
# =============================================================================
async def send_ga4_event(client_id: str, event_name: str, params: dict = None):
    """
    Send event to GA4 via Measurement Protocol.
    """
    if not GA_MEASUREMENT_ID or not GA_API_SECRET or not client_id:
        if DEBUG:
            print(f"[GA4] Skipping event '{event_name}' (missing config or client_id)")
        return
    
    url = f"https://www.google-analytics.com/mp/collect?measurement_id={GA_MEASUREMENT_ID}&api_secret={GA_API_SECRET}"
    payload = {
        "client_id": client_id,
        "events": [{
            "name": event_name,
            "params": params or {}
        }]
    }
    
    try:
        async with worker_http_client(timeout=10.0) as client:
            resp = await client.post(url, json=payload)
            if DEBUG:
                print(f"[GA4] Event '{event_name}' sent. Status: {resp.status_code}")
    except Exception as e:
        print(f"[GA4] Failed to send event '{event_name}': {e}")


# =============================================================================
# Viewer Settings Defaults (global file + fallback)
# =============================================================================
DEFAULT_VIEWER_SETTINGS: dict = {
    "mainLightIntensity": 3.0,
    "envIntensity": 1.0,
    "reflectionIntensity": 3.0,
    "modelRotation": "z180",
    "bgColor": "#000000",
    "groundColor": "#222222",
    "groundSize": 1.0,
    "shadowIntensity": 0.5,
    "shadowRadius": 1.0,
    "sunRotation": 45.0,
    "sunInclination": 45.0,
    "timeOfDay": 12.0,
    "ambientColor": "#ffffff",
    "ambientIntensity": 0.3,
    "fogColor": "#000000",
    "fogDensity": 0.0,
    "lightingPreset": "day",
    "camera": {
        "position": {"x": 0, "y": 1.6, "z": 3.5},
        "target": {"x": 0, "y": 1.0, "z": 0},
    },
    "syncAdjChannel": False,
    "bloom": {"strength": 0.0, "threshold": 0.8, "radius": 0.4},
    "adjustments": {
        "albedo": {
            "brightness": 1.0, "contrast": 1.0, "saturation": 1.0, "mode": 0,
            "maskColor": "#ffffff", "softness": 0.5, "emissiveMult": 2.0,
            "blendColor": "#ffffff", "invert": False
        },
        "ao": {
            "brightness": 1.0, "contrast": 1.0, "saturation": 1.0, "mode": 0,
            "maskColor": "#ffffff", "softness": 0.5, "emissiveMult": 2.0,
            "blendColor": "#ffffff", "invert": False
        },
        "normal": {
            "brightness": 1.0, "contrast": 1.0, "saturation": 1.0, "mode": 0,
            "maskColor": "#ffffff", "softness": 0.5, "emissiveMult": 2.0,
            "blendColor": "#ffffff", "invert": False
        },
        "roughness": {
            "brightness": 1.0, "contrast": 1.0, "saturation": 1.0, "mode": 0,
            "maskColor": "#ffffff", "softness": 0.5, "emissiveMult": 2.0,
            "blendColor": "#ffffff", "invert": False
        },
        "metalness": {
            "brightness": 1.0, "contrast": 1.0, "saturation": 1.0, "mode": 0,
            "maskColor": "#ffffff", "softness": 0.5, "emissiveMult": 2.0,
            "blendColor": "#ffffff", "invert": False
        },
        "emissive": {
            "brightness": 1.0, "contrast": 1.0, "saturation": 1.0, "mode": 0,
            "maskColor": "#ffffff", "softness": 0.5, "emissiveMult": 2.0,
            "blendColor": "#ffffff", "invert": False
        },
    },
    "aoSettings": {"samples": 32, "radius": 0.15, "intensity": 1.5},
}


def _read_json_file(path: str) -> Optional[dict]:
    try:
        p = Path(path)
        if not p.exists():
            return None
        raw = p.read_text(encoding="utf-8")
        data = json.loads(raw)
        if isinstance(data, dict):
            return data
        return None
    except Exception as e:
        print(f"[ViewerDefaults] Failed to read json file {path}: {e}")
        return None


def _atomic_write_json_file(path: str, data: dict) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True)
    tmp_fd = None
    tmp_path = None
    try:
        tmp_fd, tmp_path = tempfile.mkstemp(prefix=p.name + ".", suffix=".tmp", dir=str(p.parent))
        with os.fdopen(tmp_fd, "w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        tmp_fd = None
        os.replace(tmp_path, str(p))
        tmp_path = None
    finally:
        if tmp_fd is not None:
            try:
                os.close(tmp_fd)
            except Exception:
                pass
        if tmp_path is not None:
            try:
                os.unlink(tmp_path)
            except Exception:
                pass


# =============================================================================
# Background Task Worker
# =============================================================================
background_task_running = False
background_worker_cycle_count = 0  # Track cycles for periodic stale task checks
_task_scheduler_queue: asyncio.Queue[None] = asyncio.Queue(maxsize=1)
_task_scheduler_lock = asyncio.Lock()


def wake_task_scheduler() -> None:
    """Wake the single dispatch path after an interactive task is committed."""
    enqueue_wake(_task_scheduler_queue)


async def _dispatch_priority_queue(db: AsyncSession, queue_status) -> None:
    """Dispatch full-converter work with interactive priority and one-slot reserve."""
    async with _task_scheduler_lock, fleet_admission_lock():
        # The caller's status can predate a concurrent Renderfin Hunyuan
        # admission. Refresh it only after both dispatch paths are serialized.
        queue_status = await get_global_queue_status(db=db)
        dispatch_now = datetime.utcnow()
        queued_result = await db.execute(dispatch_queue_statement(Task, dispatch_now))
        queued_tasks = sorted(queued_result.scalars().all(), key=dispatch_sort_key)
        interactive = [
            task for task in queued_tasks if task.queue_class != QUEUE_CLASS_BACKGROUND
        ]
        background = [
            task for task in queued_tasks if task.queue_class == QUEUE_CLASS_BACKGROUND
        ]

        free_workers = await get_dispatchable_workers(db, queue_status)
        if not free_workers and interactive:
            fallback_workers = await get_dispatchable_workers(
                db, queue_status, allow_quarantined=True
            )
            if fallback_workers:
                free_workers = fallback_workers
                print(
                    "[Priority] All free workers quarantined; degraded fallback "
                    "is available to interactive work only"
                )

        cross_background_capacity = None
        if PREEMPTION_ENABLED:
            try:
                from renderfin import hunyuan_client

                async with worker_http_client(follow_redirects=True) as client:
                    cross_background_capacity = (
                        await hunyuan_client.shared_full_background_capacity(client)
                    )
            except Exception as exc:
                # Background work fails closed; interactive dispatch and recall
                # continue below without depending on this observability probe.
                print(f"[Priority] Cross-pipeline capacity probe failed: {exc}")

        reserve_excess = int(
            (cross_background_capacity or {}).get("excess_background_slots") or 0
        )
        if reserve_excess and PREEMPTION_ENABLED:
            active_result = await db.execute(
                select(Task).where(
                    Task.status == "processing",
                    Task.pipeline_kind != "generate",
                    Task.pipeline_kind != "v3",
                    Task.queue_class == QUEUE_CLASS_BACKGROUND,
                    Task.preemption_state == "none",
                )
            )
            active_background = []
            for task in active_result.scalars().all():
                worker = next(
                    (
                        item
                        for item in queue_status.workers
                        if item.url.rstrip("/")
                        == str(task.worker_api or "").rstrip("/")
                    ),
                    None,
                )
                if worker and worker.available and worker_supports_preemption(worker):
                    active_background.append(task)
            victims = select_preemption_victims(active_background, reserve_excess)
            print(
                "[Priority] Repairing background reserve: "
                f"healthy={cross_background_capacity['healthy']} "
                f"occupied={cross_background_capacity['background_occupied']} "
                f"limit={cross_background_capacity['background_limit']}"
            )
            results = await asyncio.gather(
                *(preempt_background_task(task.id) for task in victims),
                return_exceptions=True,
            )
            released_slots = sum(result is True for result in results)
            remaining_excess = max(0, reserve_excess - released_slots)
            if remaining_excess:
                from renderfin import hunyuan_client

                async with worker_http_client(follow_redirects=True) as client:
                    released = await hunyuan_client.preempt_background_hunyuan_many(
                        client,
                        limit=remaining_excess,
                        shared_full_converter_only=True,
                    )
                    released_slots += len(released)
            if released_slots:
                wake_task_scheduler()
            # Re-read both DB bindings and worker telemetry on the next locked
            # cycle; do not dispatch from the stale over-capacity snapshot.
            return

        async def _try_dispatch(worker, candidates: List[Task]) -> bool:
            async def _attempt(task: Task):
                return await start_task_on_worker(db, task, worker.url)

            return await dispatch_fifo_candidate(candidates, _attempt)

        used_workers: set[str] = set()
        for worker in free_workers:
            if not interactive:
                break
            if await _try_dispatch(worker, interactive):
                used_workers.add(worker.url)

        remaining_free = [w for w in free_workers if w.url not in used_workers]
        background_workers = [
            worker
            for worker in remaining_free
            if worker_supports_preemption(worker) and not is_worker_quarantined(worker.url)
        ]
        background_budget = min(
            len(background),
            len(background_workers),
            background_dispatch_budget(remaining_free, len(interactive)),
            (
                int(cross_background_capacity["available_background_slots"])
                if cross_background_capacity is not None
                else 0
            )
            if PREEMPTION_ENABLED
            else len(background_workers),
        )
        for worker in background_workers[:background_budget]:
            await _try_dispatch(worker, background)

        if interactive and PREEMPTION_ENABLED:
            active_result = await db.execute(
                select(Task).where(
                    Task.status == "processing",
                    Task.pipeline_kind != "generate",
                    Task.pipeline_kind != "v3",
                    Task.queue_class == QUEUE_CLASS_BACKGROUND,
                    Task.preemption_state == "none",
                )
            )
            active_background = []
            for task in active_result.scalars().all():
                worker = next(
                    (
                        item
                        for item in queue_status.workers
                        if item.url.rstrip("/") == str(task.worker_api or "").rstrip("/")
                    ),
                    None,
                )
                if worker and worker.available and worker_supports_preemption(worker):
                    active_background.append(task)
            victims = select_preemption_victims(active_background, len(interactive))
            released_slots = 0
            if victims:
                print(
                    f"[Priority] Recalling {len(victims)} background task(s) "
                    f"for {len(interactive)} waiting interactive task(s)"
                )
                results = await asyncio.gather(
                    *(preempt_background_task(task.id) for task in victims),
                    return_exceptions=True,
                )
                released_slots = sum(result is True for result in results)

            # A collection Hunyuan stage can occupy a shared full-converter
            # slot without having an AutoRig Task row in processing. Recall
            # only shared/full nodes here; dedicated Hunyuan capacity cannot
            # satisfy an interactive full-conversion job.
            hunyuan_needed = max(0, len(interactive) - released_slots)
            if hunyuan_needed:
                from renderfin import hunyuan_client

                async with worker_http_client(follow_redirects=True) as client:
                    released = await hunyuan_client.preempt_background_hunyuan_many(
                        client,
                        limit=hunyuan_needed,
                        shared_full_converter_only=True,
                    )
                    released_slots += len(released)
            if released_slots:
                wake_task_scheduler()

        if queued_tasks and not free_workers and not (interactive and PREEMPTION_ENABLED):
            print(
                f"[Priority] queued interactive={len(interactive)} "
                f"background={len(background)}; no free full-converter slot"
            )


def _try_acquire_gallery_purge_lock():
    """
    Exclusive non-blocking lock so only one uvicorn worker runs gallery DB purge at a time
    (--workers N would otherwise execute N purges in parallel).
    """
    import fcntl

    path = os.getenv("GALLERY_PURGE_LOCK_PATH", "/var/autorig/locks/gallery_purge.lock")
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
    except Exception:
        path = "/tmp/autorig_gallery_purge.lock"
    f = None
    try:
        f = open(path, "a+")
        fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return f
    except (BlockingIOError, OSError):
        if f is not None:
            try:
                f.close()
            except Exception:
                pass
        return None


def _release_gallery_purge_lock(lock_file) -> None:
    if lock_file is None:
        return
    import fcntl

    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()
    except Exception:
        pass


STALLED_ALERT_REPEAT_SECONDS = int(os.getenv("STALLED_ALERT_REPEAT_SECONDS", "3600"))
STALLED_TASK_THRESHOLD = int(os.getenv("STALLED_TASK_THRESHOLD", "1"))
STALLED_RECOVERY_HEALTHY_CYCLES = int(os.getenv("STALLED_RECOVERY_HEALTHY_CYCLES", "3"))
_stalled_worker_state: dict[str, dict] = {}


async def _monitor_stalled_workers(db: AsyncSession, queue_status=None) -> bool:
    """
    Detect workers with stale processing tasks, quarantine them and send periodic alerts.
    Returns True when at least one worker is currently stalled.
    """
    from config import STALE_TASK_TIMEOUT_MINUTES
    from telegram_bot import broadcast_worker_stalled

    now = datetime.utcnow()
    stalled_grouped = await get_stalled_processing_tasks_by_worker(
        db,
        min_stalled_minutes=STALE_TASK_TIMEOUT_MINUTES,
        queue_status=queue_status,
    )
    active_stalled_workers: set[str] = set()
    queue_by_url = {w.url: w for w in (queue_status.workers if queue_status else [])}

    for worker_url, tasks in stalled_grouped.items():
        if len(tasks) < STALLED_TASK_THRESHOLD:
            continue
        active_stalled_workers.add(worker_url)
        oldest_minutes = int(max(get_task_no_progress_minutes(t, now=now) for t in tasks) or 0)
        reason = f"stalled_tasks={len(tasks)}, oldest={oldest_minutes}m"
        quarantine_worker(worker_url, reason=reason)

        state = _stalled_worker_state.get(worker_url) or {}
        first_seen = state.get("first_seen_at") or now
        last_alert_at = state.get("last_alert_at")
        should_alert = (
            last_alert_at is None
            or (now - last_alert_at).total_seconds() >= STALLED_ALERT_REPEAT_SECONDS
        )
        if should_alert:
            sample_ids = [t.id for t in tasks[:3]]
            asyncio.create_task(
                broadcast_worker_stalled(
                    worker_url=worker_url,
                    stalled_tasks=len(tasks),
                    oldest_stalled_minutes=oldest_minutes,
                    sample_task_ids=sample_ids,
                )
            )
            last_alert_at = now

        _stalled_worker_state[worker_url] = {
            "first_seen_at": first_seen,
            "last_alert_at": last_alert_at,
            "healthy_cycles": 0,
        }

    # Recovery tracking for previously stalled workers.
    for worker_url in list(_stalled_worker_state.keys()):
        if worker_url in active_stalled_workers:
            continue
        state = _stalled_worker_state.get(worker_url) or {}
        healthy_cycles = int(state.get("healthy_cycles") or 0)
        worker_q = queue_by_url.get(worker_url)
        # Consider worker healthy when it responds and has no queue pressure.
        is_healthy_now = bool(
            worker_q
            and worker_q.available
            and worker_q.total_active == 0
            and worker_q.total_pending == 0
            and worker_q.queue_size == 0
        )
        healthy_cycles = healthy_cycles + 1 if is_healthy_now else 0
        if healthy_cycles >= STALLED_RECOVERY_HEALTHY_CYCLES:
            clear_worker_quarantine(worker_url)
            _stalled_worker_state.pop(worker_url, None)
            print(f"[Stalled Monitor] Worker recovered: {worker_url}")
        else:
            state["healthy_cycles"] = healthy_cycles
            _stalled_worker_state[worker_url] = state

    return len(active_stalled_workers) > 0

async def background_task_updater():
    """Background worker that updates all processing tasks periodically"""
    from database import AsyncSessionLocal, Task
    from config import STALE_CHECK_INTERVAL_CYCLES
    
    global background_task_running, background_worker_cycle_count
    background_task_running = True
    background_worker_cycle_count = 0
    
    print("[Background Worker] Started task updater")
    recovered = await recover_incomplete_preemptions()
    if recovered:
        print(f"[Priority] Recovered {recovered} interrupted preemption(s) at startup")

    async def _sync_processing_tasks(db):
        # Keep backend task rows aligned with terminal worker state before stall checks
        # and before dispatch can hand the same worker another queued task.
        result = await db.execute(
            select(Task).where(Task.status == "processing",
                # a generation task has no worker progress to go stale on;
                # its own pump owns the lifecycle until the mesh exists
                Task.pipeline_kind != "generate",
                # V3 rows belong to the durable V3 runtime (v3_runtime_mount)
                Task.pipeline_kind != "v3",
            )
        )
        processing_tasks = result.scalars().all()

        if not processing_tasks:
            return

        print(f"[Background Worker] Updating {len(processing_tasks)} processing tasks")

        # Update tasks concurrently (bounded) so the loop doesn't take minutes when many tasks are processing.
        # IMPORTANT: Each task gets its own DB session to avoid SQLAlchemy transaction conflicts.
        semaphore = asyncio.Semaphore(8)

        async def _update_one(task_id: str):
            async with semaphore:
                try:
                    async with AsyncSessionLocal() as task_db:
                        task = await get_task_by_id(task_db, task_id)
                        if task and task.status == "processing":
                            await update_task_progress(task_db, task)
                except Exception as e:
                    print(f"[Background Worker] Error updating task {task_id}: {e}")

        # Pass task IDs, not task objects (to get fresh data in each session).
        task_ids = [t.id for t in processing_tasks]
        await asyncio.gather(*[_update_one(tid) for tid in task_ids])
    
    while background_task_running:
        try:
            background_worker_cycle_count += 1
            
            async with AsyncSessionLocal() as db:
                queue_status = None
                force_stale_reset = False
                # =============================================================
                # 1. Worker state sync, queue snapshot + stall monitor, then stale reset, then dispatch
                #    (reset must run before dispatch so tasks moved to "created" post in the same tick)
                # =============================================================
                try:
                    recovered = await recover_incomplete_preemptions()
                    if recovered:
                        print(
                            f"[Priority] Recovered {recovered} late preemption "
                            "confirmation(s)"
                        )
                    await _sync_processing_tasks(db)

                    queue_status = await get_global_queue_status(db=db)
                    try:
                        stalled_detected = await _monitor_stalled_workers(db, queue_status=queue_status)
                        if stalled_detected:
                            force_stale_reset = True
                    except Exception as e:
                        print(f"[Background Worker] Stalled monitor error: {e}")

                    if force_stale_reset or (background_worker_cycle_count % STALE_CHECK_INTERVAL_CYCLES == 0):
                        try:
                            reset_count = await find_and_reset_stale_tasks(db, queue_status=queue_status)
                            if reset_count > 0:
                                reason = "forced" if force_stale_reset else "periodic"
                                print(f"[Background Worker] Auto-reset {reset_count} stale task(s) [{reason}]")
                        except Exception as e:
                            print(f"[Background Worker] Stale task check error: {e}")

                        try:
                            sh = await process_stuck_hour_tasks(db)
                            if sh > 0:
                                print(f"[Background Worker] Stuck-hour policy: {sh} action(s)")
                        except Exception as e:
                            print(f"[Background Worker] Stuck-hour policy error: {e}")

                    try:
                        collection_retries = await find_and_retry_failed_collection_tasks(db)
                        if collection_retries > 0:
                            print(
                                f"[Background Worker] Requeued {collection_retries} "
                                "failed collection member(s)"
                            )
                    except Exception as e:
                        print(f"[Background Worker] Collection retry error: {e}")

                    # Image->model->rig tasks advance here, so a model that just
                    # became riggable is dispatched in the same tick rather than
                    # waiting a whole cycle for the next one.
                    try:
                        from generation_tasks import pump_generation_tasks

                        await pump_generation_tasks(db)
                    except Exception as e:
                        print(f"[Background Worker] Generation pump error: {e}")

                    await _dispatch_priority_queue(db, queue_status)
                except Exception as e:
                    print(f"[Background Worker] Queue dispatch error: {e}")

                # =============================================================
                # 2.5. Disk space cleanup (every CLEANUP_CHECK_INTERVAL_CYCLES cycles)
                # =============================================================
                if background_worker_cycle_count % CLEANUP_CHECK_INTERVAL_CYCLES == 0:
                    try:
                        from main import cleanup_disk_space
                        await enforce_task_cache_max_size(db)
                        result = await cleanup_disk_space(
                            min_free_gb=MIN_FREE_SPACE_GB,
                            db=db,
                            delete_task_rows=AUTOMATIC_TASK_DB_DELETION,
                        )
                        if result["deleted_count"] > 0:
                            print(f"[Background Worker] Disk cleanup: freed {result['freed_gb']:.2f} GB, deleted {result['deleted_count']} items")
                    except Exception as e:
                        print(f"[Background Worker] Disk cleanup error: {e}")

                # =============================================================
                # 2.6–2.7 Gallery DB cleanup (single-worker lock; multi-round upstream)
                # Default: once per week (GALLERY_DB_PURGE_INTERVAL_CYCLES) — not every worker tick.
                # =============================================================
                if AUTOMATIC_TASK_DB_DELETION and background_worker_cycle_count % GALLERY_DB_PURGE_INTERVAL_CYCLES == 0:
                    lock_f = _try_acquire_gallery_purge_lock()
                    if lock_f is not None:
                        try:
                            upstream_deleted = 0
                            upstream_off = 0
                            for _round in range(GALLERY_UPSTREAM_PURGE_ROUNDS):
                                try:
                                    ur = await purge_gallery_upstream_dead_tasks(
                                        db,
                                        batch=GALLERY_UPSTREAM_PURGE_BATCH,
                                        offset=upstream_off,
                                    )
                                except Exception as e:
                                    print(f"[Background Worker] Gallery upstream purge error: {e}")
                                    break
                                upstream_deleted += ur["deleted"]
                                if ur["scanned"] == 0:
                                    break
                                if ur["deleted"] > 0:
                                    upstream_off = 0
                                else:
                                    upstream_off += ur["scanned"]
                            if upstream_deleted > 0:
                                print(
                                    f"[Background Worker] Gallery upstream purge: deleted {upstream_deleted} "
                                    f"task(s) in up to {GALLERY_UPSTREAM_PURGE_ROUNDS} round(s)"
                                )

                            try:
                                pr = await purge_tasks_without_poster_and_video(db)
                                if pr["deleted"] > 0:
                                    print(
                                        f"[Background Worker] Purged {pr['deleted']} stale task(s) "
                                        f"(no poster paths in JSON); scanned {pr['scanned']}"
                                    )
                            except Exception as e:
                                print(f"[Background Worker] No-assets purge error: {e}")
                        finally:
                            _release_gallery_purge_lock(lock_f)

                # =============================================================
                # 4. Poster classification recovery (pending or transient poster fetch errors)
                # =============================================================
                try:
                    async with AsyncSessionLocal() as db:
                        r2 = await db.execute(
                            select(Task.id).where(
                                Task.status == "done",
                                or_(
                                    Task.content_classified_at.is_(None),
                                    Task.content_classifier_version.like("%:fetch_error%"),
                                    Task.content_classifier_version.like("%:poster_pending%"),
                                ),
                            ).limit(25)
                        )
                        pending_poster = list(r2.scalars().all())
                    for tid in pending_poster:
                        try:
                            schedule_task_poster_classification(tid)
                        except Exception as e:
                            print(f"[Background Worker] Poster recovery schedule failed {tid}: {e}")
                except Exception as e:
                    print(f"[Background Worker] Poster recovery query error: {e}")
                
        except Exception as e:
            print(f"[Background Worker] Error: {e}")
        
        # Local and UDP wakeups accumulate in a coalescing queue.  There is no
        # Event.clear() window that can erase a concurrent notification; the
        # timeout remains a fail-safe database poll.
        await wait_for_wake(_task_scheduler_queue, timeout=5.0)
    
    print("[Background Worker] Stopped")


async def restart_background_worker(app: FastAPI):
    """Restart the in-process background worker task updater."""
    global background_task_running

    # Stop current loop and cancel current task (if any)
    background_task_running = False
    existing = getattr(app.state, "background_worker", None)
    if existing:
        existing.cancel()
        try:
            await existing
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[Background Worker] Failed to stop: {e}")

    # Start a new worker (it will set background_task_running = True)
    app.state.background_worker = asyncio.create_task(background_task_updater())


# =============================================================================
# App Setup
# =============================================================================
async def _run_startup_disk_maintenance() -> None:
    """Run pressure cleanup without holding the HTTP listener startup gate."""
    try:
        async with AsyncSessionLocal() as startup_db:
            await enforce_task_cache_max_size(startup_db)
            startup_cleanup = await cleanup_disk_space(
                min_free_gb=MIN_FREE_SPACE_GB,
                db=startup_db,
                delete_task_rows=AUTOMATIC_TASK_DB_DELETION,
            )
            if startup_cleanup.get("deleted_count", 0) > 0:
                print(
                    f"[Startup Disk] Cleanup freed {startup_cleanup.get('freed_gb', 0):.2f} GB, "
                    f"deleted {startup_cleanup.get('deleted_count', 0)} item(s)"
                )
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"[Startup Disk] Cleanup failed: {e}")


async def _artifact_cache_retention_loop() -> None:
    """Keep the storage reserve without deleting last-copy deliverables."""
    while True:
        try:
            result = await asyncio.to_thread(run_artifact_cache_retention)
            if result.get("marker_created"):
                from telegram_bot import broadcast_disk_space_low

                await broadcast_disk_space_low(
                    free_gb=float(result.get("free_bytes", 0)) / (1024**3),
                    target_gb=float(ARTIFACT_CACHE_RESERVE_GB),
                    zips_deleted=0,
                    tasks_purged=0,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[ArtifactCache] retention failed: {exc}")
        await asyncio.sleep(600)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan - startup and shutdown"""
    global background_task_running
    
    # Startup
    # Owner rule 2026-10-11 (replaces the 2026-09-27 wipe): a site restart
    # never loses render work. Renderfin keeps its queue; the start only asks
    # it to bring back what an older wipe cancelled moments ago.
    # AUTORIG_RESTART_POLICY=wipe brings the old wipe back.
    if os.getenv("AUTORIG_RESTART_POLICY", "resume").strip().lower() != "wipe":
        async def _resume_render_queue_on_start():
            try:
                import ai_vision_api
                async with worker_http_client() as client:
                    response = await client.post(
                        ai_vision_api.RENDERFIN_BASE.rstrip("/") + "/api-render/resume", timeout=60.0)
                data = response.json()
                print(f"[Startup] render queue kept (restart resume): revived "
                      f"{data.get('revived_int')} job(s) a restart had cancelled")
            except Exception as exc:
                print(f"[Startup] render queue resume skipped: {exc}")
        asyncio.create_task(_resume_render_queue_on_start())
    elif os.getenv("AUTORIG_WIPE_QUEUE_ON_START", "1").strip() not in ("0", "false", "no", ""):
        async def _wipe_render_queue_on_start():
            try:
                import ai_vision_api
                async with worker_http_client() as client:
                    response = await client.post(
                        ai_vision_api.RENDERFIN_BASE.rstrip("/") + "/api-render/reset",
                        params={"spare_non_graph": 1, "reason": "cancelled: server restarted — press Render again"}, timeout=120.0)
                data = response.json()
                print(f"[Startup] render queue wiped: {data.get('cancelled_queued_int')} queued, "
                      f"{data.get('cancelled_running_int')} running; boxes {data.get('boxes_object')}")
            except Exception as exc:
                print(f"[Startup] render queue wipe skipped: {exc}")
        asyncio.create_task(_wipe_render_queue_on_start())
    # Deferred Civitai posting (2026-09-30): the queue drains with no tab open.
    try:
        import ai_civitai_post
        ai_civitai_post.start_schedule_loop()
    except Exception as exc:
        print(f"[Startup] civitai schedule loop not started: {exc}")
    if AUTORIG_MIGRATION_READ_ONLY:
        # The staging database is migrated once offline before this mode is
        # enabled. Runtime startup performs no schema or filesystem writes.
        print("[Migration] read-only staging mode enabled")
    else:
        await init_db()
        os.makedirs(UPLOAD_DIR, exist_ok=True)
        classified = await backfill_active_collection_tasks()
        if classified:
            print(
                f"[Priority] Classified {classified} active Renderfin auto-submit(s) "
                "as collection_background"
            )

    app.state.background_worker = None
    app.state.scheduler_wake_transport = None
    app.state.youtube_retry_worker = None
    app.state.startup_disk_maintenance = None
    app.state.artifact_cache_stop = None
    app.state.artifact_cache_workers = []
    app.state.artifact_cache_retention = None

    if AUTORIG_MIGRATION_READ_ONLY:
        yield
        return

    # Cache eviction may probe hundreds of remote worker URLs under pressure.
    # It must never prevent uvicorn from opening port 8000.
    app.state.startup_disk_maintenance = asyncio.create_task(_run_startup_disk_maintenance())

    app.state.scheduler_wake_transport = await start_wake_listener(
        _task_scheduler_queue
    )

    # Start background worker
    app.state.background_worker = asyncio.create_task(background_task_updater())
    from youtube_upload import youtube_retry_worker
    app.state.youtube_retry_worker = asyncio.create_task(youtube_retry_worker())
    (
        app.state.artifact_cache_stop,
        app.state.artifact_cache_workers,
    ) = await start_artifact_cache_workers(_discover_task_artifact_sources)
    app.state.artifact_cache_retention = asyncio.create_task(
        _artifact_cache_retention_loop(),
        name="artifact-cache-retention",
    )
    # 2026-11-06 tiers: keep the M+-pinned Vision nodes warm (off unless
    # RENDERFIN_VISION_WARM_MINUTES > 0 and RENDERFIN_TIER_VISION_BOXES has mplus).
    try:
        import ai_vision_api as _ai_vision_api

        app.state.vision_warmer = _ai_vision_api.start_vision_warmer()
    except Exception as exc:
        app.state.vision_warmer = None
        print(f"[Vision] warm-up not started: {type(exc).__name__}: {exc}")
    # 2026-11-07 media edit (M+ similars on the ai-nodes): publish finished results, purge after 24 h.
    try:
        import media_edit_api as _media_edit_api

        app.state.media_edit_watcher = _media_edit_api.start_watcher()
    except Exception as exc:
        app.state.media_edit_watcher = None
        print(f"[MediaEdit] watcher not started: {type(exc).__name__}: {exc}")
    # V3 task runtime (2026-10-10): durable outbox -> Motion Transfer /api/mt/v3.
    # Restart-safe: unsettled bindings are re-enqueued, lost projections replayed.
    app.state.v3_runtime = None
    try:
        from v3_runtime_mount import start_v3_runtime

        app.state.v3_runtime = await start_v3_runtime(AsyncSessionLocal)
    except Exception as exc:
        print(f"[V3] runtime not started: {type(exc).__name__}: {exc}")
    
    # Send Telegram startup notification (fire-and-forget)
    try:
        from telegram_bot import broadcast_server_startup
        asyncio.create_task(broadcast_server_startup())
    except Exception as e:
        print(f"[Telegram] Failed to send startup notification: {e}")

    # Namecheap: facerig.autorig.online A record (if registrar API env set)
    try:
        from namecheap_remote_api import ensure_facerig_on_startup

        await asyncio.to_thread(ensure_facerig_on_startup)
    except Exception as e:
        print(f"[Namecheap DNS] Startup: {e}")

    try:
        await _sync_viewer_backdrop_themes_async()
    except Exception as e:
        print(f"[ViewerThemes] startup sync: {e}")

    yield
    
    # Shutdown
    background_task_running = False
    try:
        from v3_runtime_mount import stop_v3_runtime

        await stop_v3_runtime(getattr(app.state, "v3_runtime", None))
    except Exception as exc:
        print(f"[V3] runtime stop: {type(exc).__name__}: {exc}")
    background_worker = getattr(app.state, "background_worker", None)
    youtube_worker = getattr(app.state, "youtube_retry_worker", None)
    startup_disk_maintenance = getattr(app.state, "startup_disk_maintenance", None)
    artifact_cache_retention = getattr(app.state, "artifact_cache_retention", None)
    if background_worker:
        background_worker.cancel()
    if youtube_worker:
        youtube_worker.cancel()
    if startup_disk_maintenance:
        startup_disk_maintenance.cancel()
    if artifact_cache_retention:
        artifact_cache_retention.cancel()
    vision_warmer = getattr(app.state, "vision_warmer", None)
    if vision_warmer:
        vision_warmer.cancel()
    scheduler_wake_transport = getattr(app.state, "scheduler_wake_transport", None)
    if scheduler_wake_transport:
        scheduler_wake_transport.close()
    await stop_artifact_cache_workers(
        getattr(app.state, "artifact_cache_stop", None),
        getattr(app.state, "artifact_cache_workers", []),
    )
    try:
        if background_worker:
            await background_worker
    except asyncio.CancelledError:
        pass
    try:
        if startup_disk_maintenance:
            await startup_disk_maintenance
    except asyncio.CancelledError:
        pass
    try:
        if youtube_worker:
            await youtube_worker
    except asyncio.CancelledError:
        pass
    try:
        if artifact_cache_retention:
            await artifact_cache_retention
    except asyncio.CancelledError:
        pass


limiter = Limiter(key_func=get_remote_address)

app = FastAPI(
    title=APP_NAME,
    description="Automatic 3D model rigging service",
    version="1.0.0",
    lifespan=lifespan
)

# Add GZip compression for responses > 500 bytes.
# GLB task artifact responses set Content-Encoding: identity to avoid streaming gzip + HTTP/2 issues.
from task_owner import TaskOwnerMiddleware

# Inside GZip, so it reads plain JSON: records who submitted each render task.
app.add_middleware(TaskOwnerMiddleware)
app.add_middleware(GZipMiddleware, minimum_size=500)
# Civitai pages and CDN previews as media inputs (civitai_media.py).
from civitai_media import CivitaiMediaMiddleware, router as civitai_media_router
app.add_middleware(CivitaiMediaMiddleware)
# Private models (owner 2026-10-17): every GET/HEAD naming a private task is 404 for everyone but its owner and
# admins (task_privacy.py; nginx checks the files it serves itself through the same module's gate).
from task_privacy import PrivacyMiddleware
app.add_middleware(PrivacyMiddleware)
# Banned visitors (owner 2026-12-04): IP / email / visitor ids from /srv/autorig/live/config/site-bans.json.
from site_bans import SiteBanMiddleware
app.add_middleware(SiteBanMiddleware)
app.include_router(civitai_media_router)
# Search node: popular / random Civitai media (ai_civitai_search.py, 2026-09-28).
from ai_civitai_search import router as civitai_search_router
app.include_router(civitai_search_router)

app.state.limiter = limiter

app.include_router(ai_fleet_router)
app.include_router(ai_graph_router)
app.include_router(ai_video_tools_router)
from ai_wan_image import router as ai_wan_image_router
app.include_router(ai_wan_image_router)
app.include_router(ai_controlnet_router)
app.include_router(ai_model_catalogue_router)
app.include_router(ai_services_router)
app.include_router(ai_vision_router)
app.include_router(media_edit_router)
app.include_router(farm_llm_router)
app.include_router(namecheap_remote_router)


@app.middleware("http")
async def migration_read_only_guard(request: Request, call_next):
    if AUTORIG_MIGRATION_READ_ONLY and request.method.upper() not in {"GET", "HEAD", "OPTIONS"}:
        return JSONResponse(
            status_code=503,
            content={"detail": "AutoRig migration staging is read-only"},
            headers={"Retry-After": "300"},
        )
    return await call_next(request)


def _disabled_viewer_feature_for_path(path: str) -> Optional[str]:
    if not ANIMATION_FITTING_ENABLED and path.startswith("/api/admin/animation-fitting"):
        return "Animation fitting"
    if not BONE_CORRECTION_ENABLED and path.startswith("/api/task/") and "/animation-corrections" in path:
        return "Bone correction"
    return None


@app.middleware("http")
async def disabled_viewer_feature_guard(request: Request, call_next):
    feature_name = _disabled_viewer_feature_for_path(request.url.path)
    if feature_name:
        return JSONResponse(
            status_code=410,
            content={"detail": f"{feature_name} is temporarily disabled"},
        )
    return await call_next(request)


@app.exception_handler(RateLimitExceeded)
async def rate_limit_handler(request: Request, exc: RateLimitExceeded):
    return JSONResponse(
        status_code=429,
        content={"error": "Rate limit exceeded. Please try again later."}
    )


# =============================================================================
# Dependencies
# =============================================================================
ANON_COOKIE = "anon_id"
SESSION_COOKIE = "session"

_API_KEY_IDENTITY_SENTINEL = object()


async def resolve_api_key_identity(
    request: Request, db: AsyncSession
) -> Tuple[Optional[User], Optional[str]]:
    """
    Parse X-Api-Key / Authorization Bearer, validate against ApiKey rows.
    Cached per request. Updates last_used_at and commits on success.
    Returns (user, anon_id) where at most one of anon_id / user is set for a valid key.
    """
    cached = getattr(request.state, "_api_key_identity_result", _API_KEY_IDENTITY_SENTINEL)
    if cached is not _API_KEY_IDENTITY_SENTINEL:
        return cached  # type: ignore[return-value]

    api_key = request.headers.get("x-api-key")
    auth = request.headers.get("authorization") or ""
    if not api_key and auth.lower().startswith("bearer "):
        api_key = auth.split(" ", 1)[1].strip()

    if not api_key:
        out: Tuple[Optional[User], Optional[str]] = (None, None)
        request.state._api_key_identity_result = out
        return out

    prefix = None
    if api_key.startswith("ar_") and api_key.count("_") >= 2:
        try:
            prefix = api_key.split("_", 2)[1]
        except Exception:
            prefix = None
    if not prefix:
        out = (None, None)
        request.state._api_key_identity_result = out
        return out

    key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
    krs = await db.execute(
        select(ApiKey).where(
            ApiKey.key_prefix == prefix,
            ApiKey.revoked_at.is_(None),
        )
    )
    key_rec = krs.scalar_one_or_none()
    if not key_rec or not hmac.compare_digest(key_rec.key_hash, key_hash):
        out = (None, None)
        request.state._api_key_identity_result = out
        return out

    key_rec.last_used_at = datetime.utcnow()
    if key_rec.user_id is not None:
        urs = await db.execute(select(User).where(User.id == key_rec.user_id))
        user = urs.scalar_one_or_none()
        await db.commit()
        out = (user, None)
        request.state._api_key_identity_result = out
        return out

    if key_rec.anon_id:
        await db.commit()
        out = (None, key_rec.anon_id)
        request.state._api_key_identity_result = out
        return out

    await db.commit()
    out = (None, None)
    request.state._api_key_identity_result = out
    return out


def _effective_anon_id(request: Request) -> Optional[str]:
    """Cookie anon session and/or API key bound to anon (Bearer without browser cookie)."""
    return getattr(request.state, "api_key_anon_id", None) or request.cookies.get(ANON_COOKIE)


import astra_owner_access as _astra_owner_access


async def get_current_user(
    request: Request,
    db: AsyncSession = Depends(get_db)
) -> Optional[User]:
    """Session cookie user, or user resolved from API key; anon API keys set request.state.api_key_anon_id."""
    request.state.api_key_anon_id = None
    request.state.auth_via_api_key = False
    # Astra acts as the owner's admin account (user id 2) with a one-call HMAC token from the local root broker;
    # local connections only, never through nginx (astra_owner_access.py). A bad token is 401, never a fallback.
    owner_via_astra = await _astra_owner_access.resolve_owner(request, db, User, is_admin_email)
    if owner_via_astra is not None:
        return owner_via_astra
    session_token = request.cookies.get(SESSION_COOKIE)
    if session_token:
        user = await get_user_by_session(db, session_token)
        if user:
            return user

    user, anon_id = await resolve_api_key_identity(request, db)
    request.state.api_key_anon_id = anon_id
    request.state.auth_via_api_key = bool(user is not None or anon_id is not None)
    return user


app.include_router(build_model_sale_router(get_current_user))
from oneclick_auth_bridge import install as install_oneclick_bridge
install_oneclick_bridge(app, get_current_user)
# «My models» (owner 2026-10-17): the owner's gallery with per-card privacy and deletion (my_tasks_routes.py).
import my_tasks_routes as _my_tasks_routes
_my_tasks_routes.install(
    app, get_current_user=get_current_user, get_db=get_db,
    static_html_response=lambda name: _static_html_response(name),
    thumb_url_for=lambda tid: thumb_url_for(tid),
    delete_artifacts=lambda task: _delete_task_artifacts(task),
    delete_record=lambda db, tid: _delete_task_record_and_related(db, tid),
    is_admin_email=is_admin_email, user_model=User, task_model=Task)



if ANIMATION_FITTING_ENABLED:
    from idle_ltx_routes import register_idle_ltx_routes

    register_idle_ltx_routes(
        app,
        limiter,
        get_db=get_db,
        get_current_user=get_current_user,
        get_task_by_id=get_task_by_id,
        app_url=APP_URL,
    )
else:
    @app.api_route(
        "/api/task/{task_id}/idle-ltx/{path:path}",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
    )
    async def api_disabled_idle_ltx(task_id: str, path: str):
        _require_feature_enabled(False, "Animation fitting")


async def get_anon_session(
    request: Request,
    response: Response,
    db: AsyncSession = Depends(get_db)
) -> AnonSession:
    """Browser cookie session, or anon id from API key (same identity as task owner for Bearer agents)."""
    _user_k, anon_from_key = await resolve_api_key_identity(request, db)
    if anon_from_key:
        return await get_or_create_anon_session(db, anon_from_key)

    anon_id = request.cookies.get(ANON_COOKIE)

    if not anon_id:
        anon_id = str(uuid.uuid4())
        response.set_cookie(
            ANON_COOKIE,
            anon_id,
            max_age=365 * 24 * 60 * 60,  # 1 year
            httponly=True,
            samesite="lax",
        )

    return await get_or_create_anon_session(db, anon_id)


async def get_avatar_owner(
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    from ai_avatars import AvatarOwner
    if user:
        return AvatarOwner(owner_type="user", owner_id=str(user.id))
    anon = await get_anon_session(request, response, db)
    return AvatarOwner(owner_type="anon", owner_id=anon.anon_id)


from ai_avatars import build_avatar_router
from ai_avatar_assets import build_avatar_asset_router
from ai_avatar_render import build_avatar_render_router
from ai_avatar_video import build_avatar_video_router
from ai_avatar_build import build_avatar_build_router
from ai_video_reference import router as ai_video_reference_router
from ai_graph_edits import router as ai_graph_edits_router
from ai_pipelines_api import router as ai_pipelines_router

app.include_router(build_avatar_router(get_avatar_owner))
app.include_router(build_avatar_asset_router(get_avatar_owner))
app.include_router(build_avatar_render_router(get_avatar_owner))
app.include_router(build_avatar_video_router(get_avatar_owner))
app.include_router(build_avatar_build_router(get_avatar_owner))
from ai_avatar_ready import build_avatar_ready_router
app.include_router(build_avatar_ready_router(get_avatar_owner))
app.include_router(ai_video_reference_router)
app.include_router(ai_graph_edits_router)
app.include_router(ai_pipelines_router)


async def require_admin(
    user: Optional[User] = Depends(get_current_user)
) -> User:
    """Require admin access"""
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    if not is_admin_email(user.email):
        raise HTTPException(status_code=403, detail="Admin access required")
    return user


async def require_login_user(
    user: Optional[User] = Depends(get_current_user),
) -> User:
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    return user


from ai_queue_admin import build_queue_admin_router

app.include_router(build_queue_admin_router(require_admin))

from ai_lora_manager import build_lora_admin_router, router as ai_lora_router

app.include_router(ai_lora_router)
app.include_router(build_lora_admin_router(require_admin))

from ai_character_swap import build_character_swap_router

# Subgraph · Character swap (2026-10-02): admins and scripts on this server start jobs.
app.include_router(build_character_swap_router(get_current_user, is_admin_email))

from ai_civitai_post import build_civitai_post_router

app.include_router(build_civitai_post_router(require_admin))
# /queue - the phone's gallery of finished renders (owner 2026-09-30).
from ai_queue_page import router as queue_page_router

app.include_router(queue_page_router)
# /system_prompts - the live prompt library (owner 2026-09-30).
from ai_prompts_page import build_prompts_router

app.include_router(build_prompts_router(require_admin))
# Join texts - many small text nodes into one prompt, no model (owner 2026-09-30).
from ai_text_join import router as text_join_router

app.include_router(text_join_router)
from ai_fleet_models import build_admin_router as build_fleet_models_admin_router, router as ai_fleet_models_router
app.include_router(ai_fleet_models_router)
app.include_router(build_fleet_models_admin_router(require_admin))


ROADMAP_CHOICE_KEYS: Tuple[str, ...] = (
    "face_rig_animation",
    "animals_rig_animation",
    "avatar_speech_lipsync",
)


def _validate_viewer_settings_payload(body_bytes: bytes) -> dict:
    # Basic safety: limit payload size so we can't be spammed with huge JSON
    max_bytes = 256 * 1024
    if len(body_bytes) > max_bytes:
        raise HTTPException(status_code=413, detail="Viewer settings payload too large")
    try:
        data = json.loads(body_bytes.decode("utf-8") if isinstance(body_bytes, (bytes, bytearray)) else body_bytes)
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON")
    if not isinstance(data, dict):
        raise HTTPException(status_code=400, detail="Viewer settings must be a JSON object")
    return data


def _validate_viewer_camera_vector(value: Any, field_name: str) -> Dict[str, float]:
    if not isinstance(value, dict):
        raise HTTPException(status_code=400, detail=f"camera.{field_name} must be an object")
    out: Dict[str, float] = {}
    for axis in ("x", "y", "z"):
        try:
            n = float(value[axis])
        except Exception:
            raise HTTPException(status_code=400, detail=f"camera.{field_name}.{axis} must be a number")
        if not math.isfinite(n) or abs(n) > 1_000_000:
            raise HTTPException(status_code=400, detail=f"camera.{field_name}.{axis} is out of range")
        out[axis] = n
    return out


def _validate_viewer_default_camera_payload(body_bytes: bytes, *, saved_by: str) -> Dict[str, Any]:
    data = _validate_viewer_settings_payload(body_bytes)
    source = data.get("camera") if isinstance(data.get("camera"), dict) else data
    if not isinstance(source, dict):
        raise HTTPException(status_code=400, detail="camera payload must be an object")

    try:
        fov = float(source["fov"])
    except Exception:
        raise HTTPException(status_code=400, detail="camera.fov must be a number")
    if not math.isfinite(fov) or fov < 1 or fov > 120:
        raise HTTPException(status_code=400, detail="camera.fov is out of range")

    camera_settings: Dict[str, Any] = {
        "position": _validate_viewer_camera_vector(source.get("position"), "position"),
        "target": _validate_viewer_camera_vector(source.get("target"), "target"),
        "fov": fov,
        "global_camera_preset": True,
        "bounds_policy": "ignore",
        "saved_at": datetime.now(timezone.utc).isoformat(),
        "saved_by": saved_by,
    }
    if isinstance(source.get("up"), dict):
        camera_settings["up"] = _validate_viewer_camera_vector(source.get("up"), "up")
    return camera_settings


def _read_global_viewer_camera_preset() -> Optional[Dict[str, Any]]:
    data = _read_json_file(VIEWER_DEFAULT_SETTINGS_PATH)
    camera_settings = data.get("camera") if isinstance(data, dict) else None
    if not isinstance(camera_settings, dict):
        return None
    bounds_policy = str(camera_settings.get("bounds_policy") or "").strip().lower()
    if camera_settings.get("global_camera_preset") is True or bounds_policy == "ignore":
        return camera_settings
    return None


def _is_task_owner_or_admin(*, task, user: Optional[User], anon_session: Optional[AnonSession]) -> bool:
    if user and is_admin_email(user.email):
        return True
    if user and task.owner_type == "user" and task.owner_id == user.email:
        return True
    if anon_session and task.owner_type == "anon" and task.owner_id == anon_session.anon_id:
        return True
    return False


def _can_download_task(*, task: Task, user: Optional[User], request: Request) -> bool:
    if user and is_admin_email(user.email):
        return True
    if user and task.owner_type == "user" and task.owner_id == user.email:
        return True
    anon_id = _effective_anon_id(request)
    if task.owner_type == "anon" and anon_id and task.owner_id == anon_id:
        return True
    # The same file uploaded again by someone else opens this task (upload_dedup): they hold the source, so the
    # files are theirs to download too. Changing the task stays with its owner (_is_task_owner_or_admin).
    import upload_dedup

    if user and upload_dedup.shared_with(task.id, "user", user.email):
        return True
    return bool(anon_id and upload_dedup.shared_with(task.id, "anon", anon_id))


def _require_task_download_access(*, task: Task, user: Optional[User], request: Request) -> None:
    if not user and not _effective_anon_id(request):
        raise HTTPException(status_code=401, detail="Authentication required")
    if not _can_download_task(task=task, user=user, request=request):
        raise HTTPException(status_code=403, detail="Only the task owner or administrator can download files")


def _normalize_worker_url(url: str) -> str:
    url = (url or "").strip()
    # Avoid duplicate records due to trailing slash differences.
    while url.endswith("/"):
        url = url[:-1]
    return url


def _validate_worker_url(url: str) -> str:
    url = _normalize_worker_url(url)
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise HTTPException(status_code=400, detail="Invalid worker url")
    return url


# =============================================================================
# Custom Animations Catalog / Pricing
# =============================================================================
TASK_UNLOCK_CREDITS = 10
ANIMATION_SINGLE_CREDITS = 1
ANIMATION_BUNDLE_CREDITS = TASK_UNLOCK_CREDITS
ANIMAL_ANIMATION_PACK_CREDITS = TASK_UNLOCK_CREDITS
DOWNLOAD_ALL_FILES_CREDITS = TASK_UNLOCK_CREDITS
ANIMAL_RIG_DOWNLOAD_CREDITS = TASK_UNLOCK_CREDITS
PURCHASE_CHECKOUT_INTENT_MAX_AGE = timedelta(hours=72)
ANIMAL_VARIANT_TYPES = list(ANIMAL_RIG_TYPES)
ANIMAL_VARIANT_ORIENTATIONS = ("front", "back")


def _is_animal_download_task(task: Task) -> bool:
    return str(getattr(task, "input_type", "") or "").strip().lower() == "animal"


def _download_all_files_cost(task: Task) -> int:
    return ANIMAL_RIG_DOWNLOAD_CREDITS if _is_animal_download_task(task) else DOWNLOAD_ALL_FILES_CREDITS


def _clamp_text(value: Any, max_len: int, *, default: str = "") -> str:
    text_value = str(value or "").strip()
    return (text_value or default)[:max_len]


def _safe_checkout_task_id(value: Any) -> Optional[str]:
    task_id = _clamp_text(value, 64)
    if re.fullmatch(r"[A-Za-z0-9_-]{8,64}", task_id):
        return task_id
    return None


def _checkout_pack_price_label(product_key: str) -> str:
    key = _normalize_gumroad_product_key(product_key)
    if key in AUTORIG_SUBSCRIPTION_PRODUCT_KEYS:
        return f"{_format_usd_price(subscription_offer()['price_usd'])}/month"
    if key == AUTORIG_TASK_PACK_PRODUCT_KEY:                     # the task pack (owner 2026-10-16)
        return _format_usd_price(AUTORIG_TASK_PACK_PRICE_USD)
    for tier_key, _credits, usd in AUTORIG_CRYPTO_TIERS:
        if _normalize_gumroad_product_key(tier_key) == key:
            if float(usd).is_integer():
                return f"${int(usd)}"
            return f"${usd:.2f}".rstrip("0").rstrip(".")
    return "unknown"


def _checkout_pack_label(product_key: str) -> str:
    if _normalize_gumroad_product_key(product_key) == AUTORIG_TASK_PACK_PRODUCT_KEY:
        return f"{AUTORIG_TASK_PACK_TASKS} task unlocks"
    credits = int(GUMROAD_PRODUCT_CREDITS.get(_normalize_gumroad_product_key(product_key), 0) or 0)
    return f"{credits} credits" if credits > 0 else "credits"


def _format_usd_price(value: int | float) -> str:
    amount = float(value)
    if amount.is_integer():
        return f"${int(amount)}"
    return f"${amount:.2f}".rstrip("0").rstrip(".")


def _plugin_variant_items() -> List[Tuple[str, int]]:
    return [
        (key, int(price))
        for key, price in BLENDER_PLUGIN_AB_VARIANTS.items()
        if _normalize_gumroad_product_key(key) and int(price) > 0
    ]


def _select_blender_plugin_variant(user: Optional[User]) -> Tuple[str, int]:
    variants = _plugin_variant_items()
    if not variants:
        return ("blender-plugin", 100)
    if user and getattr(user, "id", None):
        index = max(0, int(user.id) - 1) % len(variants)
    else:
        email = (getattr(user, "email", "") or "").strip().lower()
        digest = hashlib.sha256(email.encode("utf-8")).hexdigest() if email else "0"
        index = int(digest[:8], 16) % len(variants)
    return variants[index]


def _is_blender_plugin_product(product_key: str, product_name: Optional[str] = None) -> bool:
    key = _normalize_gumroad_product_key(product_key)
    if key in {_normalize_gumroad_product_key(k) for k in BLENDER_PLUGIN_AB_VARIANTS}:
        return True
    name = (product_name or "").strip().lower()
    return "blender" in name and "plugin" in name and "auto" in name and "rig" in name


def _blender_plugin_price_label(product_key: str, price_cents: int = 0) -> str:
    key = _normalize_gumroad_product_key(product_key)
    if key in BLENDER_PLUGIN_AB_VARIANTS:
        return _format_usd_price(int(BLENDER_PLUGIN_AB_VARIANTS[key]))
    if price_cents > 0:
        return _format_usd_price(price_cents / 100.0)
    return "unknown"


def _gumroad_checkout_url(product_key: str, user_email: str) -> str:
    key = _normalize_gumroad_product_key(product_key)
    base = f"https://u3d.gumroad.com/l/{quote(key)}"
    offer = subscription_offer() if key in AUTORIG_SUBSCRIPTION_PRODUCT_KEYS else None
    if offer and offer["active"]:                  # the launch discount code (owner 2026-10-16): /l/<product>/<code>
        base += f"/{quote(offer['code'])}"
    # wanted=true: straight to the Gumroad checkout, one click less (owner 2026-11-30)
    return f"{base}?{urlencode({'wanted': 'true', 'userid': user_email})}"


def _task_animal_type_from_settings(task: Task) -> Optional[str]:
    """Return the selected/detected animal slug stored in viewer_settings."""
    try:
        settings = json.loads(task.viewer_settings or "{}")
    except Exception:
        settings = {}
    detection = settings.get("rig_v2_animal_detection") if isinstance(settings, dict) else None
    if not isinstance(detection, dict):
        return None
    for key in (
        "animal_type",
        "animal_type_string",
        "selected_type_string",
        "candidate_animal_type_string",
        "selected_animal_type",
        "selected_animal_type_string",
    ):
        value = str(detection.get(key) or "").strip().lower()
        if value in ANIMAL_VARIANT_TYPES:
            return value
    first_result = detection.get("first_result")
    if isinstance(first_result, dict):
        for key in ("animal_type", "animal_type_string"):
            value = str(first_result.get(key) or "").strip().lower()
            if value in ANIMAL_VARIANT_TYPES:
                return value
    return None

ANIMATIONS_DIR = Path(__file__).resolve().parent.parent / "static" / "all_animations"
ANIMATIONS_MANIFEST_PATH = ANIMATIONS_DIR / "manifest.json"
GUID_PREFIX_RE = re.compile(
    r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}_',
    re.IGNORECASE
)
GUID_ANY_RE = re.compile(
    r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}',
    re.IGNORECASE
)

_ANIM_CATALOG_CACHE: Dict[str, Any] = {
    "mtime_ns": None,
    "data": None,
}


def _normalize_animation_key(value: str) -> str:
    value = (value or "").strip().lower()
    value = re.sub(r'[^a-z0-9]+', '_', value)
    value = re.sub(r'_+', '_', value).strip('_')
    return value


def _strip_guid_prefix(filename: str) -> str:
    return GUID_PREFIX_RE.sub('', filename or '')


def _extract_guid_from_text(text: str) -> Optional[str]:
    if not text:
        return None
    m = GUID_ANY_RE.search(text)
    return m.group(0) if m else None


def _infer_worker_root_and_guid(task) -> tuple[Optional[str], Optional[str]]:
    """
    Infer worker root (http://host:port/converter/glb) and GUID for a task.
    Uses task.worker_api/task.guid first, then falls back to progress_page and URLs.
    """
    worker_root: Optional[str] = None
    guid: Optional[str] = (task.guid or "").strip() or None

    worker_api = (task.worker_api or "").strip()
    if worker_api:
        if "/api-converter-glb" in worker_api:
            worker_root = worker_api.split("/api-converter-glb", 1)[0].rstrip("/") + "/converter/glb"
        elif "/converter/glb" in worker_api:
            worker_root = worker_api.split("/converter/glb", 1)[0].rstrip("/") + "/converter/glb"
        else:
            parsed = urlparse(worker_api)
            if parsed.scheme and parsed.netloc:
                worker_root = f"{parsed.scheme}://{parsed.netloc}/converter/glb"
        if not guid:
            guid = _extract_guid_from_text(worker_api)

    progress_page = (task.progress_page or "").strip()
    if progress_page:
        m = re.search(r'^(https?://[^/]+)/converter/glb/([0-9a-fA-F\-]{36})/', progress_page)
        if not m:
            m = re.search(
                r'^(https?://[^/]+)/converter/glb/([0-9a-fA-F\-]{36})\.zip',
                progress_page,
            )
        if m:
            if not worker_root:
                worker_root = f"{m.group(1)}/converter/glb"
            if not guid:
                guid = m.group(2)
        if not guid:
            guid = _extract_guid_from_text(progress_page)

    if not worker_root or not guid:
        for u in list(task.output_urls or []) + list(task.ready_urls or []):
            if not isinstance(u, str):
                continue
            url = u.strip()
            if not url:
                continue
            m = re.search(r'^(https?://[^/]+)/converter/glb/([0-9a-fA-F\-]{36})/', url)
            if not m:
                m = re.search(
                    r'^(https?://[^/]+)/converter/glb/([0-9a-fA-F\-]{36})\.zip',
                    url,
                )
            if m:
                if not worker_root:
                    worker_root = f"{m.group(1)}/converter/glb"
                if not guid:
                    guid = m.group(2)
                if worker_root and guid:
                    break
            if not guid:
                guid = _extract_guid_from_text(url)

    return worker_root, guid


def _derive_legacy_animations_glb_url(task) -> Optional[str]:
    """Build the exact legacy animation GLB URL from trusted task assignment."""
    worker_api = str(getattr(task, "worker_api", None) or "").strip()
    raw_guid = str(getattr(task, "guid", None) or "").strip()
    if not worker_api or not raw_guid:
        return None
    try:
        guid = str(uuid.UUID(raw_guid))
    except (ValueError, TypeError, AttributeError):
        return None

    from workers import get_worker_base_url

    worker_base = str(get_worker_base_url(worker_api) or "").strip()
    try:
        parsed = urlsplit(worker_base)
    except ValueError:
        return None
    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or parsed.username
        or parsed.password
    ):
        return None
    origin = f"{parsed.scheme}://{parsed.netloc}"
    candidate = f"{origin}/converter/glb/{guid}/{guid}_all_animations.glb"
    return canonical_worker_artifact_url(candidate)


def _task_urls_indicate_animation_bundle(combined_urls: List[str]) -> bool:
    """
    True if task output/ready URLs include a combined animations deliverable (GLB or FBX pack).
    Used to allow synthetic per-animation FBX URLs when the worker model-files API is empty.
    Previously only _all_animations_unity.fbx was detected; many pipelines only expose *_all_animations.glb.
    """
    for u in combined_urls:
        if not u or not isinstance(u, str):
            continue
        ul = u.lower()
        if "_all_animations" not in ul:
            continue
        if ".glb" in ul or ul.endswith(".glb"):
            return True
        if ".fbx" in ul or ul.endswith(".fbx"):
            return True
    return False


def _task_urls_suggest_100k_animation_layout(combined_urls: List[str]) -> bool:
    """True if any task URL points at the common .../{guid}_100k/... layout for FBX outputs."""
    for u in combined_urls:
        if not u or not isinstance(u, str):
            continue
        if "_100k" in u.lower():
            return True
    return False


def _resolve_all_animations_fbx_url(task) -> tuple[Optional[str], Optional[str]]:
    """
    Return the package-level FBX animation file for a task.
    Prefer real ready_urls, then synthesize the standard worker path used by current workers.
    """
    ready_urls = task.ready_urls or []

    animations_url = _find_file_in_ready_urls(ready_urls, "_all_animations_unity.fbx")
    if animations_url:
        return animations_url, unquote(animations_url.split("/")[-1]) or f"{task.id}_all_animations.fbx"

    animations_url = _find_file_in_ready_urls(ready_urls, "_all_animations.fbx")
    if animations_url:
        return animations_url, unquote(animations_url.split("/")[-1]) or f"{task.id}_all_animations.fbx"

    if not task.guid or not task.worker_api:
        return None, None

    from workers import get_worker_base_url
    worker_base = get_worker_base_url(task.worker_api)
    filename = f"{task.guid}_all_animations_unity.fbx"
    return (
        f"{worker_base}/converter/glb/{task.guid}/{task.guid}_100k/{filename}",
        filename,
    )


async def _worker_file_available(url: str) -> bool:
    """Lightweight existence probe for worker-hosted files."""
    if not url:
        return False
    try:
        async with worker_http_client(follow_redirects=True) as client:
            resp = await client.head(url, timeout=15.0)
            if resp.status_code == 200:
                return True
            if resp.status_code in (404, 410):
                return False
            resp = await client.get(url, headers={"Range": "bytes=0-0"}, timeout=20.0)
            return resp.status_code in (200, 206)
    except Exception:
        return False


_RANGED_FILE_CACHE_LOCKS: Dict[str, asyncio.Lock] = {}


async def _cache_worker_file_by_ranges(
    url: str,
    cache_path: Path,
    *,
    chunk_size: int = 4 * 1024 * 1024,
    max_bytes: int = 512 * 1024 * 1024,
) -> Path:
    """Cache a worker file whose gateway only supports bounded Range requests."""
    lock = _RANGED_FILE_CACHE_LOCKS.setdefault(str(cache_path), asyncio.Lock())
    async with lock:
        if cache_path.exists() and cache_path.stat().st_size > 0:
            return cache_path

        cache_path.parent.mkdir(parents=True, exist_ok=True)
        temp_path = cache_path.with_name(f"{cache_path.name}.{uuid.uuid4().hex}.tmp")
        try:
            timeout = httpx.Timeout(connect=30.0, read=120.0, write=30.0, pool=30.0)
            async with worker_http_client(follow_redirects=True, timeout=timeout) as client:
                probe = None
                for attempt in range(4):
                    probe = await client.get(url, headers={"Range": "bytes=0-0"})
                    if probe.status_code in (200, 206):
                        break
                    if attempt < 3:
                        await asyncio.sleep(0.5 * (attempt + 1))
                assert probe is not None
                if probe.status_code == 200:
                    if not probe.content or len(probe.content) > max_bytes:
                        raise HTTPException(status_code=502, detail="Animation source returned an invalid file size")
                    temp_path.write_bytes(probe.content)
                elif probe.status_code == 206:
                    match = re.fullmatch(
                        r"bytes\s+0-0/(\d+)",
                        str(probe.headers.get("content-range") or ""),
                        re.IGNORECASE,
                    )
                    if not match or len(probe.content) != 1:
                        raise HTTPException(status_code=502, detail="Animation source returned an invalid range probe")
                    total_size = int(match.group(1))
                    if total_size <= 0 or total_size > max_bytes:
                        raise HTTPException(status_code=502, detail="Animation source returned an invalid file size")

                    with temp_path.open("wb") as output:
                        output.write(probe.content)
                        start = 1
                        while start < total_size:
                            end = min(total_size - 1, start + chunk_size - 1)
                            expected_range = f"bytes {start}-{end}/{total_size}"
                            response = None
                            for attempt in range(4):
                                candidate = await client.get(url, headers={"Range": f"bytes={start}-{end}"})
                                actual_range = str(candidate.headers.get("content-range") or "").lower()
                                if (
                                    candidate.status_code == 206
                                    and actual_range == expected_range
                                    and len(candidate.content) == end - start + 1
                                ):
                                    response = candidate
                                    break
                                if attempt < 3:
                                    await asyncio.sleep(0.5 * (attempt + 1))
                            if response is None:
                                raise HTTPException(status_code=502, detail="Animation source returned an incomplete range")
                            output.write(response.content)
                            start = end + 1
                else:
                    raise HTTPException(status_code=502, detail=f"Animation source returned HTTP {probe.status_code}")

            temp_path.replace(cache_path)
            return cache_path
        except HTTPException:
            temp_path.unlink(missing_ok=True)
            raise
        except Exception as exc:
            temp_path.unlink(missing_ok=True)
            raise HTTPException(status_code=502, detail=f"Animation source unavailable: {exc}") from exc


async def _download_worker_file_bytes(url: str, label: str, *, max_bytes: int = 80 * 1024 * 1024) -> bytes:
    """Download a worker file into memory for small on-demand bundles."""
    try:
        async with worker_http_client(follow_redirects=True) as client:
            resp = await client.get(url, timeout=120.0)
            if resp.status_code != 200:
                raise HTTPException(status_code=404, detail=f"{label} is unavailable")
            data = resp.content
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"{label} source unavailable: {e}")
    if len(data) > max_bytes:
        raise HTTPException(status_code=413, detail=f"{label} is too large for this bundle")
    return data


def _upsert_animation_file_map(result: Dict[str, dict], key: str, rec: dict) -> None:
    """
    Merge records with priority:
    1) ready real files
    2) non-ready real files
    3) synthetic files
    """
    existing = result.get(key)
    if not existing:
        result[key] = rec
        return

    existing_score = (2 if not existing.get("synthetic") else 0) + (1 if existing.get("ready") else 0)
    rec_score = (2 if not rec.get("synthetic") else 0) + (1 if rec.get("ready") else 0)
    if rec_score > existing_score:
        result[key] = rec


def _add_animation_file_url_to_map(
    *,
    result: Dict[str, dict],
    file_url: str,
    ready: bool,
    index: Optional[int] = None,
    synthetic: bool = False
) -> None:
    raw_name = unquote((file_url or "").split("/")[-1])
    if not raw_name.lower().endswith(".fbx"):
        return

    clean_name = _strip_guid_prefix(raw_name)
    stem = clean_name[:-4] if clean_name.lower().endswith(".fbx") else clean_name
    stem_l = stem.lower()
    # Exclude package-level animation files; keep only single animation files.
    if "_all_animations" in stem_l:
        return

    key = _normalize_animation_key(stem)
    if not key:
        return

    rec = {
        "url": file_url,
        "raw_filename": raw_name,
        "clean_filename": clean_name,
        "index": index,
        "ready": bool(ready),
        "synthetic": bool(synthetic),
    }
    _upsert_animation_file_map(result, key, rec)


async def _fetch_worker_animation_file_urls(worker_root: str, guid: str) -> List[str]:
    """
    Fetch worker file listing via /api-converter-glb/model-files/{guid}
    and return URLs for all .fbx files discovered.
    """
    if not worker_root or not guid:
        return []
    api_base = worker_root.replace("/converter/glb", "")
    files_url = f"{api_base}/api-converter-glb/model-files/{guid}"
    out: List[str] = []
    try:
        async with worker_http_client() as client:
            resp = await client.get(files_url, timeout=5.0)
        if resp.status_code != 200:
            return []
        data = resp.json()
        folders = data.get("folders", {})
        if not isinstance(folders, dict):
            return []
        for folder_data in folders.values():
            if not isinstance(folder_data, dict):
                continue
            for f in (folder_data.get("files") or []):
                if not isinstance(f, dict):
                    continue
                rel_path = str(f.get("rel_path") or "").strip()
                if not rel_path:
                    continue
                if not rel_path.lower().endswith(".fbx"):
                    continue
                # FreeStock forwards the path after one URL decode, so escaped
                # bytes must survive that hop. Other workers use normal quoting.
                encoded_path = quote(rel_path, safe="/")
                worker_host = (urlparse(worker_root).hostname or "").lower()
                if worker_host.endswith(".freestock.online"):
                    encoded_path = encoded_path.replace("%", "%25")
                out.append(f"{worker_root}/{guid}/{encoded_path}")
    except Exception:
        return []
    return out


def _load_animation_manifest() -> dict:
    """Load custom animation manifest from static/all_animations with lightweight cache."""
    try:
        if not ANIMATIONS_MANIFEST_PATH.exists():
            return {
                "version": 1,
                "types": [],
                "pricing": {
                    "single_animation_credits": TASK_UNLOCK_CREDITS,
                    "all_animations_credits": TASK_UNLOCK_CREDITS,
                    "task_unlock_credits": TASK_UNLOCK_CREDITS,
                    "purchase_scope": "task",
                    "download_format": "fbx",
                },
                "animations": [],
            }

        mtime_ns = ANIMATIONS_MANIFEST_PATH.stat().st_mtime_ns
        if _ANIM_CATALOG_CACHE["data"] is not None and _ANIM_CATALOG_CACHE["mtime_ns"] == mtime_ns:
            return _ANIM_CATALOG_CACHE["data"]

        raw = ANIMATIONS_MANIFEST_PATH.read_text(encoding="utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("Manifest must be an object")

        data.setdefault("types", [])
        data.setdefault("animations", [])
        data.setdefault("pricing", {
            "single_animation_credits": TASK_UNLOCK_CREDITS,
            "all_animations_credits": TASK_UNLOCK_CREDITS,
            "task_unlock_credits": TASK_UNLOCK_CREDITS,
            "purchase_scope": "task",
            "download_format": "fbx",
        })

        _ANIM_CATALOG_CACHE["mtime_ns"] = mtime_ns
        _ANIM_CATALOG_CACHE["data"] = data
        return data
    except Exception as e:
        print(f"[Animations] Failed to load manifest: {e}")
        return {
            "version": 1,
            "types": [],
            "pricing": {
                "single_animation_credits": TASK_UNLOCK_CREDITS,
                "all_animations_credits": TASK_UNLOCK_CREDITS,
                "task_unlock_credits": TASK_UNLOCK_CREDITS,
                "purchase_scope": "task",
                "download_format": "fbx",
            },
            "animations": [],
        }


async def _build_task_animation_file_map(
    task,
    manifest_items: Optional[List[dict]] = None
) -> Dict[str, dict]:
    """
    Build map of normalized animation key -> worker file metadata for individual FBX animations.
    Sources:
    1) task.output_urls/task.ready_urls
    2) worker model-files API
    3) synthesized GUID-based URLs from manifest (fallback)
    """
    result: Dict[str, dict] = {}

    output_urls = [u.strip() for u in (task.output_urls or []) if isinstance(u, str)]
    ready_urls = [u.strip() for u in (task.ready_urls or []) if isinstance(u, str)]
    ready_url_set = set(ready_urls)
    output_url_set = set(output_urls)
    terminal = getattr(task, "status", None) == "done"

    # Use both output and ready URLs, preserving order and uniqueness.
    combined_urls: List[str] = []
    seen = set()
    for u in output_urls + ready_urls:
        if u and u not in seen:
            seen.add(u)
            combined_urls.append(u)

    for idx, file_url in enumerate(combined_urls):
        url_ready = file_url in ready_url_set or (terminal and file_url in output_url_set)
        _add_animation_file_url_to_map(
            result=result,
            file_url=file_url,
            ready=url_ready,
            index=idx,
            synthetic=False
        )

    worker_root, guid = _infer_worker_root_and_guid(task)
    worker_file_urls: List[str] = []
    if worker_root and guid:
        worker_file_urls = await _fetch_worker_animation_file_urls(worker_root, guid)
        for idx, file_url in enumerate(worker_file_urls):
            _add_animation_file_url_to_map(
                result=result,
                file_url=file_url,
                ready=True,
                index=None,
                synthetic=False
            )

    # Synthesize URLs by convention: /{guid}/{guid}_{animation_name}.fbx or under {guid}_100k/
    # Only enabled when task likely contains generated animation set.
    has_animation_bundle = _task_urls_indicate_animation_bundle(combined_urls)
    use_100k = _task_urls_suggest_100k_animation_layout(combined_urls)
    # Important: if worker model-files API returns concrete list, trust it and avoid
    # marking missing animations as available via synthetic guesses.
    can_synthesize = bool(worker_root and guid and manifest_items and has_animation_bundle and not worker_file_urls)
    if can_synthesize:
        for item in (manifest_items or []):
            if not isinstance(item, dict):
                continue
            if item.get("enabled", True) is False:
                continue
            anim_name = None
            src = item.get("source_file")
            if isinstance(src, str) and src.strip():
                anim_name = Path(src).stem
            if not anim_name:
                raw_name = str(item.get("name") or "").strip()
                anim_name = raw_name
            if not anim_name:
                continue

            key = _normalize_animation_key(str(item.get("id") or anim_name))
            if not key:
                continue
            file_name = f"{guid}_{anim_name}.fbx"
            if use_100k:
                file_url = f"{worker_root}/{guid}/{guid}_100k/{quote(file_name)}"
            else:
                file_url = f"{worker_root}/{guid}/{quote(file_name)}"
            _add_animation_file_url_to_map(
                result=result,
                file_url=file_url,
                ready=(task.status == "done"),
                index=None,
                synthetic=True
            )

    return result


def _resolve_animation_file(item: dict, file_map: Dict[str, dict]) -> Optional[dict]:
    """Resolve animation metadata item to the best matching task file."""
    candidates: List[str] = []

    for field in ("id", "name"):
        if isinstance(item.get(field), str):
            candidates.append(_normalize_animation_key(item[field]))

    aliases = item.get("aliases") or []
    if isinstance(aliases, list):
        for alias in aliases:
            if isinstance(alias, str):
                candidates.append(_normalize_animation_key(alias))

    src = item.get("source_file")
    if isinstance(src, str):
        src_stem = Path(src).stem
        candidates.append(_normalize_animation_key(src_stem))

    # Unique, keep order
    uniq = []
    for c in candidates:
        if c and c not in uniq:
            uniq.append(c)

    for c in uniq:
        if c in file_map:
            return file_map[c]

    # Fuzzy fallback (useful if worker adds prefixes/suffixes)
    for c in uniq:
        for k, v in file_map.items():
            if k == c or k.endswith(f"_{c}") or c.endswith(f"_{k}") or c in k:
                return v

    return None


def _resolve_worker_files_api_context(task) -> tuple[Optional[str], Optional[str]]:
    """
    Resolve context for worker files API:
    returns (api_base, guid), where api_base is like http://host:port
    """
    worker_root, guid = _infer_worker_root_and_guid(task)
    if not worker_root or not guid:
        return None, None
    api_base = worker_root.replace("/converter/glb", "")
    return api_base, guid


async def _fetch_worker_model_files(task: Task) -> Tuple[bool, List[Dict[str, Any]], Dict[str, Any], Optional[str]]:
    """Return flattened worker model-files entries for a task."""
    api_base, guid = _resolve_worker_files_api_context(task)
    if not api_base or not guid:
        return False, [], {}, None

    worker_root = f"{api_base}/converter/glb"
    files_url = f"{api_base}/api-converter-glb/model-files/{guid}"

    try:
        async with worker_http_client(timeout=6.0, follow_redirects=True) as client:
            resp = await client.get(files_url)
        if resp.status_code != 200:
            return False, [], {}, f"HTTP {resp.status_code}"
        data = resp.json() if resp.content else {}
    except Exception as e:
        return False, [], {}, str(e)

    all_files: List[Dict[str, Any]] = []
    for folder_name, folder_data in (data.get("folders") or {}).items():
        if not isinstance(folder_data, dict):
            continue
        for f in folder_data.get("files") or []:
            if not isinstance(f, dict):
                continue
            rel_path = str(f.get("rel_path") or "")
            name = str(f.get("name") or "")
            if not rel_path or not name:
                continue
            all_files.append({
                "name": name,
                "folder": folder_name,
                "type": f.get("type"),
                "size": f.get("size"),
                "rel_path": rel_path,
                "url": f"{worker_root}/{guid}/{rel_path}",
            })

    return True, all_files, data, None


async def _get_animation_purchase_state(db: AsyncSession, user: Optional[User], task_id: str) -> tuple[set, bool]:
    """Return (purchased_ids, purchased_all) for custom animations."""
    if not user:
        return set(), False

    purchased_ids = set()
    try:
        rows = await db.execute(
            select(TaskAnimationPurchase.animation_id).where(
                TaskAnimationPurchase.task_id == task_id,
                TaskAnimationPurchase.user_email == user.email
            )
        )
        purchased_ids = {r[0] for r in rows.all() if r and r[0]}
    except Exception:
        purchased_ids = set()

    purchased_all = False
    try:
        bundle = await db.execute(
            select(TaskAnimationBundlePurchase.id).where(
                TaskAnimationBundlePurchase.task_id == task_id,
                TaskAnimationBundlePurchase.user_email == user.email
            )
        )
        purchased_all = bundle.scalar_one_or_none() is not None
    except Exception:
        purchased_all = False

    # Backward compatibility: old "buy all files" purchase unlocks animation downloads too.
    if not purchased_all:
        legacy = await db.execute(
            select(TaskFilePurchase.id).where(
                TaskFilePurchase.task_id == task_id,
                TaskFilePurchase.user_email == user.email,
                TaskFilePurchase.file_index.is_(None)
            )
        )
        purchased_all = legacy.scalar_one_or_none() is not None

    return purchased_ids, purchased_all


async def _has_full_task_download_purchase(db: AsyncSession, user: Optional[User], task_id: str) -> bool:
    """True if user bought full-task download (TaskFilePurchase with file_index NULL)."""
    if not user:
        return False
    row = await db.execute(
        select(TaskFilePurchase.id).where(
            TaskFilePurchase.task_id == task_id,
            TaskFilePurchase.user_email == user.email,
            TaskFilePurchase.file_index.is_(None),
        ).limit(1)
    )
    return row.scalar_one_or_none() is not None


async def _ensure_full_task_unlock(
    db: AsyncSession,
    task: Task,
    buyer_user: User,
    *,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Create the single paid entitlement for a task, charging credits only once."""
    if not task or not buyer_user:
        return {"status": "invalid", "credits_spent": 0, "cost": 0}

    task_id = str(task.id)
    existing = await db.execute(
        select(TaskFilePurchase.id).where(
            TaskFilePurchase.task_id == task_id,
            TaskFilePurchase.user_email == buyer_user.email,
            TaskFilePurchase.file_index.is_(None),
        ).limit(1)
    )
    if existing.scalar_one_or_none() is not None:
        return {"status": "already_unlocked", "task_id": task_id, "credits_spent": 0, "cost": 0}

    cost = _download_all_files_cost(task)
    if int(buyer_user.balance_credits or 0) < cost:
        return {"status": "insufficient_credits", "task_id": task_id, "credits_spent": 0, "cost": cost}

    created_at = now or datetime.utcnow()
    insert_result = await db.execute(
        text(
            """
            INSERT INTO task_file_purchases
                (task_id, user_email, file_index, credits_spent, created_at)
            SELECT
                :task_id, :user_email, NULL, :credits_spent, :created_at
            WHERE NOT EXISTS (
                SELECT 1
                FROM task_file_purchases
                WHERE task_id = :task_id
                  AND user_email = :user_email
                  AND file_index IS NULL
            )
            """
        ),
        {
            "task_id": task_id,
            "user_email": buyer_user.email,
            "credits_spent": cost,
            "created_at": created_at,
        },
    )
    if insert_result.rowcount == 0:
        return {"status": "already_unlocked", "task_id": task_id, "credits_spent": 0, "cost": 0}

    buyer_user.balance_credits = int(buyer_user.balance_credits or 0) - cost
    await _credit_task_owner_for_sale(db, task, buyer_user, cost)
    await db.flush()
    return {"status": "unlocked", "task_id": task_id, "credits_spent": cost, "cost": cost}


def resolve_worker_full_bundle_zip_url(task: Task) -> Optional[str]:
    """
    Absolute URL to the worker-built full bundle: {worker_root}/{guid}.zip
    (worker_root is http://host/converter/glb — same inference as gallery / artifacts).
    """
    worker_root, inferred_guid = _infer_worker_root_and_guid(task)
    guid = ((getattr(task, "guid", None) or "") or "").strip() or inferred_guid
    if not worker_root or not guid:
        return None
    return f"{worker_root.rstrip('/')}/{guid}.zip"


async def _credit_task_owner_for_sale(db: AsyncSession, task, buyer_user: User, amount: int) -> None:
    """Credit task owner when a paid download/purchase happens."""
    if amount <= 0:
        return
    if task.owner_type != "user" or not task.owner_id:
        return
    owner_result = await db.execute(select(User).where(User.email == task.owner_id))
    task_owner = owner_result.scalar_one_or_none()
    if task_owner and task_owner.id != buyer_user.id:
        task_owner.balance_credits += amount


async def _try_auto_unlock_pending_checkout(
    db: AsyncSession,
    buyer_user: User,
    sale_id: str,
) -> Optional[Dict[str, Any]]:
    """Convert the newest recent task-paywall checkout intent into a full-task unlock."""
    if not buyer_user or not sale_id:
        return None

    email = _gumroad_clean_email(getattr(buyer_user, "email", None))
    if not email:
        return None

    cutoff = datetime.utcnow() - PURCHASE_CHECKOUT_INTENT_MAX_AGE
    result = await db.execute(
        select(PurchaseCheckoutIntent)
        .where(
            func.lower(PurchaseCheckoutIntent.user_email) == email.lower(),
            PurchaseCheckoutIntent.product_kind == "credits",
            PurchaseCheckoutIntent.task_id.is_not(None),
            PurchaseCheckoutIntent.used_at.is_(None),
            PurchaseCheckoutIntent.created_at >= cutoff,
        )
        .order_by(PurchaseCheckoutIntent.created_at.desc(), PurchaseCheckoutIntent.id.desc())
        .limit(5)
    )

    now = datetime.utcnow()
    for intent in result.scalars().all():
        task_id = _safe_checkout_task_id(intent.task_id)
        if not task_id:
            intent.auto_unlock_status = "invalid_task_id"
            continue

        task = await get_task_by_id(db, task_id)
        if not task:
            intent.auto_unlock_status = "task_not_found"
            continue

        unlock = await _ensure_full_task_unlock(db, task, buyer_user, now=now)
        status = unlock.get("status")
        if status == "already_unlocked":
            intent.used_at = now
            intent.gumroad_sale_id = sale_id
            intent.auto_unlock_status = "already_unlocked"
            await db.flush()
            print(
                f"[Checkout] Pending intent already unlocked task={task_id} sale={sale_id}",
                flush=True,
            )
            return {"status": "already_unlocked", "task_id": task_id, "credits_spent": 0}

        if status == "insufficient_credits":
            intent.auto_unlock_status = "insufficient_credits"
            await db.flush()
            print(
                f"[Checkout] Pending intent has insufficient credits task={task_id} "
                f"sale={sale_id} balance={buyer_user.balance_credits} cost={unlock.get('cost')}",
                flush=True,
            )
            continue

        intent.used_at = now
        intent.gumroad_sale_id = sale_id
        intent.auto_unlock_status = str(status or "unlocked")
        await db.flush()
        credits_spent = int(unlock.get("credits_spent") or 0)
        print(
            f"[Checkout] Auto-unlocked task={task_id} sale={sale_id} "
            f"user={buyer_user.email} credits_spent={credits_spent}",
            flush=True,
        )
        return {"status": status or "unlocked", "task_id": task_id, "credits_spent": credits_spent}

    return None


# =============================================================================
# Authentication Endpoints
# =============================================================================
async def _claim_anonymous_task_for_user(
    db: AsyncSession,
    task_id: Optional[str],
    anon_id: Optional[str],
    user_email: Optional[str],
) -> bool:
    """Transfer the task opened before Google OAuth to the signed-in user."""
    task_id = str(task_id or "").strip()
    anon_id = str(anon_id or "").strip()
    user_email = str(user_email or "").strip().lower()
    if not task_id or not anon_id or not user_email:
        return False

    result = await db.execute(
        update(Task)
        .where(
            Task.id == task_id,
            Task.owner_type == "anon",
            Task.owner_id == anon_id,
        )
        .values(owner_type="user", owner_id=user_email)
    )
    await db.commit()
    return bool(result.rowcount)


@app.get("/auth/login")
async def auth_login(request: Request, next: Optional[str] = None):
    """Redirect to Google OAuth"""
    state = str(uuid.uuid4())
    # site_mode (NSFW split, 2026-10-11): the adult domain signs in on its own callback.
    import site_mode as _site_mode
    _sm_redirect = _site_mode.oauth_redirect_uri(request, None)
    auth_url = _site_mode.google_auth_url(state, _sm_redirect) if _sm_redirect else get_google_auth_url(state)
    
    response = RedirectResponse(url=auth_url)
    if _sm_redirect:
        response.set_cookie(_site_mode.OAUTH_STATE_COOKIE, state, max_age=600, httponly=True, secure=True,
                            samesite="lax")
    # Save return URL in cookie (max 5 minutes) for redirect after OAuth
    if next and next.startswith("/"):  # Security: only allow relative URLs
        response.set_cookie("auth_next", next, max_age=300, httponly=True, samesite="lax")
    return response


@app.get("/auth/callback")
async def auth_callback(
    request: Request,
    response: Response,
    code: Optional[str] = None,
    error: Optional[str] = None,
    db: AsyncSession = Depends(get_db)
):
    """Google OAuth callback"""
    if error:
        return RedirectResponse(url=f"/?error={error}")
    
    if not code:
        return RedirectResponse(url="/?error=no_code")
    
    # Exchange code for tokens
    import site_mode as _site_mode  # site_mode (NSFW split, 2026-10-11)
    _sm_redirect = _site_mode.oauth_redirect_uri(request, None)
    if _sm_redirect and not _site_mode.oauth_state_ok(request):
        return RedirectResponse(url="/?error=state")
    tokens = await (_site_mode.exchange_code(code, _sm_redirect) if _sm_redirect
                    else exchange_code_for_tokens(code))
    if not tokens:
        return RedirectResponse(url="/?error=token_exchange_failed")
    
    # Get user info
    access_token = tokens.get("access_token")
    user_info = await get_google_user_info(access_token)
    if not user_info:
        return RedirectResponse(url="/?error=user_info_failed")
    
    email = user_info.get("email")
    if not email:
        return RedirectResponse(url="/?error=no_email")
    import site_bans as _site_bans  # owner 2026-12-04: banned accounts never get a session
    if _site_bans.is_banned_email(email):
        print(f"[site_bans] sign-in refused for a banned account")
        return RedirectResponse(url="/?error=access_denied")
    
    # Get anon session for credit transfer
    anon_id = request.cookies.get(ANON_COOKIE)
    anon_session = None
    if anon_id:
        anon_session = await get_or_create_anon_session(db, anon_id)
    
    # Get or create user
    user = await get_or_create_user(
        db,
        email=email,
        name=user_info.get("name"),
        picture=user_info.get("picture"),
        anon_session=anon_session
    )

    next_url = request.cookies.get("auth_next", "/")
    if not next_url.startswith("/"):
        next_url = "/"
    next_task_id = dict(parse_qsl(urlparse(next_url).query)).get("id")
    await _claim_anonymous_task_for_user(db, next_task_id, anon_id, user.email)

    # Create session
    session_token = await create_session(db, user.id)
    
    # Set session cookie and redirect to original page
    redirect = RedirectResponse(url=next_url, status_code=302)
    redirect.set_cookie(
        SESSION_COOKIE,
        session_token,
        max_age=30*24*60*60,  # 30 days
        httponly=True,
        secure=True,
        samesite="lax"
    )
    # Clean up auth_next cookie
    redirect.delete_cookie("auth_next")
    
    return redirect


# Keep video uploads behind administrator authentication.
from youtube_api import build_youtube_upload_api_router
app.include_router(build_youtube_upload_api_router(require_admin, get_db))
@app.get("/api/admin/u3d-youtube/oauth/start")
async def admin_u3d_youtube_oauth_start(admin: User = Depends(require_admin)):
    from config import U3D_YOUTUBE_CLIENT_ID, U3D_YOUTUBE_OAUTH_REDIRECT_URI
    from youtube_upload import YOUTUBE_UPLOAD_SCOPE
    if not U3D_YOUTUBE_CLIENT_ID:
        raise HTTPException(status_code=503, detail="U3D YouTube OAuth client is not configured")
    state = secrets.token_urlsafe(32)
    query = urlencode({"client_id": U3D_YOUTUBE_CLIENT_ID, "redirect_uri": U3D_YOUTUBE_OAUTH_REDIRECT_URI, "response_type": "code", "scope": YOUTUBE_UPLOAD_SCOPE, "access_type": "offline", "prompt": "consent", "state": state})
    response = RedirectResponse(url=f"https://accounts.google.com/o/oauth2/auth?{query}")
    response.set_cookie("u3d_yt_oauth_state", state, max_age=600, httponly=True, secure=True, samesite="lax")
    return response


@app.get("/api/oauth/u3d-youtube/callback")
async def admin_u3d_youtube_oauth_callback(request: Request, code: Optional[str] = None, state: Optional[str] = None, error: Optional[str] = None, db: AsyncSession = Depends(get_db), user: Optional[User] = Depends(get_current_user)):
    if error:
        return RedirectResponse(url=f"/dev/youtube?u3d_youtube_error={quote(error)}")
    if not user or not is_admin_email(user.email):
        return RedirectResponse(url="/dev/youtube?u3d_youtube_error=not_admin")
    if not state or state != request.cookies.get("u3d_yt_oauth_state"):
        return RedirectResponse(url="/dev/youtube?u3d_youtube_error=state")
    if not code:
        return RedirectResponse(url="/dev/youtube?u3d_youtube_error=no_code")
    from config import U3D_YOUTUBE_CLIENT_ID, U3D_YOUTUBE_CLIENT_SECRET, U3D_YOUTUBE_OAUTH_REDIRECT_URI
    async with worker_http_client() as client:
        token_response = await client.post("https://oauth2.googleapis.com/token", data={"code": code, "client_id": U3D_YOUTUBE_CLIENT_ID, "client_secret": U3D_YOUTUBE_CLIENT_SECRET, "redirect_uri": U3D_YOUTUBE_OAUTH_REDIRECT_URI, "grant_type": "authorization_code"}, timeout=30.0)
    if token_response.status_code != 200:
        return RedirectResponse(url="/dev/youtube?u3d_youtube_error=token_exchange")
    refresh = token_response.json().get("refresh_token")
    if not refresh:
        return RedirectResponse(url="/dev/youtube?u3d_youtube_error=no_refresh_token")
    from database import U3dYoutubeCredentials
    row = await db.get(U3dYoutubeCredentials, 1)
    now = datetime.utcnow()
    if row:
        row.refresh_token, row.updated_at = refresh, now
    else:
        db.add(U3dYoutubeCredentials(id=1, refresh_token=refresh, updated_at=now))
    await db.commit()
    response = RedirectResponse(url="/dev/youtube?u3d_youtube_connected=1")
    response.delete_cookie("u3d_yt_oauth_state")
    return response

@app.get("/api/admin/youtube/oauth/start")
async def admin_youtube_oauth_start(
    request: Request,
    admin: User = Depends(require_admin),
):
    """Redirect to Google OAuth (youtube.upload scope) to connect the channel for auto-uploads."""
    from youtube_upload import build_youtube_authorize_url

    state = secrets.token_urlsafe(32)
    response = RedirectResponse(url=build_youtube_authorize_url(state))
    response.set_cookie(
        "yt_oauth_state",
        state,
        max_age=600,
        httponly=True,
        secure=True,
        samesite="lax",
    )
    return response


@app.get("/api/oauth/youtube/callback")
async def admin_youtube_oauth_callback(
    request: Request,
    code: Optional[str] = None,
    state: Optional[str] = None,
    error: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: Optional[User] = Depends(get_current_user),
):
    """OAuth callback: stores refresh token for YouTube uploads."""
    from youtube_upload import exchange_youtube_code_for_tokens, save_youtube_refresh_token

    if error:
        return RedirectResponse(url=f"/?youtube_error={quote(error)}")
    if not user or not is_admin_email(user.email):
        return RedirectResponse(url="/?youtube_error=not_admin")
    cookie_state = request.cookies.get("yt_oauth_state")
    if not state or not cookie_state or state != cookie_state:
        return RedirectResponse(url="/?youtube_error=state")
    if not code:
        return RedirectResponse(url="/?youtube_error=no_code")
    tokens = await exchange_youtube_code_for_tokens(code)
    if not tokens:
        return RedirectResponse(url="/?youtube_error=token_exchange")
    refresh = tokens.get("refresh_token")
    if not refresh:
        return RedirectResponse(url="/?youtube_error=no_refresh_token_reauthorize_with_prompt")
    # The Google Brand Account chooser selects the channel. The first upload
    # response reports channelId so the client can verify the destination.
    await save_youtube_refresh_token(db, refresh)
    response = RedirectResponse(url="/?youtube_connected=1")
    response.delete_cookie("yt_oauth_state")
    return response


@app.get("/api/admin/youtube/status")
async def admin_youtube_status(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Whether YouTube channel OAuth is stored."""
    row = await db.get(YoutubeCredentials, 1)
    connected = bool((row and row.refresh_token) or YOUTUBE_REFRESH_TOKEN)
    updated_at = row.updated_at.isoformat() + "Z" if row and row.updated_at else None
    return {"connected": connected, "updated_at": updated_at}


@app.post("/api/admin/youtube/upload-task/{task_id}")
async def admin_youtube_upload_task(
    task_id: str,
    admin: User = Depends(require_admin),
):
    """Queue a YouTube upload for this task (must be done, safe rating, video ready)."""
    from youtube_upload import run_youtube_upload_for_task

    asyncio.create_task(run_youtube_upload_for_task(task_id))
    return {"ok": True, "task_id": task_id, "message": "upload_scheduled"}


@app.get("/auth/logout")
async def auth_logout(
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    """Logout user"""
    session_token = request.cookies.get(SESSION_COOKIE)
    if session_token:
        await delete_session(db, session_token)
    
    response = RedirectResponse(url="/", status_code=302)
    response.delete_cookie(SESSION_COOKIE)
    return response


@app.get("/auth/me", response_model=AuthStatusResponse)
async def auth_me(
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get current auth status"""
    from user_language import subject_language_fields as _i18n_subject_language

    if user:
        _lang = await _i18n_subject_language(db, request, user=user)
        return AuthStatusResponse(
            authenticated=True,
            language=_lang["language"],
            language_code=_lang["language_code"],
            user=UserInfo(
                id=user.id,
                email=user.email,
                name=user.name,
                picture=user.picture,
                balance_credits=user.balance_credits,
                total_tasks=user.total_tasks,
                youtube_bonus_received=user.youtube_bonus_received,
                is_admin=user.is_admin,
                email_task_completed=user.email_task_completed,
            ),
            credits_remaining=user.balance_credits,
            login_required=False
        )
    
    # Anonymous user
    anon_session = await get_anon_session(request, response, db)
    remaining = get_remaining_credits_anon(anon_session)
    
    _lang = await _i18n_subject_language(db, request, anon=anon_session)
    return AuthStatusResponse(
        authenticated=False,
        language=_lang["language"],
        language_code=_lang["language_code"],
        anon=AnonInfo(
            anon_id=anon_session.anon_id,
            free_used=anon_session.free_used,
            free_remaining=remaining
        ),
        credits_remaining=remaining,
        login_required=False
    )


@app.patch("/api/user/notification-settings", response_model=UserInfo)
async def api_user_notification_settings(
    body: UserNotificationSettingsUpdate,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Update email notification preferences (signed-in users only)."""
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    user.email_task_completed = body.email_task_completed
    await db.commit()
    await db.refresh(user)
    return UserInfo(
        id=user.id,
        email=user.email,
        name=user.name,
        picture=user.picture,
        balance_credits=user.balance_credits,
        total_tasks=user.total_tasks,
        youtube_bonus_received=user.youtube_bonus_received,
        is_admin=user.is_admin,
        email_task_completed=user.email_task_completed,
    )


@app.get("/unsubscribe", response_class=HTMLResponse)
async def unsubscribe_email(
    token: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
):
    """One-click unsubscribe from task-ready emails (signed token)."""
    from unsubscribe_tokens import verify_unsubscribe_token

    if not token:
        raise HTTPException(status_code=400, detail="Missing token")
    email = verify_unsubscribe_token(token)
    if not email:
        raise HTTPException(status_code=400, detail="Invalid token")
    rs = await db.execute(select(User).where(User.email == email))
    row = rs.scalar_one_or_none()
    if not row:
        raise HTTPException(status_code=400, detail="Invalid token")
    row.email_task_completed = False
    await db.commit()
    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Unsubscribed — AutoRig.online</title>
  <link rel="stylesheet" href="/static/css/styles.css">
</head>
<body style="margin:0;padding:2rem;font-family:system-ui,sans-serif;background:var(--bg,#0a0a0f);color:var(--text,#f0f0f5);">
  <div style="max-width:520px;margin:0 auto;">
    <h1 style="font-size:1.35rem;margin-top:0;">You are unsubscribed</h1>
    <p style="color:var(--text-secondary,#a0a0b0);line-height:1.5;">
      You will no longer receive emails when your rigging tasks are ready.
      You can turn this back on anytime in your dashboard.
    </p>
    <p style="margin-top:1.5rem;">
      <a href="{APP_URL}/dashboard" style="color:#6366f1;">Notification settings</a>
      &nbsp;·&nbsp;
      <a href="{APP_URL}" style="color:#6366f1;">Home</a>
    </p>
    <p style="color:#606070;font-size:0.85rem;margin-top:2rem;">
      Отписка оформлена. Письма о готовности задач больше не будут отправляться.
    </p>
  </div>
</body>
</html>"""
    return HTMLResponse(content=html)


@app.post("/api/email/marketing-unsubscribe")
async def api_marketing_unsubscribe(
    token: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
):
    """RFC 8058 one-click unsubscribe for marketing emails."""
    from unsubscribe_tokens import verify_marketing_unsubscribe_token

    if not token:
        raise HTTPException(status_code=400, detail="Missing token")
    email = verify_marketing_unsubscribe_token(token)
    if not email:
        raise HTTPException(status_code=400, detail="Invalid token")

    rs = await db.execute(select(User).where(func.lower(User.email) == email.lower()))
    row = rs.scalar_one_or_none()
    if row and not row.email_marketing_unsubscribed_at:
        row.email_marketing_unsubscribed_at = datetime.utcnow()
        await db.commit()
    return Response(status_code=204)


@app.get("/unsubscribe/marketing", response_class=HTMLResponse)
async def marketing_unsubscribe_page(
    token: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
):
    """Visible unsubscribe page for marketing emails."""
    from unsubscribe_tokens import verify_marketing_unsubscribe_token

    if not token:
        raise HTTPException(status_code=400, detail="Missing token")
    email = verify_marketing_unsubscribe_token(token)
    if not email:
        raise HTTPException(status_code=400, detail="Invalid token")

    rs = await db.execute(select(User).where(func.lower(User.email) == email.lower()))
    row = rs.scalar_one_or_none()
    if row and not row.email_marketing_unsubscribed_at:
        row.email_marketing_unsubscribed_at = datetime.utcnow()
        await db.commit()

    safe_email = html.escape(email)
    html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Marketing emails unsubscribed - AutoRig.online</title>
  <link rel="stylesheet" href="/static/css/styles.css">
</head>
<body style="margin:0;padding:2rem;font-family:system-ui,sans-serif;background:var(--bg,#0a0a0f);color:var(--text,#f0f0f5);">
  <div style="max-width:560px;margin:0 auto;">
    <h1 style="font-size:1.35rem;margin-top:0;">You are unsubscribed</h1>
    <p style="color:var(--text-secondary,#a0a0b0);line-height:1.5;">
      Marketing emails for {safe_email} have been turned off. Task-ready notifications are unchanged.
    </p>
    <p style="margin-top:1.5rem;">
      <a href="{APP_URL}/dashboard" style="color:#6366f1;">Notification settings</a>
      &nbsp;-&nbsp;
      <a href="{APP_URL}" style="color:#6366f1;">Home</a>
    </p>
  </div>
</body>
</html>"""
    return HTMLResponse(content=html_content)


def _verify_resend_webhook_signature(payload: bytes, request: Request) -> None:
    """Verify Resend/Svix webhook signature using RESEND_WEBHOOK_SECRET."""
    if not RESEND_WEBHOOK_SECRET:
        raise HTTPException(status_code=503, detail="RESEND_WEBHOOK_SECRET is not configured")
    svix_id = request.headers.get("svix-id") or ""
    svix_timestamp = request.headers.get("svix-timestamp") or ""
    svix_signature = request.headers.get("svix-signature") or ""
    if not svix_id or not svix_timestamp or not svix_signature:
        raise HTTPException(status_code=400, detail="Missing webhook signature headers")
    secret = RESEND_WEBHOOK_SECRET
    if secret.startswith("whsec_"):
        secret = secret.split("_", 1)[1]
    try:
        key = base64.b64decode(secret)
    except Exception:
        key = RESEND_WEBHOOK_SECRET.encode("utf-8")
    signed_payload = f"{svix_id}.{svix_timestamp}.".encode("utf-8") + payload
    expected = base64.b64encode(hmac.new(key, signed_payload, hashlib.sha256).digest()).decode("ascii")
    candidates = []
    for part in svix_signature.split():
        if part.startswith("v1,"):
            candidates.append(part.split(",", 1)[1])
    if not any(hmac.compare_digest(expected, candidate) for candidate in candidates):
        raise HTTPException(status_code=400, detail="Invalid webhook signature")


def _event_email_hash(email: str) -> str:
    return hashlib.sha256((email or "").strip().lower().encode("utf-8")).hexdigest()


@app.post("/api/webhooks/resend")
async def api_resend_webhook(
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    """Persist Resend delivery events and suppress hard-bounced/complained users."""
    raw_body = await request.body()
    _verify_resend_webhook_signature(raw_body, request)
    try:
        event = json.loads(raw_body.decode("utf-8"))
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    svix_id = request.headers.get("svix-id") or None
    if svix_id:
        existing = await db.execute(select(EmailDeliveryEvent.id).where(EmailDeliveryEvent.svix_id == svix_id))
        if existing.scalar_one_or_none() is not None:
            return {"ok": True, "duplicate": True}

    event_type = str(event.get("type") or "unknown")[:64]
    data = event.get("data") if isinstance(event.get("data"), dict) else {}
    provider_message_id = data.get("email_id") or data.get("id")
    recipients = data.get("to") if isinstance(data.get("to"), list) else []
    recipient_email = str(recipients[0]).strip().lower() if recipients else ""
    bounce = data.get("bounce") if isinstance(data.get("bounce"), dict) else {}
    bounce_type = str(bounce.get("type") or "")[:32] or None
    bounce_subtype = str(bounce.get("subType") or bounce.get("subtype") or "")[:64] or None
    error_message = str(bounce.get("message") or data.get("error") or "")[:4000] or None

    send_row = None
    if provider_message_id:
        send_rs = await db.execute(
            select(EmailCampaignSend).where(EmailCampaignSend.provider_message_id == str(provider_message_id)).limit(1)
        )
        send_row = send_rs.scalar_one_or_none()

    user = None
    if recipient_email:
        user_rs = await db.execute(select(User).where(func.lower(func.trim(User.email)) == recipient_email).limit(1))
        user = user_rs.scalar_one_or_none()
    if user is None and send_row and send_row.user_id:
        user = await db.get(User, send_row.user_id)

    email_hash = send_row.email_hash if send_row else (_event_email_hash(recipient_email) if recipient_email else None)
    now = datetime.utcnow()
    db.add(
        EmailDeliveryEvent(
            svix_id=svix_id,
            provider_message_id=str(provider_message_id)[:128] if provider_message_id else None,
            campaign_key=send_row.campaign_key if send_row else None,
            user_id=user.id if user else (send_row.user_id if send_row else None),
            email_hash=email_hash,
            event_type=event_type,
            bounce_type=bounce_type,
            bounce_subtype=bounce_subtype,
            error_message=error_message,
            raw_event_json=json.dumps(event, ensure_ascii=False)[:12000],
            created_at=now,
        )
    )

    suppress = False
    reason = None
    if event_type == "email.complained":
        suppress = True
        reason = "complaint"
    elif event_type == "email.suppressed":
        suppress = True
        reason = f"suppressed:{bounce_subtype or bounce_type or 'unknown'}"
    elif event_type == "email.bounced":
        # Resend's email.bounced event is for permanent rejection; keep Transient/Undetermined as retryable.
        if not bounce_type or bounce_type.lower() == "permanent":
            suppress = True
            reason = f"permanent_bounce:{bounce_subtype or 'unknown'}"

    if user is not None:
        if event_type in {"email.bounced", "email.delivery_delayed", "email.suppressed", "email.failed"}:
            user.email_last_bounce_at = now
            user.email_last_bounce_type = bounce_type or event_type
        if event_type == "email.delivery_delayed" or (bounce_type and bounce_type.lower() in {"transient", "undetermined"}):
            user.email_transient_bounce_count = int(user.email_transient_bounce_count or 0) + 1
        if suppress and not user.email_invalid_at:
            user.email_invalid_at = now
            user.email_invalid_reason = reason or event_type
            user.email_invalid_source = "resend_webhook"
            user.email_task_completed = False
            if not user.email_marketing_unsubscribed_at:
                user.email_marketing_unsubscribed_at = now

    await db.commit()
    return {"ok": True, "event_type": event_type, "suppressed": bool(suppress and user is not None)}


def _campaign_click_destination(campaign_key: str, link_key: str) -> Optional[str]:
    from urllib.parse import urlencode

    base = (APP_URL or "https://autorig.online").rstrip("/")
    campaign = (campaign_key or "email-campaign")[:128]
    content = (link_key or "link")[:64]
    utm = urlencode(
        {
            "utm_source": "email",
            "utm_medium": "campaign",
            "utm_campaign": campaign,
            "utm_content": content,
        }
    )
    if link_key == "animal_rig":
        return f"{base}/animal-rig?{utm}"
    if link_key == "home":
        return f"{base}/?{utm}"
    if link_key == "youtube_short":
        return f"https://www.youtube.com/shorts/vEn7laZijOI?{utm}"
    # Downloads · V3 (2026-10-12): task links of the completion email and the backfill digest
    task_link = re.fullmatch(r"task:([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})", link_key or "")
    if task_link:
        medium = "backfill" if campaign.startswith("backfill") else "task_ready"
        task_utm = urlencode({"utm_source": "email", "utm_medium": medium, "utm_campaign": campaign})
        return f"{base}/task?id={task_link.group(1)}&{task_utm}"
    return None


@app.get("/email/click")
async def email_campaign_click(
    request: Request,
    token: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
):
    """Tracked redirect for signed marketing campaign links."""
    from unsubscribe_tokens import verify_campaign_click_token

    payload = verify_campaign_click_token(token or "")
    if not payload:
        raise HTTPException(status_code=400, detail="Invalid token")

    campaign_key = payload["campaign_key"]
    email = payload["email"]
    link_key = payload["link_key"]
    destination_url = _campaign_click_destination(campaign_key, link_key)
    if not destination_url:
        raise HTTPException(status_code=400, detail="Unknown link")

    rs = await db.execute(select(User).where(func.lower(User.email) == email.lower()))
    user = rs.scalar_one_or_none()
    email_hash = hashlib.sha256(email.encode("utf-8")).hexdigest()
    client_ip = request.client.host if request.client else ""
    ip_hash = (
        hmac.new(SECRET_KEY.encode("utf-8"), client_ip.encode("utf-8"), hashlib.sha256).hexdigest()
        if client_ip else None
    )
    user_agent = (request.headers.get("user-agent") or "")[:512] or None
    db.add(
        EmailCampaignClick(
            campaign_key=campaign_key,
            user_id=user.id if user else None,
            email_hash=email_hash,
            link_key=link_key,
            destination_url=destination_url,
            ip_hash=ip_hash,
            user_agent=user_agent,
            clicked_at=datetime.utcnow(),
        )
    )
    await db.commit()
    return RedirectResponse(url=destination_url, status_code=302)


# =============================================================================
# API Keys (User)
# =============================================================================
def _make_api_key() -> tuple[str, str, str]:
    """
    Returns (api_key_plain, prefix, sha256_hex_hash).
    api_key format: ar_<prefix>_<secret>
    """
    secret = secrets.token_urlsafe(32)
    prefix = secret[:8]
    api_key = f"ar_{prefix}_{secret}"
    key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
    return api_key, prefix, key_hash


@app.get("/api/user/api-keys", response_model=ApiKeyListResponse)
async def api_list_api_keys(
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    if user:
        rs = await db.execute(select(ApiKey).where(ApiKey.user_id == user.id).order_by(ApiKey.created_at.desc()))
    else:
        anon_id = request.cookies.get(ANON_COOKIE)
        if not anon_id:
            raise HTTPException(status_code=401, detail="Authentication required")
        rs = await db.execute(select(ApiKey).where(ApiKey.anon_id == anon_id).order_by(ApiKey.created_at.desc()))
    keys = rs.scalars().all()
    return ApiKeyListResponse(
        keys=[
            ApiKeyItem(
                id=k.id,
                key_prefix=k.key_prefix,
                created_at=k.created_at,
                revoked_at=k.revoked_at,
                last_used_at=k.last_used_at
            )
            for k in keys
        ]
    )


@app.post("/api/user/api-keys", response_model=ApiKeyCreateResponse)
async def api_create_api_key(
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    if user:
        rs = await db.execute(
            select(ApiKey).where(ApiKey.user_id == user.id, ApiKey.revoked_at.is_(None))
        )
    else:
        anon_id = request.cookies.get(ANON_COOKIE)
        if not anon_id:
            raise HTTPException(status_code=401, detail="Authentication required")
        rs = await db.execute(
            select(ApiKey).where(ApiKey.anon_id == anon_id, ApiKey.revoked_at.is_(None))
        )
    active = rs.scalars().all()
    now = datetime.utcnow()
    for k in active:
        k.revoked_at = now

    api_key, prefix, key_hash = _make_api_key()
    if user:
        rec = ApiKey(user_id=user.id, anon_id=None, key_prefix=prefix, key_hash=key_hash)
    else:
        rec = ApiKey(user_id=None, anon_id=anon_id, key_prefix=prefix, key_hash=key_hash)
    db.add(rec)
    await db.commit()
    await db.refresh(rec)

    return ApiKeyCreateResponse(
        api_key=api_key,
        key=ApiKeyItem(
            id=rec.id,
            key_prefix=rec.key_prefix,
            created_at=rec.created_at,
            revoked_at=rec.revoked_at,
            last_used_at=rec.last_used_at
        )
    )


@app.post("/api/user/api-keys/{key_id}/revoke", status_code=200)
async def api_revoke_api_key(
    key_id: int,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    if user:
        rs = await db.execute(select(ApiKey).where(ApiKey.id == key_id, ApiKey.user_id == user.id))
    else:
        anon_id = request.cookies.get(ANON_COOKIE)
        if not anon_id:
            raise HTTPException(status_code=401, detail="Authentication required")
        rs = await db.execute(select(ApiKey).where(ApiKey.id == key_id, ApiKey.anon_id == anon_id))
    rec = rs.scalar_one_or_none()
    if not rec:
        raise HTTPException(status_code=404, detail="API key not found")
    if rec.revoked_at is None:
        rec.revoked_at = datetime.utcnow()
        await db.commit()
    return {"ok": True, "key_id": key_id}


# =============================================================================
# AI agents (register without Google; Bearer API key)
# =============================================================================
def _skill_md_candidate_paths() -> List[Path]:
    """Primary: autorig-online/skill.md next to backend/; fallback: parent of repo root."""
    here = Path(__file__).resolve().parent
    return [here.parent / "skill.md", here.parent.parent / "skill.md", here.parent.parent.parent / "skill.md"]


@app.post("/api/agents/register", response_model=AgentRegisterResponse)
@limiter.limit(RATE_LIMIT_AGENT_REGISTER)
async def api_agents_register(
    request: Request,
    body: AgentRegisterRequest,
    db: AsyncSession = Depends(get_db),
):
    anon_id = str(uuid.uuid4())
    name = (body.name or "").strip() or None
    desc = (body.description or "").strip() or None
    sess = AnonSession(
        anon_id=anon_id,
        agent_name=name,
        agent_description=desc,
        registered_as_agent=True,
    )
    db.add(sess)
    api_key, prefix, key_hash = _make_api_key()
    db.add(ApiKey(user_id=None, anon_id=anon_id, key_prefix=prefix, key_hash=key_hash))
    await db.commit()
    return AgentRegisterResponse(api_key=api_key, agent_id=anon_id)


@app.get("/api/agents/me", response_model=AgentMeResponse)
async def api_agents_me(
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    if user:
        raise HTTPException(
            status_code=400,
            detail="Use GET /auth/me for Google accounts; this endpoint is for agent API keys only.",
        )
    anon_id = getattr(request.state, "api_key_anon_id", None)
    if not anon_id:
        raise HTTPException(
            status_code=401,
            detail="Authentication required (Bearer agent API key or X-Api-Key)",
        )
    rs = await db.execute(select(AnonSession).where(AnonSession.anon_id == anon_id))
    sess = rs.scalar_one_or_none()
    if not sess:
        raise HTTPException(status_code=404, detail="Agent session not found")
    remaining = get_remaining_credits_anon(sess)
    note = (
        "Credit balance and paid file purchases are tied to Google sign-in on the website. "
        "This agent id uses the anonymous free tier only (see free_remaining)."
    )
    return AgentMeResponse(
        agent_id=anon_id,
        name=sess.agent_name,
        description=sess.agent_description,
        registered_as_agent=bool(sess.registered_as_agent),
        free_used=int(sess.free_used or 0),
        free_remaining=remaining,
        account_note=note,
    )


# =============================================================================
# Buy-credits: donations (Gumroad) & roadmap votes
# =============================================================================
@app.get("/api/buy-credits/donation-stats", response_model=DonationStatsResponse)
async def api_buy_credits_donation_stats(db: AsyncSession = Depends(get_db)):
    """Sum successful AutoRig credit-pack sales (gumroad_purchases) in USD + optional baseline."""
    lowered = [k.lower() for k in AUTORIG_DONATION_PRODUCT_KEYS]
    row = (
        await db.execute(
            select(
                func.coalesce(func.sum(GumroadPurchase.price), 0),
                func.count(),
            ).where(
                GumroadPurchase.refunded.is_(False),
                GumroadPurchase.test.is_(False),
                func.lower(GumroadPurchase.product_permalink).in_(lowered),
            )
        )
    ).one()
    sum_cents = int(row[0] or 0)
    purchase_count = int(row[1] or 0)
    raised = DONATION_BASELINE_USD + (sum_cents / 100.0)
    return DonationStatsResponse(
        raised_usd=round(raised, 2),
        goal_usd=DONATION_GOAL_USD,
        currency="USD",
        purchase_count=purchase_count,
    )


@app.get("/buy-credits/checkout/{permalink}")
async def buy_credits_checkout(
    permalink: str,
    request: Request,
    source: Optional[str] = Query(None),
    task_id: Optional[str] = Query(None),
    required_credits: Optional[int] = Query(None),
    page_url: Optional[str] = Query(None),
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Server-owned checkout redirect so payment clicks do not depend on JS fetches."""
    product_key = _normalize_gumroad_product_key(permalink)
    if product_key not in AUTORIG_DONATION_PRODUCT_KEYS:
        raise HTTPException(status_code=404, detail="Unknown AutoRig credit product")

    if not user:
        next_path = request.url.path
        if request.url.query:
            next_path += f"?{request.url.query}"
        login_url = f"/auth/login?next={quote(next_path, safe='')}"
        return RedirectResponse(url=login_url, status_code=303)

    source_clean = _clamp_text(source, 80, default="buy_credits_checkout")
    task_id_clean = _safe_checkout_task_id(task_id)
    if required_credits is not None and required_credits <= 0:
        required_credits = None
    page_url_clean = _clamp_text(page_url or request.headers.get("referer") or str(request.url), 1024)
    package_label = (
        "AutoRig Unlimited Monthly" if product_key in AUTORIG_SUBSCRIPTION_PRODUCT_KEYS
        else _checkout_pack_label(product_key)
    )
    price_label = _checkout_pack_price_label(product_key)
    intent_id = None

    try:
        intent = PurchaseCheckoutIntent(
            user_email=user.email,
            product_permalink=product_key,
            product_kind="credits",
            source=source_clean,
            task_id=task_id_clean,
            required_credits=required_credits,
            page_url=page_url_clean,
            created_at=datetime.utcnow(),
        )
        db.add(intent)
        await db.flush()
        intent_id = intent.id
        await db.commit()
        print(
            f"[Checkout] Credit checkout intent id={intent_id} product={product_key} "
            f"source={source_clean} task_id={task_id_clean or '-'}",
            flush=True,
        )
    except Exception as e:
        await db.rollback()
        print(f"[Checkout] Failed to persist checkout intent product={product_key}: {e}", flush=True)

    try:
        from telegram_bot import broadcast_credits_purchase_click
        asyncio.create_task(
            broadcast_credits_purchase_click(
                package=package_label,
                price=price_label,
                user_email=user.email,
                anon_id=None,
                product_kind="credits",
                permalink=product_key,
                source=source_clean,
                page_url=page_url_clean,
            )
        )
    except Exception as e:
        print(f"[Checkout] Failed to schedule checkout notification id={intent_id}: {e}", flush=True)

    return RedirectResponse(url=_gumroad_checkout_url(product_key, user.email), status_code=303)


@app.get("/api/blender-plugin/offer")
async def blender_plugin_offer(
    user: Optional[User] = Depends(get_current_user),
):
    if not user:
        return {
            "product_kind": "plugin",
            "authenticated": False,
            "checkout_url": "/blender-plugin/checkout",
        }

    product_key, price_usd = _select_blender_plugin_variant(user)
    price_label = _format_usd_price(price_usd)
    return {
        "product_kind": "plugin",
        "authenticated": True,
        "permalink": product_key,
        "price_usd": price_usd,
        "price_label": price_label,
        "display_price": f"{price_label}+",
        "package": f"Blender Plugin ABCD {price_label}",
        "checkout_url": "/blender-plugin/checkout",
    }


@app.get("/blender-plugin/checkout")
async def blender_plugin_checkout(
    request: Request,
    source: Optional[str] = Query(None),
    page_url: Optional[str] = Query(None),
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Server-owned Blender plugin checkout with ABCD price assignment and click telemetry."""
    if not user:
        next_path = request.url.path
        if request.url.query:
            next_path += f"?{request.url.query}"
        login_url = f"/auth/login?next={quote(next_path, safe='')}"
        return RedirectResponse(url=login_url, status_code=303)

    product_key, price_usd = _select_blender_plugin_variant(user)
    price_label = _format_usd_price(price_usd)
    source_clean = _clamp_text(source, 80, default="blender_plugin_checkout")
    page_url_clean = _clamp_text(page_url or request.headers.get("referer") or str(request.url), 1024)
    package_label = f"Blender Plugin ABCD {price_label}"
    intent_id = None

    try:
        intent = PurchaseCheckoutIntent(
            user_email=user.email,
            product_permalink=product_key,
            product_kind="plugin",
            source=source_clean,
            task_id=None,
            required_credits=None,
            page_url=page_url_clean,
            created_at=datetime.utcnow(),
        )
        db.add(intent)
        await db.flush()
        intent_id = intent.id
        await db.commit()
        print(
            f"[Checkout] Plugin checkout intent id={intent_id} product={product_key} "
            f"price={price_label} source={source_clean}",
            flush=True,
        )
    except Exception as e:
        await db.rollback()
        print(f"[Checkout] Failed to persist plugin checkout intent product={product_key}: {e}", flush=True)

    try:
        from telegram_bot import broadcast_credits_purchase_click
        asyncio.create_task(
            broadcast_credits_purchase_click(
                package=package_label,
                price=price_label,
                user_email=user.email,
                anon_id=None,
                product_kind="plugin",
                permalink=product_key,
                source=source_clean,
                page_url=page_url_clean,
            )
        )
    except Exception as e:
        print(f"[Checkout] Failed to schedule plugin checkout notification id={intent_id}: {e}", flush=True)

    return RedirectResponse(url=_gumroad_checkout_url(product_key, user.email), status_code=303)


def _build_crypto_buy_config_response() -> CryptoBuyConfigResponse:
    disc = CRYPTO_DISCOUNT_FRACTION
    rate = CRYPTO_BTC_USD_RATE
    if rate <= 0:
        rate = 95000.0
    tiers_out: List[CryptoTierItem] = []
    for key, credits, usd_std in AUTORIG_CRYPTO_TIERS:
        usd_disc = round(usd_std * (1.0 - disc), 2)
        usdt_amt = usd_disc
        btc_approx = round(usd_disc / rate, 8)
        per = round(usd_disc / max(credits, 1), 4)
        tiers_out.append(
            CryptoTierItem(
                tier_key=key,
                credits=credits,
                usd_standard=usd_std,
                usd_discounted=usd_disc,
                usdt_amount=usdt_amt,
                btc_amount_approx=btc_approx,
                usd_per_credit_discounted=per,
            )
        )
    nets = [
        CryptoNetworkItem(
            id=n["id"],
            label=n["label"],
            asset=n["asset"],
            address=n["address"],
            warning=n["warning"],
        )
        for n in CRYPTO_RECEIVE_NETWORKS
    ]
    return CryptoBuyConfigResponse(
        discount_fraction=disc,
        btc_usd_rate=rate,
        networks=nets,
        tiers=tiers_out,
    )


@app.get("/api/buy-credits/crypto-config", response_model=CryptoBuyConfigResponse)
async def api_buy_credits_crypto_config():
    """Public tiers, discount math, and receive addresses for UI and AI agents."""
    return _build_crypto_buy_config_response()


@app.post("/api/buy-credits/crypto-submit", response_model=CryptoPaymentSubmitResponse)
@limiter.limit(RATE_LIMIT_CRYPTO_SUBMIT)
async def api_buy_credits_crypto_submit(
    request: Request,
    body: CryptoPaymentSubmitRequest,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Report a crypto payment tx for manual verification and crediting."""
    t = body.tier.strip().lower()
    if t not in CRYPTO_ALLOWED_TIER_KEYS:
        raise HTTPException(status_code=400, detail="Invalid tier")
    nid = body.network_id.strip().lower()
    if nid not in CRYPTO_ALLOWED_NETWORK_IDS:
        raise HTTPException(status_code=400, detail="Invalid network_id")
    tx = body.tx_id.strip()
    if len(tx) < 8 or len(tx) > 256:
        raise HTTPException(status_code=400, detail="Invalid tx_id")

    agent_anon = getattr(request.state, "api_key_anon_id", None)
    uemail = user.email if user else None
    if not uemail and not agent_anon:
        note = (body.contact_note or "").strip()
        if len(note) < 5:
            raise HTTPException(
                status_code=400,
                detail="contact_note required when not authenticated (include email or agent id for crediting)",
            )

    row = CryptoPaymentReport(
        tier=t,
        network_id=nid,
        tx_id=tx[:256],
        contact_note=(body.contact_note or "").strip() or None,
        user_email=uemail,
        agent_anon_id=agent_anon,
        status="pending",
    )
    db.add(row)
    await db.commit()
    await db.refresh(row)

    from telegram_bot import broadcast_crypto_payment_submitted

    asyncio.create_task(
        broadcast_crypto_payment_submitted(
            report_id=row.id,
            tier=t,
            network_id=nid,
            tx_id=tx,
            user_email=uemail,
            agent_anon_id=agent_anon,
            contact_note=row.contact_note,
        )
    )

    return CryptoPaymentSubmitResponse(id=row.id)


@app.get("/api/roadmap/votes", response_model=RoadmapVotesResponse)
async def api_roadmap_votes_get(
    db: AsyncSession = Depends(get_db),
    user: Optional[User] = Depends(get_current_user),
):
    counts = {k: 0 for k in ROADMAP_CHOICE_KEYS}
    agg = await db.execute(
        select(RoadmapVote.choice, func.count())
        .where(RoadmapVote.choice.in_(ROADMAP_CHOICE_KEYS))
        .group_by(RoadmapVote.choice)
    )
    for choice, n in agg.all():
        if choice in counts:
            counts[choice] = int(n)
    my_choice: Optional[str] = None
    if user:
        rv = await db.execute(select(RoadmapVote).where(RoadmapVote.user_id == user.id))
        rec = rv.scalar_one_or_none()
        if rec and rec.choice in counts:
            my_choice = rec.choice
    return RoadmapVotesResponse(
        counts=counts,
        choice_order=list(ROADMAP_CHOICE_KEYS),
        my_choice=my_choice,
    )


@app.post("/api/roadmap/vote", response_model=RoadmapVotesResponse)
async def api_roadmap_vote_post(
    body: RoadmapVoteRequest,
    db: AsyncSession = Depends(get_db),
    user: User = Depends(require_login_user),
):
    choice = body.choice.strip().lower()
    if choice not in ROADMAP_CHOICE_KEYS:
        raise HTTPException(status_code=400, detail="Invalid choice")
    rs = await db.execute(select(RoadmapVote).where(RoadmapVote.user_id == user.id))
    rec = rs.scalar_one_or_none()
    now = datetime.utcnow()
    if rec:
        rec.choice = choice
        rec.updated_at = now
    else:
        db.add(RoadmapVote(user_id=user.id, choice=choice, updated_at=now))
    await db.commit()
    return await api_roadmap_votes_get(db=db, user=user)


# =============================================================================
# YouTube Bonus & Feedback
# =============================================================================
@app.post("/api/user/grant-youtube-bonus")
async def grant_youtube_bonus(
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Compatibility endpoint for the retired YouTube credit bonus."""
    return {
        "ok": False,
        "disabled": True,
        "detail": "Free credit bonuses are no longer available.",
        "new_balance": user.balance_credits if user else 0,
    }


@app.post("/api/user/feedback")
async def submit_feedback(
    req: FeedbackCreateRequest,
    user: User = Depends(require_login_user),
    db: AsyncSession = Depends(get_db)
):
    """Submit user feedback"""
    parent_id = req.parent_id
    if parent_id is not None:
        chk = await db.execute(select(Feedback).where(Feedback.id == parent_id))
        if chk.scalar_one_or_none() is None:
            raise HTTPException(status_code=400, detail="Invalid parent_id")
    fb = Feedback(
        user_email=user.email,
        user_name=user.name or user.email,
        text=req.text,
        parent_id=parent_id,
    )
    db.add(fb)
    await db.commit()

    from telegram_bot import broadcast_feedback_submitted
    asyncio.create_task(broadcast_feedback_submitted(user.email, req.text))

    return {"ok": True}


def _feedback_avatar_url(email: str, oauth_picture: Optional[str]) -> str:
    if oauth_picture and str(oauth_picture).strip():
        return str(oauth_picture).strip()
    h = hashlib.md5((email or "").strip().lower().encode("utf-8")).hexdigest()
    return f"https://www.gravatar.com/avatar/{h}?d=identicon&s=96"


def _feedback_public_name(name: Optional[str], email: Optional[str]) -> str:
    """A feedback author's public name: the stored name unless it is (or contains) an e-mail, else User-XXXX."""
    import public_identity
    text = str(name or "").strip()
    if text and not public_identity.looks_like_email(text):
        return text[:60]
    return public_identity.display_name(_feedback_public_seed(email)[:10], "user")


def _feedback_public_seed(email: Optional[str]) -> str:
    """A stable public stand-in for an e-mail (the author handle), so the default avatar is not a hash of the address."""
    import public_identity
    return public_identity.handle_of_author(public_identity.hkey_for_email(str(email or "")))


def _feedback_parent_preview(text: str, max_len: int = 100) -> str:
    t = (text or "").strip().replace("\n", " ")
    if len(t) <= max_len:
        return t
    return t[: max_len - 1] + "…"


@app.get("/api/feedback", response_model=FeedbackListResponse)
async def get_feedback_list(
    db: AsyncSession = Depends(get_db)
):
    """Get all feedback items (with user avatars when linked to a Google OAuth user)."""
    stmt = (
        select(Feedback, User.picture)
        .outerjoin(User, func.lower(User.email) == func.lower(Feedback.user_email))
        .order_by(Feedback.created_at.desc())
    )
    rows = (await db.execute(stmt)).all()
    parent_ids = {fb.parent_id for fb, _pic in rows if getattr(fb, "parent_id", None)}
    parent_map: Dict[int, Feedback] = {}
    if parent_ids:
        pr = await db.execute(select(Feedback).where(Feedback.id.in_(parent_ids)))
        for p in pr.scalars().all():
            parent_map[p.id] = p

    out: List[FeedbackItem] = []
    for fb, user_picture in rows:
        parent_user_name = None
        parent_preview = None
        pid = getattr(fb, "parent_id", None)
        if pid and pid in parent_map:
            par = parent_map[pid]
            parent_user_name = _feedback_public_name(par.user_name, par.user_email)
            parent_preview = _feedback_parent_preview(par.text)
        out.append(
            FeedbackItem(
                id=fb.id,
                user_email="",                       # never public (2026-10-11): the name below is a plain name
                user_name=_feedback_public_name(fb.user_name, fb.user_email),
                text=fb.text,
                created_at=fb.created_at,
                parent_id=pid,
                user_picture=_feedback_avatar_url(_feedback_public_seed(fb.user_email), user_picture),
                parent_user_name=parent_user_name,
                parent_preview=parent_preview,
            )
        )
    return FeedbackListResponse(items=out)


@app.delete("/api/feedback/{feedback_id}")
async def delete_feedback(
    feedback_id: int,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Delete feedback (admin only); replies referencing this row are removed first."""
    if not user or not user.is_admin:
        raise HTTPException(status_code=403, detail="Admin only")

    result = await db.execute(select(Feedback).where(Feedback.id == feedback_id))
    fb = result.scalar_one_or_none()
    if not fb:
        raise HTTPException(status_code=404, detail="Feedback not found")

    await db.execute(delete(Feedback).where(Feedback.parent_id == feedback_id))
    await db.delete(fb)
    await db.commit()
    return {"ok": True}


# =============================================================================
# Support chat (website widget ↔ Telegram forum topic)
# =============================================================================
_SUPPORT_VISITOR_RE = re.compile(r"^[A-Za-z0-9_-]{8,96}$")


def _support_validate_visitor_id_string(visitor_id_string: str) -> str:
    v = (visitor_id_string or "").strip()
    if not _SUPPORT_VISITOR_RE.fullmatch(v):
        raise HTTPException(status_code=400, detail="Invalid visitor_id_string")
    return v


def _support_sanitize_page_url_string(raw: Optional[str]) -> Optional[str]:
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    if len(s) > 4096:
        s = s[:4096]
    return s


@app.get("/api/support-chat/health")
async def api_support_chat_health():
    """Cheap GET to verify reverse-proxy routes /api/support-chat/* to FastAPI."""
    return {"support_api_ok_bool": True}


@app.get("/api/support-chat/session")
async def api_support_chat_session_get(db: AsyncSession = Depends(get_db)):
    """Mirror GET: usage for ``POST /api/support-chat/session``."""
    from telegram_bot import support_forum_configured_bool

    configured = bool(await support_forum_configured_bool(db))
    return {
        "purpose_string": "Describe how to obtain or reuse an active support-chat session.",
        "support_enabled_bool": True,
        "support_configured_bool": configured,
        "post_endpoint_string": "/api/support-chat/session",
        "required_fields_json": {
            "visitor_id_string": "string — browser-held id (8–96 [A-Za-z0-9_-])",
            "page_url_string": "optional string — current page URL for operator context",
        },
        "optional_auth_string": "If the visitor is logged in, include session cookie; server may persist user_email_string on the row.",
        "example_request_json": {
            "visitor_id_string": "a1b2c3d4-e5f6-7890-abcd-ef0123456789",
            "page_url_string": "https://example.com/task?id=demo_task",
        },
        "answer_example_json": {
            "session_id_int": 101,
            "visitor_id_string": "a1b2c3d4-e5f6-7890-abcd-ef0123456789",
            "topic_ready_bool": False,
            "support_enabled_bool": True,
            "support_configured_bool": True,
            "page_url_string": "https://example.com/task?id=demo_task",
            "user_email_string": "user@example.com",
        },
    }


_support_chat_session_lock = asyncio.Lock()


async def _get_or_create_support_chat_session(
    db: AsyncSession,
    visitor: str,
    email: Optional[str],
    page: Optional[str],
) -> SupportChatSession:
    """Serialize widget startup requests within the single backend process."""
    async with _support_chat_session_lock:
        stmt = (
            select(SupportChatSession)
            .where(
                SupportChatSession.visitor_id == visitor,
                SupportChatSession.status == "open",
            )
            .order_by(SupportChatSession.id.desc())
            .limit(1)
        )
        row = (await db.execute(stmt)).scalar_one_or_none()
        if row is None:
            row = SupportChatSession(
                visitor_id=visitor,
                user_email=email,
                page_url=page,
                status="open",
            )
            db.add(row)
        else:
            if email:
                row.user_email = email
            if page:
                row.page_url = page
        await db.commit()
        return row


@app.post("/api/support-chat/session", response_model=SupportChatSessionPostResponse)
@limiter.limit(RATE_LIMIT_SUPPORT_CHAT_SESSION)
async def api_support_chat_session_post(
    request: Request,
    body: SupportChatSessionPostRequest,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    from telegram_bot import support_forum_configured_bool

    visitor = _support_validate_visitor_id_string(body.visitor_id_string)
    page = _support_sanitize_page_url_string(body.page_url_string)
    email = getattr(user, "email", None) if user else None

    row = await _get_or_create_support_chat_session(db, visitor, email, page)
    _support_lang = None
    try:  # Localization V3: the visitor's language lives on the session (support_ai answers in it)
        from user_language import record_support_session_language

        _support_lang = await record_support_session_language(
            db, row, request, user=user,
            widget_language=getattr(body, "language_string", None),
            browser_languages=getattr(body, "browser_languages_string", None),
        )
    except Exception as exc:
        print(f"[SupportChat] language: {type(exc).__name__}: {exc}")

    topic_ready_bool = row.telegram_thread_id is not None
    configured = bool(await support_forum_configured_bool(db))
    return SupportChatSessionPostResponse(
        session_id_int=int(row.id),
        visitor_id_string=visitor,
        topic_ready_bool=topic_ready_bool,
        support_enabled_bool=True,
        support_configured_bool=configured,
        page_url_string=row.page_url,
        user_email_string=row.user_email,
        language_string=_support_lang.code if _support_lang else getattr(row, "language", None),
        language=_support_lang.payload() if _support_lang else None,
    )


@app.get("/api/support-chat/message")
async def api_support_chat_message_get():
    """Mirror GET: usage for ``POST /api/support-chat/message``."""
    return {
        "purpose_string": "Append a plaintext user message; first message allocates a Telegram forum topic when support is configured.",
        "rate_limit_hint_string": RATE_LIMIT_SUPPORT_CHAT_MESSAGE,
        "max_chars_int": SUPPORT_CHAT_MESSAGE_MAX_CHARS,
        "required_fields_json": {
            "visitor_id_string": "string — must match the session visitor",
            "session_id_int": "int — SupportChatSession id from POST /session",
            "message_text_string": "string — plaintext only",
        },
        "example_request_json": {
            "visitor_id_string": "a1b2c3d4-e5f6-7890-abcd-ef0123456789",
            "session_id_int": 101,
            "message_text_string": "Hello — I cannot download my GLB.",
        },
        "answer_example_json": {
            "ok_bool": True,
            "telegram_message_id_int": 555,
        },
    }


@app.post("/api/support-chat/message", response_model=SupportChatMessagePostResponse)
@limiter.limit(RATE_LIMIT_SUPPORT_CHAT_MESSAGE)
async def api_support_chat_message_post(
    request: Request,
    body: SupportChatMessagePostRequest,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    from telegram_bot import (
        support_forum_configured_bool,
        telegram_create_support_topic,
        telegram_send_support_message_html,
    )

    visitor = _support_validate_visitor_id_string(body.visitor_id_string)

    sess = (
        (
            await db.execute(
                select(SupportChatSession).where(SupportChatSession.id == body.session_id_int)
            )
        ).scalar_one_or_none()
    )
    if sess is None or sess.visitor_id != visitor:
        raise HTTPException(status_code=404, detail="support session not found")
    if sess.status != "open":
        raise HTTPException(status_code=400, detail="session is not open")

    email = getattr(user, "email", None) if user else None
    if email:
        sess.user_email = email

    txt = body.message_text_string.strip()
    if not txt:
        raise HTTPException(status_code=400, detail="Empty message_text_string")
    if len(txt) > SUPPORT_CHAT_MESSAGE_MAX_CHARS:
        raise HTTPException(status_code=400, detail="message_text_string too long")

    if not await support_forum_configured_bool(db):
        raise HTTPException(
            status_code=503,
            detail="Support chat is temporarily unavailable. Please try again later.",
        )

    if sess.telegram_thread_id is None or sess.telegram_chat_id is None:
        label = sess.user_email or sess.visitor_id[:12]
        topic = (f"Support #{sess.id} · {label}")[:128]
        try:
            fcid, mtid = await telegram_create_support_topic(db, topic)
        except Exception as exc:
            print(f"[SupportChat] telegram topic error: {type(exc).__name__}: {exc}")
            raise HTTPException(
                status_code=503,
                detail="Support chat is temporarily unavailable. Please try again later.",
            ) from exc
        sess.telegram_chat_id = int(fcid)
        sess.telegram_thread_id = int(mtid)
        sess.topic_name = topic
        await db.commit()
        await db.refresh(sess)

    who = html.escape(sess.user_email or sess.visitor_id)
    escaped_text = html.escape(txt)
    page_snip = ""
    if sess.page_url:
        p = html.escape((sess.page_url or "")[:500])
        page_snip = f"\n🌐 {p}"

    lang_snip = ""
    try:  # Localization V3: the operator sees which language to answer in
        from user_language import record_support_session_language, support_language_line

        await record_support_session_language(db, sess, request, user=user, only_if_missing=True)
        lang_snip = support_language_line(sess)
    except Exception as exc:
        print(f"[SupportChat] language line: {type(exc).__name__}: {exc}")

    tg_html = (
        f"💬 <b>Support session</b> <code>{int(sess.id)}</code>\n"
        f"👤 <b>Visitor</b> {who}{page_snip}{lang_snip}\n\n{escaped_text}"
    )

    try:
        telegram_message_id_int = await telegram_send_support_message_html(
            forum_chat_id=int(sess.telegram_chat_id),
            message_thread_id=int(sess.telegram_thread_id),
            html=tg_html,
        )
    except Exception as exc:
        if "message thread not found" not in str(exc).lower():
            print(f"[SupportChat] telegram send failed: {type(exc).__name__}: {exc}")
            raise HTTPException(
                status_code=503,
                detail="Support chat is temporarily unavailable. Please try again later.",
            ) from exc

        print(f"[SupportChat] stale telegram thread, recreating topic: {type(exc).__name__}: {exc}")
        label = sess.user_email or sess.visitor_id[:12]
        topic = (f"Support #{sess.id} · {label}")[:128]
        try:
            fcid, mtid = await telegram_create_support_topic(db, topic)
            sess.telegram_chat_id = int(fcid)
            sess.telegram_thread_id = int(mtid)
            sess.topic_name = topic
            await db.commit()
            await db.refresh(sess)
            telegram_message_id_int = await telegram_send_support_message_html(
                forum_chat_id=int(sess.telegram_chat_id),
                message_thread_id=int(sess.telegram_thread_id),
                html=tg_html,
            )
        except Exception as retry_exc:
            print(f"[SupportChat] telegram send retry failed: {type(retry_exc).__name__}: {retry_exc}")
            raise HTTPException(
                status_code=503,
                detail="Support chat is temporarily unavailable. Please try again later.",
            ) from retry_exc

    msg_row = SupportChatMessage(
        session_id=sess.id,
        direction="user",
        body_text=txt,
        telegram_message_id=int(telegram_message_id_int),
    )
    db.add(msg_row)
    await db.commit()

    return SupportChatMessagePostResponse(
        ok_bool=True,
        telegram_message_id_int=int(telegram_message_id_int),
    )


@app.get("/api/support-chat/messages")
@limiter.limit(RATE_LIMIT_SUPPORT_CHAT_MESSAGES_POLL)
async def api_support_chat_messages_poll(
    request: Request,
    visitor_id_string: Optional[str] = Query(None),
    session_id_int: Optional[int] = Query(None),
    after_id_int: int = Query(0, ge=0),
    db: AsyncSession = Depends(get_db),
):
    """Poll support messages; omit query params to receive GET usage instructions."""

    instr = {
        "purpose_string": "Return chronological messages newer than ``after_id_int`` for a session.",
        "post_mirror_string": "(none) polling only; authenticated by visitor id + numeric session.",
        "query_params_json": {
            "visitor_id_string": "required query string — same as session creation",
            "session_id_int": "required query int — session id",
            "after_id_int": "optional query int — return rows with id > after_id_int",
        },
        "example_answer_json": {
            "messages": [
                {
                    "id_int": 1,
                    "direction_string": "user",
                    "body_text_string": "hello",
                    "created_at_string": "2026-04-30T12:34:56.000000",
                }
            ]
        },
        "mirrors_related_string": "POST /api/support-chat/message mirrors usage is documented at GET /api/support-chat/message",
    }

    if not visitor_id_string or session_id_int is None:
        return JSONResponse(content=instr)

    visitor = _support_validate_visitor_id_string(visitor_id_string)
    sess = (
        (
            await db.execute(
                select(SupportChatSession).where(SupportChatSession.id == int(session_id_int))
            )
        ).scalar_one_or_none()
    )
    if sess is None or sess.visitor_id != visitor:
        raise HTTPException(status_code=404, detail="support session not found")

    mq = (
        await db.execute(
            select(SupportChatMessage)
            .where(SupportChatMessage.session_id == sess.id, SupportChatMessage.id > int(after_id_int))
            .order_by(SupportChatMessage.id.asc())
        )
    ).scalars().all()

    items: List[SupportChatMessageItem] = []
    for m in mq:
        created = m.created_at.isoformat()
        items.append(
            SupportChatMessageItem(
                id_int=int(m.id),
                direction_string=str(m.direction),
                body_text_string=str(m.body_text),
                created_at_string=created,
            )
        )
    return SupportChatMessagesPollResponse(messages=items)


# =============================================================================
# Task Endpoints
# =============================================================================
@app.post("/api/task/create", response_model=TaskCreateResponse)
@limiter.limit(f"{RATE_LIMIT_TASKS_PER_MINUTE}/minute")
async def api_create_task(
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Create a new conversion task.

    - ``application/json``: ``{"input_url": "https://..."}`` is enough; ``source`` defaults to ``link``,
      ``type`` to ``t_pose``. Optional: ``source``, ``type``, ``ga_client_id``.
    - ``multipart/form-data`` / ``application/x-www-form-urlencoded``: same fields as before;
      ``source`` defaults to ``link`` if omitted. Use ``source=upload`` + ``file`` for uploads.
    """
    via_api = bool(getattr(request.state, "auth_via_api_key", False))
    api_key_anon = getattr(request.state, "api_key_anon_id", None)
    if user:
        owner_type = "user"
        owner_id = user.email
    elif api_key_anon:
        owner_type = "anon"
        owner_id = api_key_anon
    else:
        anon_session = await get_anon_session(request, response, db)
        owner_type = "anon"
        owner_id = anon_session.anon_id

    content_type = (request.headers.get("content-type") or "").lower()
    source = "link"
    input_url: Optional[str] = None
    input_type = "t_pose"
    ga_client_id: Optional[str] = None
    file: Optional[UploadFile] = None
    pipeline = "rig"
    uploaded_bytes: Optional[int] = None
    upload_sha256: Optional[str] = None                 # the bytes as sent (upload_dedup, owner 2026-12-08)
    animal_type: Optional[str] = None
    rig_mode: Optional[str] = None
    rig_v2_detection_meta: Optional[Dict[str, Any]] = None
    rig_v2_manual_selection = False
    local_rotation: Optional[List[float]] = None
    animal_semantic_markers: Optional[Dict[str, List[float]]] = None
    preflight_render_image_data_url: Optional[str] = None
    source_preview_url: Optional[str] = None

    if "application/json" in content_type:
        try:
            data = await request.json()
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid JSON body")
        if not isinstance(data, dict):
            raise HTTPException(status_code=400, detail="JSON body must be an object")
        raw_source = data.get("source")
        source = str(raw_source).strip() if raw_source not in (None, "") else "link"
        raw_url = data.get("input_url")
        if raw_url is not None and str(raw_url).strip():
            input_url = str(raw_url).strip()
        raw_t = data.get("type")
        if raw_t is None or not str(raw_t).strip():
            raw_t = data.get("input_type")
        if raw_t is not None and str(raw_t).strip():
            input_type = str(raw_t).strip()
        raw_ga = data.get("ga_client_id")
        if raw_ga is not None:
            ga_client_id = str(raw_ga)
        raw_pipeline = data.get("pipeline")
        if raw_pipeline is not None and str(raw_pipeline).strip():
            pipeline = str(raw_pipeline).strip().lower()
        raw_animal_type = data.get("animal_type")
        if raw_animal_type is not None and str(raw_animal_type).strip():
            animal_type = str(raw_animal_type).strip().lower()
        raw_mode = data.get("mode")
        if raw_mode is not None and str(raw_mode).strip():
            rig_mode = str(raw_mode).strip()
        local_rotation = _coerce_float_vec3(data.get("local_rotation"), "local_rotation")
        animal_semantic_markers = _coerce_animal_semantic_markers(data.get("animal_semantic_markers"))
        rig_v2_manual_selection = bool(data.get("rig_v2_manual_selection"))
        raw_detection = data.get("rig_v2_animal_detection")
        if isinstance(raw_detection, dict):
            rig_v2_detection_meta = raw_detection
        elif data.get("rig_v2_animal_detection_json"):
            try:
                parsed_detection = json.loads(str(data.get("rig_v2_animal_detection_json") or "{}"))
                if isinstance(parsed_detection, dict):
                    rig_v2_detection_meta = parsed_detection
            except Exception:
                rig_v2_detection_meta = None
        raw_preflight_render = data.get("preflight_render_jpg_base64_string")
        if isinstance(raw_preflight_render, str) and raw_preflight_render.strip():
            preflight_render_image_data_url = raw_preflight_render.strip()
        raw_source_preview = data.get("source_preview_url")
        if isinstance(raw_source_preview, str) and raw_source_preview.strip():
            source_preview_url = raw_source_preview.strip()
    else:
        form = await request.form()
        raw_source = form.get("source")
        source = str(raw_source).strip() if raw_source not in (None, "") else "link"
        raw_url = form.get("input_url")
        if raw_url is not None and str(raw_url).strip():
            input_url = str(raw_url).strip()
        raw_t = form.get("type")
        if raw_t is None or not str(raw_t).strip():
            raw_t = form.get("input_type")
        if raw_t is not None and str(raw_t).strip():
            input_type = str(raw_t).strip()
        raw_ga = form.get("ga_client_id")
        if raw_ga is not None:
            ga_client_id = str(raw_ga)
        raw_pipeline = form.get("pipeline")
        if raw_pipeline is not None and str(raw_pipeline).strip():
            pipeline = str(raw_pipeline).strip().lower()
        raw_animal_type = form.get("animal_type")
        if raw_animal_type is not None and str(raw_animal_type).strip():
            animal_type = str(raw_animal_type).strip().lower()
        raw_mode = form.get("mode")
        if raw_mode is not None and str(raw_mode).strip():
            rig_mode = str(raw_mode).strip()
        local_rotation = _coerce_float_vec3(
            form.get("local_rotation_json") or form.get("local_rotation"),
            "local_rotation",
        )
        animal_semantic_markers = _coerce_animal_semantic_markers(
            form.get("animal_semantic_markers_json") or form.get("animal_semantic_markers")
        )
        rig_v2_manual_selection = str(form.get("rig_v2_manual_selection") or "").strip().lower() in ("1", "true", "yes", "on")
        raw_detection = form.get("rig_v2_animal_detection_json")
        if raw_detection is not None and str(raw_detection).strip():
            try:
                parsed_detection = json.loads(str(raw_detection))
                if isinstance(parsed_detection, dict):
                    rig_v2_detection_meta = parsed_detection
            except Exception:
                rig_v2_detection_meta = None
        raw_preflight_render = form.get("preflight_render_jpg_base64_string")
        if raw_preflight_render is not None and str(raw_preflight_render).strip():
            preflight_render_image_data_url = str(raw_preflight_render).strip()
        raw_source_preview = form.get("source_preview_url")
        if raw_source_preview is not None and str(raw_source_preview).strip():
            source_preview_url = str(raw_source_preview).strip()
        fu = form.get("file")
        # Accept any Starlette/FastAPI upload object (isinstance can fail across re-exports).
        if fu is not None and hasattr(fu, "read") and hasattr(fu, "filename"):
            file = fu

    explicit_v3 = pipeline == "v3"
    if pipeline not in ("rig", "convert"):
        pipeline = "rig"
    input_type = normalize_task_type(input_type)
    disk_headroom_checked = False

    # Handle file upload
    final_url = input_url
    if file is not None:
        source = "upload"
    if source == "upload" and file:
        await ensure_request_disk_headroom(db, context="task_create_upload")
        disk_headroom_checked = True

        # Save uploaded file
        upload_token = str(uuid.uuid4())
        upload_dir = os.path.join(UPLOAD_DIR, upload_token)
        os.makedirs(upload_dir, exist_ok=True)
        
        filename = file.filename or "model.glb"
        filepath = os.path.join(upload_dir, filename)
        
        # Stream upload to disk so large files do not spike RAM.
        max_upload_bytes = MAX_UPLOAD_SIZE_MB * 1024 * 1024
        uploaded_bytes = 0
        upload_hasher = hashlib.sha256()
        try:
            with open(filepath, "wb") as f:
                while True:
                    chunk = await file.read(1024 * 1024)
                    if not chunk:
                        break
                    upload_hasher.update(chunk)
                    uploaded_bytes += len(chunk)
                    if uploaded_bytes > max_upload_bytes:
                        raise HTTPException(
                            status_code=413,
                            detail=f"File too large. Maximum size is {MAX_UPLOAD_SIZE_MB}MB."
                        )
                    f.write(chunk)
        except Exception:
            try:
                os.unlink(filepath)
            except OSError:
                pass
            raise
        
        # The same file again (owner 2026-12-08): every upload is hashed; the same bytes for the same kind of
        # task open the task that already exists (the person's own, else anyone's public one). Administrators are
        # not redirected (pipeline tests re-upload the same litmus models).
        import upload_dedup

        upload_sha256 = upload_hasher.hexdigest()
        if not (user and is_admin_email(user.email)):
            same = await upload_dedup.existing_task(
                db, Task, sha256=upload_sha256, owner_type=owner_type, owner_id=owner_id,
                input_type=input_type, intent=pipeline)
            if same is not None:
                shutil.rmtree(upload_dir, ignore_errors=True)
                print(f"[Upload dedup] {upload_sha256[:12]} ({uploaded_bytes} bytes) is task {same.id} "
                      f"({same.status}, {'own' if same.owner_id == owner_id and same.owner_type == owner_type else 'of another person'}): no new task")
                return TaskCreateResponse(task_id=same.id, status=same.status, message=None)

        # Generate public URL (URL-encode filename for special chars, spaces, cyrillic)
        from urllib.parse import quote
        final_url = f"{APP_URL}/u/{upload_token}/{quote(filename)}"

        # ASCII FBX (owner 2026-10-10): the converters reject it and Blender cannot
        # import it, so it becomes a GLB here for legacy and V3 alike. The original
        # upload stays beside the GLB; a failure is told in the visitor's language.
        import fbx_ascii

        if fbx_ascii.is_ascii_fbx(Path(filepath)):
            glb_name = os.path.splitext(os.path.basename(filename))[0] + ".glb"
            try:
                receipt = await asyncio.to_thread(
                    fbx_ascii.ascii_fbx_to_glb, Path(filepath), Path(upload_dir) / glb_name)
            except Exception as exc:
                print(f"[Upload] ASCII FBX {upload_token}/{filename} not convertible: {exc}")
                from user_language import user_error_detail
                raise HTTPException(status_code=422, detail=user_error_detail("fbx_unreadable"))
            print(f"[Upload] ASCII FBX {upload_token}/{filename} -> {glb_name} "
                  f"({receipt['inserted_a_keys']} array key(s) repaired, {receipt['bytes']} bytes)")
            final_url = f"{APP_URL}/u/{upload_token}/{quote(glb_name)}"
            uploaded_bytes = int(receipt["bytes"])
    
    if not final_url:
        raise HTTPException(status_code=400, detail="No input URL provided")

    if not disk_headroom_checked:
        await ensure_request_disk_headroom(db, context="task_create")

    # V3 conveyor (2026-10-10): the route switch picks V3; a V3 task never
    # falls back to the legacy rig (v3_intake.route_enabled, AUTORIG_V3_ROUTES).
    from v3_intake import route_enabled as _v3_route_enabled

    if _v3_route_enabled("api" if via_api else "website",
                         is_admin=bool(user and is_admin_email(user.email)), explicit=explicit_v3):
        from v3_intake import V3IntakeError, admit_upload as _v3_admit_upload, local_upload_path

        v3_source = local_upload_path(final_url)
        if v3_source is None:
            raise HTTPException(status_code=400, detail={
                "code": "v3_upload_required",
                "message": "V3 needs the model file itself (GLB, FBX or OBJ upload).",
            })
        try:
            task = await _v3_admit_upload(
                db, path=v3_source, original_url=final_url, filename=v3_source.name,
                owner_type=owner_type, owner_id=owner_id, origin="api" if via_api else "website",
                created_via_api=via_api, requested_intent="convert" if pipeline == "convert" else "rig",
                input_type=input_type, input_bytes=uploaded_bytes,
            )
        except V3IntakeError as exc:
            raise HTTPException(status_code=422, detail={"code": exc.code, "message": exc.detail})
        if upload_sha256:
            import upload_dedup

            upload_dedup.remember(upload_sha256, task.id, owner_type, owner_id, input_type, pipeline, uploaded_bytes)
        _save_preflight_render_image(task.id, preflight_render_image_data_url
                                     or _pop_preflight_render_image_from_meta(rig_v2_detection_meta))
        return TaskCreateResponse(task_id=task.id, status=task.status, message=None)

    preflight_render_image_data_url = (
        preflight_render_image_data_url
        or _pop_preflight_render_image_from_meta(rig_v2_detection_meta)
    )

    if isinstance(rig_v2_detection_meta, dict):
        vision_unsupported = bool(
            rig_v2_detection_meta.get("riggable_bool") is False
            or str(rig_v2_detection_meta.get("status_string") or "").strip().lower() == "unsupported"
            or str(rig_v2_detection_meta.get("selected_type_string") or "").strip().lower() == "unsupported"
        )
        if vision_unsupported and not (user and is_admin_email(user.email) and rig_v2_manual_selection):
            raise HTTPException(
                status_code=422,
                detail={
                    "code": animal_rejection_code(rig_v2_detection_meta),
                    "message": "The detected model topology is unsupported for automatic rigging.",
                    "riggable_bool": False,
                    "body_topology": str(rig_v2_detection_meta.get("body_topology") or "unknown"),
                },
            )

    if pipeline == "convert" and not _url_path_endswith_glb(final_url):
        raise HTTPException(
            status_code=400,
            detail="pipeline=convert requires a .glb input URL or .glb upload filename.",
        )

    animal_allowed = [x for x in RIG_V2_ALLOWED_ANIMAL_TYPES if x != "humanoid"]
    if input_type == "animal":
        detected_type_before_override = detected_animal_type(rig_v2_detection_meta)
        if animal_type not in animal_allowed and isinstance(rig_v2_detection_meta, dict):
            candidate = str(rig_v2_detection_meta.get("animal_type") or "").strip().lower()
            if candidate in animal_allowed:
                animal_type = candidate
        if animal_type not in animal_allowed:
            raise HTTPException(status_code=400, detail="animal_type is required for animal rig tasks")
        rig_mode = rig_mode or "only_rig"
        if rig_v2_detection_meta is None:
            rig_v2_detection_meta = {}
        manual_animal_selection = bool(
            rig_v2_manual_selection
            or rig_v2_detection_meta.get("manual_selection")
            or rig_v2_detection_meta.get("user_selected_bool")
            or not any(k in rig_v2_detection_meta for k in ("animal_decision_accepted_bool", "animal_decision_weight_float", "results", "scores"))
        )
        rig_v2_detection_meta = {
            **rig_v2_detection_meta,
            "type": "animal",
            "animal_type": animal_type,
            "animal_type_string": animal_type,
            "mode": rig_mode,
        }
        if local_rotation is not None:
            rig_v2_detection_meta["local_rotation"] = local_rotation
        if animal_semantic_markers:
            rig_v2_detection_meta["animal_semantic_markers"] = animal_semantic_markers
            rig_v2_detection_meta["source"] = "blueprint_retarget"
        admin_experimental_override = bool(
            manual_animal_selection and user and is_admin_email(user.email)
        )
        if (
            detected_type_before_override
            and animal_type != detected_type_before_override
            and not admin_experimental_override
        ):
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "animal_preset_override_rejected",
                    "message": "The selected animal preset does not match the accepted AI classification.",
                    "detected_animal_type": detected_type_before_override,
                    "selected_animal_type": animal_type,
                },
            )
        body_topology = str(rig_v2_detection_meta.get("body_topology") or "").strip()
        if (
            not admin_experimental_override
            and not animal_preset_topology_compatible(body_topology, animal_type)
        ):
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "animal_preset_topology_mismatch",
                    "message": "The detected body topology is incompatible with the selected animal preset.",
                    "body_topology": body_topology or "unknown",
                    "selected_animal_type": animal_type,
                },
            )
        if manual_animal_selection:
            rig_v2_detection_meta.update({
                "source": rig_v2_detection_meta.get("source") or "manual_task_create",
                "manual_selection": True,
                "user_selected_bool": True,
            })
        if admin_experimental_override:
            rig_v2_detection_meta.update({
                "experimental_admin_override_bool": True,
                "animal_decision_accepted_bool": True,
                "riggable_bool": True,
            })
        if not animal_detection_accepted(rig_v2_detection_meta):
            code = animal_rejection_code(rig_v2_detection_meta)
            raise HTTPException(
                status_code=422,
                detail={
                    "code": code,
                    "message": "The model was rejected for automatic animal rigging before queue submission.",
                    "riggable_bool": False,
                    "body_topology": str(rig_v2_detection_meta.get("body_topology") or "unknown"),
                },
            )

    # Create task
    task, error = await create_conversion_task(
        db,
        final_url,
        input_type,
        owner_type,
        owner_id,
        created_via_api=via_api,
        pipeline_kind=pipeline,
        input_bytes=uploaded_bytes,
    )
    
    if error == "classic_pipeline_off" and not task:
        from user_language import user_error_detail
        raise HTTPException(status_code=409, detail=user_error_detail("classic_pipeline_off"))
    if error and not task:
        raise HTTPException(status_code=500, detail=error)

    if upload_sha256:
        import upload_dedup

        upload_dedup.remember(upload_sha256, task.id, owner_type, owner_id, input_type, pipeline, uploaded_bytes)
    _save_preflight_render_image(task.id, preflight_render_image_data_url)

    try:
        settings = json.loads(task.viewer_settings or "{}")
        if not isinstance(settings, dict):
            settings = {}
    except Exception:
        settings = {}

    if rig_v2_detection_meta:
        settings["rig_v2_animal_detection"] = rig_v2_detection_meta

    if source_preview_url:
        parsed_source_preview = urlparse(source_preview_url)
        if parsed_source_preview.scheme in ("http", "https") and parsed_source_preview.netloc:
            settings["source_preview_url"] = source_preview_url

    if "viewer_theme_selection" not in settings:
        selected_theme = _select_viewer_theme_from_metadata(
            input_url=final_url,
            input_type=input_type,
            rig_v2_detection_meta=rig_v2_detection_meta if isinstance(rig_v2_detection_meta, dict) else None,
        )
        if selected_theme:
            settings["viewer_theme_selection"] = selected_theme

    if settings:
        task.viewer_settings = json.dumps(settings, ensure_ascii=False)
        await db.commit()
    
    # Store GA client ID if provided
    if ga_client_id:
        task.ga_client_id = ga_client_id
        await db.commit()
        
        # Send GA4 event
        asyncio.create_task(send_ga4_event(
            ga_client_id,
            "task_created",
            {"source": source, "type": input_type, "pipeline": pipeline},
        ))
    
    # Creation only wakes the one locked scheduler path.  Direct dispatch here
    # used to bypass both FIFO priority and the collection reserve.
    wake_task_scheduler()

    await db.refresh(task)

    return TaskCreateResponse(
        task_id=task.id,
        status=task.status,
        message=error,
    )

RIG_V2_ALLOWED_EXTS = {".fbx", ".glb", ".obj"}
RIG_V2_ALLOWED_SUPPORT_EXTS = {".mtl"}
RIG_V2_PREVIEW_STATUS = "rig_v2_preview"
RIG_V2_VISION_CONFIG_PATH = Path(
    os.getenv("AUTORIG_VISION_CONFIG", "/root/autorig/ai_vision_animal_type_detect.json")
)
RIG_V2_ALLOWED_ANIMAL_TYPES = [
    "humanoid",
    "dog",
    "bear",
    "cat",
    "cow",
    "deer",
    "elephant",
    "giraffe",
    "horse",
    "mouse",
    "pig",
    "rabbit",
    "turtle",
]
RIG_V2_DISCOVERED_MODELS_CACHE: Dict[str, Any] = {"expires_at": 0.0, "models": []}
RIG_V2_OPENAI_MODELS_CACHE: Dict[str, Any] = {"expires_at": 0.0, "models": []}


def _coerce_float_vec3(value: Any, field_name: str) -> Optional[List[float]]:
    if value in (None, ""):
        return None
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"{field_name} must be a JSON array [x,y,z]") from exc
    if not isinstance(value, (list, tuple)) or len(value) != 3:
        raise HTTPException(status_code=400, detail=f"{field_name} must be an array of 3 numbers")
    out: List[float] = []
    for item in value:
        try:
            number = float(item)
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"{field_name} must contain only numbers") from exc
        if number != number or abs(number) > 1_000_000:
            raise HTTPException(status_code=400, detail=f"{field_name} contains an invalid number")
        out.append(number)
    return out


def _coerce_animal_semantic_markers(value: Any) -> Optional[Dict[str, List[float]]]:
    if value in (None, ""):
        return None
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except Exception as exc:
            raise HTTPException(status_code=400, detail="animal_semantic_markers must be a JSON object") from exc
    if not isinstance(value, dict):
        raise HTTPException(status_code=400, detail="animal_semantic_markers must be an object")

    markers: Dict[str, List[float]] = {}
    for raw_key, raw_vec in value.items():
        key = str(raw_key or "").strip()
        if not key:
            continue
        if len(key) > 96 or not re.match(r"^[A-Za-z0-9_.:-]+$", key):
            raise HTTPException(status_code=400, detail=f"Invalid semantic marker key: {key[:96]}")
        markers[key] = _coerce_float_vec3(raw_vec, f"animal_semantic_markers.{key}") or [0.0, 0.0, 0.0]
        if len(markers) > 256:
            raise HTTPException(status_code=400, detail="Too many semantic markers")
    return markers or None


def _rig_v2_server_time() -> int:
    return int(time.time())


def _rig_v2_load_vision_config() -> Dict[str, Any]:
    try:
        raw = RIG_V2_VISION_CONFIG_PATH.read_text(encoding="utf-8")
        cfg = json.loads(raw)
        if not isinstance(cfg, dict):
            cfg = {}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Rig V2 vision config error: {e}")

    cfg.setdefault("open_router_api_url_string", "https://openrouter.ai/api/v1/chat/completions")
    cfg.setdefault("open_router_models_url_string", "https://openrouter.ai/api/v1/models")
    cfg.setdefault("open_ai_api_url_string", "https://api.openai.com/v1/chat/completions")
    cfg.setdefault("open_ai_vision_model_string", "gpt-4o-mini")
    cfg.setdefault("open_ai_strong_vision_model_string", "gpt-5.4-nano")
    cfg.setdefault("image_size_int", 512)
    cfg.setdefault("allowed_animal_types_array", RIG_V2_ALLOWED_ANIMAL_TYPES)
    cfg.setdefault(
        "prompt",
        (
            "Analyze this 3D model render for automatic quadruped rigging. Return animal_type from: "
            + ", ".join(RIG_V2_ALLOWED_ANIMAL_TYPES)
            + ', or "unsupported". Return only valid JSON: '
            + '{"animal_type":"<allowed_or_unsupported>","confidence_float":0.0,'
            + '"riggable_bool":true,"body_topology":"quadruped|humanoid|multi_legged|vehicle|prop|unknown",'
            + '"rejection_code":""}. '
            "Use unsupported with riggable_bool=false when the model is a vehicle, boat, prop, robot/mech, "
            "disconnected assembly, or does not have a clear one-head/four-leg quadruped body. "
            "confidence_float must be between 0 and 1. "
            "Choose humanoid only for a clearly upright human-like biped with a head, torso, two arms, and two legs. "
            "Do not choose humanoid for robots, spider/mech robots, vehicles, drones, or low multi-legged bodies. "
            "Never force an unsupported object into the closest animal preset. If uncertain about riggability, reject it."
        ),
    )
    cfg.setdefault(
        "open_router_free_vision_models_array",
        [
            "qwen/qwen2.5-vl-72b-instruct:free",
            "qwen/qwen2.5-vl-32b-instruct:free",
            "google/gemini-2.0-flash-exp:free",
            "meta-llama/llama-3.2-11b-vision-instruct:free",
        ],
    )
    # Production keeps credentials and an editable legacy prompt in an
    # untracked JSON file. Append the safety contract so an old prompt cannot
    # force boats/robots into the nearest animal preset after deployment.
    safety_contract = (
        "MANDATORY FINAL POLICY: animal_type may also be unsupported. Return "
        "riggable_bool, body_topology, and rejection_code. Use animal_type=unsupported "
        "and riggable_bool=false for vehicles, boats, props, robots/mechs, disconnected "
        "assemblies, unclear body topology, or anything without a clear riggable humanoid "
        "or one-head/four-leg quadruped structure. Never choose the closest animal for an "
        "unsupported object."
    )
    configured_prompt = str(cfg.get("prompt") or "").strip()
    if safety_contract not in configured_prompt:
        cfg["prompt"] = f"{configured_prompt}\n\n{safety_contract}".strip()
    # Owner 2026-10-11: no paid LLM APIs. While AUTORIG_PAID_LLM is off this swaps OpenAI/OpenRouter for the shim
    # in front of the fleet's Qwen (farm_llm_api.py); the file itself is never rewritten.
    return paid_llm.vision_cfg(cfg)


def _rig_v2_normalize_image_data_url(image_value: str) -> str:
    value = (image_value or "").strip()
    if not value:
        raise HTTPException(status_code=400, detail="image_jpg_base64_string is required")
    if value.startswith("data:image/"):
        header, _, b64 = value.partition(",")
        if not b64:
            raise HTTPException(status_code=400, detail="Invalid image data URL")
        mime = "image/jpeg" if "jpeg" in header or "jpg" in header else "image/png"
    else:
        b64 = value
        mime = "image/jpeg"
    try:
        decoded = base64.b64decode(b64, validate=True)
    except Exception:
        raise HTTPException(status_code=400, detail="image_jpg_base64_string must be valid base64")
    if not decoded:
        raise HTTPException(status_code=400, detail="image_jpg_base64_string is empty")
    if len(decoded) > 2_500_000:
        raise HTTPException(status_code=413, detail="Vision image is too large")
    return f"data:{mime};base64,{base64.b64encode(decoded).decode('ascii')}"


def _rig_v2_prompt_from_config(cfg: Dict[str, Any], prompt_override: str = "") -> str:
    prompt = (prompt_override or "").strip()
    if not prompt:
        prompt = str(cfg.get("prompt") or "").strip()
    if len(prompt) > 6000:
        raise HTTPException(status_code=400, detail="prompt_override_string is too long")
    return prompt


def _rig_v2_is_openai_vision_model_id(model_id: str) -> bool:
    model = (model_id or "").strip().lower()
    if not model:
        return False
    non_vision_markers = (
        "audio",
        "codex",
        "dall-e",
        "embedding",
        "image",
        "moderation",
        "realtime",
        "search",
        "speech",
        "transcribe",
        "tts",
        "whisper",
    )
    if any(marker in model for marker in non_vision_markers):
        return False
    return model.startswith(("gpt-5", "gpt-4.1", "gpt-4o", "o3", "o4"))


def _rig_v2_sort_openai_model_ids(model_ids: List[str], preferred_model: str = "") -> List[str]:
    preferred = (preferred_model or "").strip()

    def score(model_id: str) -> Tuple[int, str]:
        if preferred and model_id == preferred:
            return (0, model_id)
        if model_id.startswith("gpt-5.5"):
            return (1, model_id)
        if model_id.startswith("gpt-5.4"):
            return (2, model_id)
        if model_id.startswith("gpt-5"):
            return (3, model_id)
        if model_id.startswith("gpt-4.1"):
            return (4, model_id)
        if model_id.startswith("gpt-4o"):
            return (5, model_id)
        if model_id.startswith(("o4", "o3")):
            return (6, model_id)
        return (20, model_id)

    return sorted(model_ids, key=score)


async def _rig_v2_list_openai_models(cfg: Dict[str, Any]) -> List[str]:
    now = time.time()
    cached_until = float(RIG_V2_OPENAI_MODELS_CACHE.get("expires_at") or 0.0)
    cached_models = RIG_V2_OPENAI_MODELS_CACHE.get("models") or []
    if now < cached_until and isinstance(cached_models, list):
        return [str(model) for model in cached_models if str(model).strip()]

    api_key = str(cfg.get("open_AI_api_key") or cfg.get("open_ai_api_key") or "").strip()
    if not api_key:
        return []
    models_url = str(cfg.get("open_ai_models_url_string") or "https://api.openai.com/v1/models").strip()
    try:
        async with worker_http_client(timeout=15.0, follow_redirects=True) as client:
            resp = await client.get(models_url, headers={"Authorization": f"Bearer {api_key}"})
        if resp.status_code != 200:
            return []
        data = resp.json()
    except Exception:
        return []
    model_ids = [
        str(item.get("id") or "").strip()
        for item in data.get("data", []) if isinstance(item, dict)
        if _rig_v2_is_openai_vision_model_id(str(item.get("id") or ""))
    ]
    model_ids = _rig_v2_sort_openai_model_ids(
        list(dict.fromkeys(model_ids)),
        str(cfg.get("open_ai_strong_vision_model_string") or ""),
    )
    RIG_V2_OPENAI_MODELS_CACHE["models"] = model_ids
    RIG_V2_OPENAI_MODELS_CACHE["expires_at"] = now + 300
    return model_ids


def _rig_v2_extract_vision_result(text: str, allowed: List[str]) -> Tuple[Optional[str], float]:
    assessment = extract_vision_assessment(text, allowed)
    animal = str(assessment.get("animal_type_string") or "").strip().lower()
    if animal not in allowed:
        return None, float(assessment.get("confidence_float") or 0.0)
    return animal, float(assessment.get("confidence_float") or 0.0)


def _rig_v2_extract_vision_assessment(text: str, allowed: List[str]) -> Dict[str, Any]:
    return extract_vision_assessment(text, allowed)


async def _rig_v2_discover_free_vision_models(cfg: Dict[str, Any], api_key: str) -> List[str]:
    now = time.time()
    cached_until = float(RIG_V2_DISCOVERED_MODELS_CACHE.get("expires_at") or 0.0)
    cached_models = RIG_V2_DISCOVERED_MODELS_CACHE.get("models") or []
    if now < cached_until and isinstance(cached_models, list):
        return [str(model) for model in cached_models if str(model).strip()]

    models_url = str(cfg.get("open_router_models_url_string") or "").strip()
    if not models_url:
        return []
    try:
        async with worker_http_client(timeout=10.0, follow_redirects=True) as client:
            resp = await client.get(
                models_url,
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "HTTP-Referer": (APP_URL or "https://autorig.online").rstrip("/"),
                    "X-Title": "AutoRig Rig V2",
                },
            )
        if resp.status_code != 200:
            return []
        data = resp.json()
    except Exception:
        return []
    out: List[str] = []
    for item in data.get("data", []) if isinstance(data, dict) else []:
        if not isinstance(item, dict):
            continue
        model_id = str(item.get("id") or "").strip()
        if not model_id or not model_id.endswith(":free"):
            continue
        haystack = json.dumps(item, ensure_ascii=False).lower()
        if "image" not in haystack and "vision" not in haystack:
            continue
        out.append(model_id)
    out = out[:24]
    RIG_V2_DISCOVERED_MODELS_CACHE["models"] = out
    RIG_V2_DISCOVERED_MODELS_CACHE["expires_at"] = now + 300
    return out


async def _rig_v2_call_openrouter_vision(
    *,
    cfg: Dict[str, Any],
    image_data_url: str,
    prompt_override: str = "",
) -> Dict[str, Any]:
    api_key = str(cfg.get("open_router_api_key") or cfg.get("open_router_free_key") or "").strip()
    if not api_key:
        raise HTTPException(status_code=500, detail="OpenRouter API key is not configured")
    api_url = str(cfg.get("open_router_api_url_string") or "").strip()
    if not api_url:
        raise HTTPException(status_code=500, detail="OpenRouter API URL is not configured")

    allowed = [
        str(x).strip().lower()
        for x in (cfg.get("allowed_animal_types_array") or RIG_V2_ALLOWED_ANIMAL_TYPES)
        if str(x).strip()
    ]
    prompt = _rig_v2_prompt_from_config(cfg, prompt_override)
    configured_models = [
        str(x).strip()
        for x in (cfg.get("open_router_free_vision_models_array") or [])
        if str(x).strip()
    ]
    discovered_models = await _rig_v2_discover_free_vision_models(cfg, api_key)
    models: List[str] = []
    for model in configured_models + discovered_models:
        if model not in models:
            models.append(model)
    if cfg.get("paid_llm_off_bool"):
        models = paid_llm.free_only(models)[:3]     # owner 2026-10-11: a non-:free id never goes out; 3 tries per call keep the daily allowance
    if not models:
        raise HTTPException(status_code=500, detail="No OpenRouter vision models configured or discovered")

    last_error = ""
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "HTTP-Referer": (APP_URL or "https://autorig.online").rstrip("/"),
        "X-Title": "AutoRig Rig V2",
    }
    for model in models:
        payload = {
            "model": model,
            "temperature": 0,
            "max_tokens": 160,
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": prompt},
                        {"type": "image_url", "image_url": {"url": image_data_url}},
                    ],
                }
            ],
        }
        if cfg.get("paid_llm_off_bool") and not paid_llm.openrouter_free_take():
            last_error = "OpenRouter free daily allowance spent"
            break
        try:
            async with worker_http_client(timeout=45.0, follow_redirects=True) as client:
                resp = await client.post(api_url, headers=headers, json=payload)
            if resp.status_code != 200:
                last_error = f"{model}: HTTP {resp.status_code} {resp.text[:240]}"
                if resp.status_code == 429:
                    return {
                        "success_bool": False,
                        "status_string": "vision_rate_limited",
                        "animal_type_string": "",
                        "model_used_string": model,
                        "error_string": last_error[:500],
                        "server_time_unix_int": _rig_v2_server_time(),
                    }
                continue
            data = resp.json()
            content = (
                data.get("choices", [{}])[0]
                .get("message", {})
                .get("content", "")
            )
            if isinstance(content, list):
                content = " ".join(
                    str(part.get("text") or part) if isinstance(part, dict) else str(part)
                    for part in content
                )
            assessment = _rig_v2_extract_vision_assessment(str(content), allowed)
            if assessment.get("success_bool"):
                return {
                    **assessment,
                    "model_used_string": model,
                    "server_time_unix_int": _rig_v2_server_time(),
                }
            last_error = f"{model}: response did not contain allowed animal_type"
        except Exception as e:
            last_error = f"{model}: {e}"
            continue
    return {
        "success_bool": False,
        "status_string": "vision_failed",
        "animal_type_string": "",
        "model_used_string": "",
        "error_string": last_error[:500],
        "server_time_unix_int": _rig_v2_server_time(),
    }


def _rig_v2_model_label(cfg: Dict[str, Any], model: str) -> str:
    return f"farm/{model}" if cfg.get("paid_llm_off_bool") else f"openai/{model}"


async def _rig_v2_call_openai_vision(
    *,
    cfg: Dict[str, Any],
    image_data_url: str,
    fallback_reason: str,
    view_id: str = "",
    prompt_override: str = "",
    model_override: str = "",
) -> Dict[str, Any]:
    api_key = str(cfg.get("open_AI_api_key") or cfg.get("open_ai_api_key") or "").strip()
    if not api_key:
        return {
            "success_bool": False,
            "status_string": "openai_fallback_not_configured",
            "animal_type_string": "",
            "model_used_string": "",
            "error_string": fallback_reason[:500],
            "server_time_unix_int": _rig_v2_server_time(),
        }
    api_url = str(cfg.get("open_ai_api_url_string") or "").strip()
    default_model = str(cfg.get("open_ai_vision_model_string") or "gpt-4o-mini").strip()
    strong_model = str(cfg.get("open_ai_strong_vision_model_string") or default_model).strip()
    model = (model_override or "").strip() or (strong_model if view_id == "top_side_45" else default_model)
    if len(model) > 160 or not re.match(r"^[A-Za-z0-9._:/-]+$", model):
        raise HTTPException(status_code=400, detail="Invalid open_ai_model_override_string")
    allowed = [
        str(x).strip().lower()
        for x in (cfg.get("allowed_animal_types_array") or RIG_V2_ALLOWED_ANIMAL_TYPES)
        if str(x).strip()
    ]
    prompt = _rig_v2_prompt_from_config(cfg, prompt_override)
    payload = {
        "model": model,
        "response_format": {"type": "json_object"},
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": prompt},
                    {"type": "image_url", "image_url": {"url": image_data_url, "detail": "low"}},
                ],
            }
        ],
    }
    if model.startswith(("gpt-5", "o3", "o4")):
        payload["max_completion_tokens"] = 256
    else:
        payload["temperature"] = 0
        payload["max_tokens"] = 160
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    try:
        async with worker_http_client(timeout=45.0, follow_redirects=True) as client:
            resp = await client.post(api_url, headers=headers, json=payload)
        if resp.status_code != 200:
            return {
                "success_bool": False,
                "status_string": "openai_fallback_failed",
                "animal_type_string": "",
                "model_used_string": model,
                "error_string": f"OpenRouter fallback reason: {fallback_reason[:220]}; OpenAI HTTP {resp.status_code} {resp.text[:220]}",
                "server_time_unix_int": _rig_v2_server_time(),
            }
        data = resp.json()
        content = (
            data.get("choices", [{}])[0]
            .get("message", {})
            .get("content", "")
        )
        if isinstance(content, list):
            content = " ".join(
                str(part.get("text") or part) if isinstance(part, dict) else str(part)
                for part in content
            )
        assessment = _rig_v2_extract_vision_assessment(str(content), allowed)
        if assessment.get("success_bool"):
            return {
                **assessment,
                "status_string": (
                    "unsupported"
                    if assessment.get("status_string") == "unsupported"
                    else ("ok" if cfg.get("paid_llm_off_bool") else "ok_openai_fallback")
                ),
                "model_used_string": _rig_v2_model_label(cfg, model),
                "view_id_string": view_id,
                "fallback_reason_string": fallback_reason[:500],
                "server_time_unix_int": _rig_v2_server_time(),
            }
        return {
            "success_bool": False,
            "status_string": "openai_fallback_invalid_response",
            "animal_type_string": "",
            "model_used_string": model,
            "error_string": f"OpenAI response did not contain allowed animal_type. OpenRouter fallback reason: {fallback_reason[:300]}",
            "server_time_unix_int": _rig_v2_server_time(),
        }
    except Exception as e:
        return {
            "success_bool": False,
            "status_string": "openai_fallback_failed",
            "animal_type_string": "",
            "model_used_string": model,
            "error_string": f"OpenRouter fallback reason: {fallback_reason[:220]}; OpenAI error: {e}",
            "server_time_unix_int": _rig_v2_server_time(),
        }




@app.get("/api/rig-v2/vision/animal-type")
async def api_rig_v2_vision_animal_type_docs():
    """GET mirror documenting the POST vision endpoint."""
    return {
        "status_string": "ok",
        "method_string": "POST",
        "url_string": "/api/rig-v2/vision/animal-type",
        "required_fields_array": ["image_jpg_base64_string"],
        "optional_fields_array": [
            "task_id_string",
            "view_id_string",
            "prompt_override_string",
            "force_openai_bool",
            "open_ai_model_override_string",
        ],
        "allowed_animal_types_array": RIG_V2_ALLOWED_ANIMAL_TYPES,
        "example_request_object": {
            "image_jpg_base64_string": "data:image/jpeg;base64,/9j/...",
            "task_id_string": "optional-task-id",
        },
        "example_response_object": {
            "success_bool": True,
            "status_string": "ok",
            "animal_type_string": "rabbit",
            "confidence_float": 0.86,
            "riggable_bool": True,
            "body_topology": "quadruped",
            "rejection_code": "",
            "model_used_string": "provider/model:free or openai/model",
            "server_time_unix_int": 0,
        },
        "server_time_unix_int": _rig_v2_server_time(),
    }


@app.get("/api/rig-v2/vision/config")
async def api_rig_v2_vision_config():
    """Expose editable prototype prompt and available OpenAI model IDs without exposing API keys."""
    cfg = _rig_v2_load_vision_config()
    models = await _rig_v2_list_openai_models(cfg)
    strong_model = str(cfg.get("open_ai_strong_vision_model_string") or "").strip()
    default_model = str(cfg.get("open_ai_vision_model_string") or "").strip()
    return {
        "success_bool": True,
        "status_string": "ok",
        "prompt_string": _rig_v2_prompt_from_config(cfg),
        "open_ai_models_array": models,
        "open_ai_default_model_string": default_model,
        "open_ai_strong_model_string": strong_model,
        "server_time_unix_int": _rig_v2_server_time(),
    }


@app.post("/api/rig-v2/vision/animal-type")
@limiter.limit("30/minute")
async def api_rig_v2_vision_animal_type(request: Request):
    """Classify a 512x512 JPEG render via OpenRouter, with OpenAI only as rate-limit fallback."""
    try:
        body = await request.json()
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON body")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON body must be an object")
    image_data_url = _rig_v2_normalize_image_data_url(
        str(body.get("image_jpg_base64_string") or "")
    )
    view_id = str(body.get("view_id_string") or "").strip()
    prompt_override = str(body.get("prompt_override_string") or "").strip()
    model_override = str(body.get("open_ai_model_override_string") or "").strip()
    force_openai = bool(body.get("force_openai_bool"))
    cfg = _rig_v2_load_vision_config()
    if force_openai:
        return await _rig_v2_call_openai_vision(
            cfg=cfg,
            image_data_url=image_data_url,
            fallback_reason="forced_openai_retry",
            view_id=view_id,
            prompt_override=prompt_override,
            model_override=model_override,
        )
    # Owner 2026-10-11: no paid LLM. OpenRouter FREE models first (low volume, quality-critical), the fleet's Qwen
    # behind the shim when they fail or the daily allowance is spent.
    try:
        openrouter_result = await _rig_v2_call_openrouter_vision(
            cfg=cfg,
            image_data_url=image_data_url,
            prompt_override=prompt_override,
        )
    except HTTPException:
        if not cfg.get("paid_llm_off_bool"):
            raise
        openrouter_result = {"success_bool": False, "status_string": "vision_failed",
                             "error_string": "OpenRouter free models are not configured"}
    if cfg.get("paid_llm_off_bool") and not openrouter_result.get("success_bool"):
        return await _rig_v2_call_openai_vision(
            cfg=cfg,
            image_data_url=image_data_url,
            fallback_reason="openrouter_free_failed: " + str(openrouter_result.get("error_string")
                                                              or openrouter_result.get("status_string") or ""),
            view_id=view_id,
            prompt_override=prompt_override,
            model_override=model_override,
        )
    if openrouter_result.get("status_string") == "vision_rate_limited":
        fallback_reason = str(openrouter_result.get("error_string") or openrouter_result.get("status_string") or "")
        return await _rig_v2_call_openai_vision(
            cfg=cfg,
            image_data_url=image_data_url,
            fallback_reason=fallback_reason,
            view_id=view_id,
            prompt_override=prompt_override,
            model_override=model_override,
        )
    return openrouter_result

@app.post("/api/rig-v2/vision/appearance")
@limiter.limit("20/minute")
async def api_rig_v2_vision_appearance(request: Request):
    """Hair, loose clothing, tail and pose of an uploaded model, from one sheet of views.

    Decides which rig pipeline to offer before the task exists: the simple rig,
    or the AI pipeline that animates hair and cloth. The upload page tiles the
    four side renders it already takes for the rig-type check into one picture.
    """
    import rig_appearance
    try:
        body = await request.json()
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON body")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON body must be an object")
    image_data_url = _rig_v2_normalize_image_data_url(str(body.get("image_jpg_base64_string") or ""))
    cfg = _rig_v2_load_vision_config()
    api_key = str(cfg.get("open_AI_api_key") or cfg.get("open_ai_api_key") or "").strip()
    api_url = str(cfg.get("open_ai_api_url_string") or "").strip()
    model = str(cfg.get("open_ai_strong_vision_model_string")
                or cfg.get("open_ai_vision_model_string") or "gpt-4o-mini").strip()
    if not api_key or not api_url:
        return {"success_bool": False, "status_string": "vision_not_configured",
                "server_time_unix_int": _rig_v2_server_time()}
    started = time.time()
    try:
        result = await rig_appearance.assess(api_url=api_url, api_key=api_key,
                                             model=model, image_data_url=image_data_url,
                                             lang=str(body.get("lang_string") or "en"))
    except Exception as exc:  # the page falls back to manual choice
        print(f"[rig-v2] appearance check failed: {exc}")
        return {"success_bool": False, "status_string": "vision_failed",
                "error_string": str(exc)[:300], "server_time_unix_int": _rig_v2_server_time()}
    return {"success_bool": True, "status_string": "ok", **result,
            "model_used_string": _rig_v2_model_label(cfg, model),
            "elapsed_seconds_float": round(time.time() - started, 2),
            "server_time_unix_int": _rig_v2_server_time()}


@app.post("/api/rig-v2/vision/appearance-depth")
@limiter.limit("6/minute")
async def api_rig_v2_vision_appearance_depth(request: Request):
    """Appearance of an untextured model, judged on a repaint of its Z-depth.

    Grey clay hides the difference between hair and a hood, a robe and a body.
    The page sends the model's front depth map; the farm paints a character
    over exactly that silhouette, and the painting is judged. Takes about a
    minute, so the page asks for it only when the model has no textures.
    """
    import rig_appearance
    from ai_vision_api import _decode_inline_image, _publish_inline_image
    try:
        body = await request.json()
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON body")
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="JSON body must be an object")
    depth = str(body.get("depth_png_base64_string") or "")
    if not depth:
        raise HTTPException(status_code=400, detail="depth_png_base64_string is required")
    cfg = _rig_v2_load_vision_config()
    api_key = str(cfg.get("open_AI_api_key") or cfg.get("open_ai_api_key") or "").strip()
    api_url = str(cfg.get("open_ai_api_url_string") or "").strip()
    model = str(cfg.get("open_ai_strong_vision_model_string")
                or cfg.get("open_ai_vision_model_string") or "gpt-4o-mini").strip()
    if not api_key or not api_url:
        return {"success_bool": False, "status_string": "vision_not_configured",
                "server_time_unix_int": _rig_v2_server_time()}
    started = time.time()
    try:
        async with worker_http_client() as client:
            depth_url = await _publish_inline_image(client, _decode_inline_image(depth))
        painted = await rig_appearance.paint_from_depth(
            site_base="http://127.0.0.1:8200", depth_url=depth_url)
        result = await rig_appearance.assess(
            api_url=api_url, api_key=api_key, model=model, image_data_url=painted,
            lang=str(body.get("lang_string") or "en"), front_only=True)
    except HTTPException:
        raise
    except Exception as exc:  # the page keeps the clay result
        print(f"[rig-v2] depth appearance check failed: {exc}")
        return {"success_bool": False, "status_string": "depth_check_failed",
                "error_string": str(exc)[:300], "server_time_unix_int": _rig_v2_server_time()}
    return {"success_bool": True, "status_string": "ok", **result,
            "painted_url_string": painted, "depth_url_string": depth_url,
            "model_used_string": _rig_v2_model_label(cfg, model),
            "elapsed_seconds_float": round(time.time() - started, 2),
            "server_time_unix_int": _rig_v2_server_time()}


@app.post("/api/task/{parent_task_id}/create-convert", response_model=TaskCreateResponse)
@limiter.limit(f"{RATE_LIMIT_TASKS_PER_MINUTE}/minute")
async def api_create_convert_from_rig_task(
    parent_task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """
    Start an Auto Convert task from a **completed** rig task.
    The server resolves the prepared GLB URL; clients must not pass arbitrary URLs.
    """
    via_api = bool(getattr(request.state, "auth_via_api_key", False))
    api_key_anon = getattr(request.state, "api_key_anon_id", None)
    if user:
        owner_type = "user"
        owner_id = user.email
    elif api_key_anon:
        owner_type = "anon"
        owner_id = api_key_anon
    else:
        anon_session = await get_anon_session(request, response, db)
        owner_type = "anon"
        owner_id = anon_session.anon_id

    parent = await get_task_by_id(db, parent_task_id)
    if not parent:
        raise HTTPException(status_code=404, detail="Task not found")

    anon_session = await get_anon_session(request, response, db)
    is_admin = bool(user and is_admin_email(user.email))
    is_owner = (
        (user and parent.owner_type == "user" and parent.owner_id == user.email)
        or (parent.owner_type == "anon" and parent.owner_id == anon_session.anon_id)
    )
    if not (is_owner or is_admin):
        raise HTTPException(status_code=403, detail="Not authorized to use this task")

    pk_parent = getattr(parent, "pipeline_kind", None) or "rig"
    if pk_parent == "convert":
        raise HTTPException(
            status_code=400,
            detail="Auto Convert can only be started from a rig task",
        )

    if parent.status != "done":
        raise HTTPException(
            status_code=400,
            detail="Rig task must be completed before starting Auto Convert",
        )

    prepared_url = resolve_prepared_glb_source_url(parent)
    if not prepared_url:
        raise HTTPException(
            status_code=400,
            detail="Prepared GLB is not available for this task",
        )

    await ensure_request_disk_headroom(db, context="convert_from_rig")

    task, error = await create_conversion_task(
        db,
        prepared_url,
        "t_pose",
        owner_type,
        owner_id,
        created_via_api=via_api,
        pipeline_kind="convert",
        input_bytes=getattr(parent, "input_bytes", None),
    )

    if error == "classic_pipeline_off" and not task:
        from user_language import user_error_detail
        raise HTTPException(status_code=409, detail=user_error_detail("classic_pipeline_off"))
    if error and not task:
        raise HTTPException(status_code=500, detail=error)

    wake_task_scheduler()

    await db.refresh(task)

    return TaskCreateResponse(
        task_id=task.id,
        status=task.status,
        message=error,
    )


# =============================================================================
# Gumroad (Payments)
# =============================================================================
@app.api_route("/api-gumroad", methods=["GET", "HEAD", "OPTIONS"])
@app.api_route("/webhook/gumroad", methods=["GET", "HEAD", "OPTIONS"])
@app.api_route("/gumroad", methods=["GET", "HEAD", "OPTIONS"])
@app.api_route("/gumroad/ping", methods=["GET", "HEAD", "OPTIONS"])
async def api_gumroad_ping_check():
    """Gumroad URL validation check (responds to GET/HEAD/OPTIONS for URL verification)"""
    return {"ok": True, "message": "Gumroad webhook endpoint ready"}


GUMROAD_PROXY_TARGET = "https://free3d.online/gumroad/ping"


def _normalize_gumroad_product_key(raw_value: str | None) -> str:
    value = (raw_value or "").strip()
    if not value:
        return ""
    try:
        parsed = urlparse(value)
        if parsed.scheme or parsed.netloc:
            path = (parsed.path or "").rstrip("/")
            if path:
                value = path.rsplit("/", 1)[-1]
    except Exception:
        pass
    return value.strip().lower()


def _gumroad_product_key_from_payload(product: str | None, product_name: str | None) -> str:
    product_key = _normalize_gumroad_product_key(product)
    if product_key in GUMROAD_PRODUCT_CREDITS:
        return product_key

    name = (product_name or "").strip().lower()
    if "autorig" not in name or "credit" not in name:
        return product_key
    if re.search(r"\b1000\b", name):
        return "autorig-1000"
    if re.search(r"\b100\b", name):
        return "autorig-100"
    if re.search(r"\b30\b", name):
        return "oneclick-30-credits"
    return product_key


def _gumroad_clean_email(value: Optional[str]) -> str:
    email = (str(value or "").strip()).lower()
    if not email or len(email) > 255:
        return ""
    if not re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email):
        return ""
    return email


def _gumroad_credit_target_email(parsed_form: Dict[str, Any]) -> str:
    for key in (
        "url_params[userid]",
        "userid",
        "user_id",
        "custom_fields[userid]",
        "custom_fields[user_id]",
    ):
        email = _gumroad_clean_email(parsed_form.get(key))
        if email:
            return email
    return _gumroad_clean_email(parsed_form.get("email")) or "unknown"


def _is_autorig_credit_product(product_key: str) -> bool:
    return (product_key or "").strip().lower() in AUTORIG_DONATION_PRODUCT_KEYS


@app.post("/api-gumroad")
@app.post("/webhook/gumroad")
@app.post("/gumroad")
@app.post("/gumroad/ping")
async def api_gumroad_ping(
    request: Request
):
    """
    Proxy-tunnel for Gumroad webhook.
    Accepts payload from Gumroad and forwards it AS-IS to free3d.online.
    Always returns 200 "ok" (fallback mode) to avoid Gumroad retries.
    """
    raw_body = await request.body()
    content_type = request.headers.get("content-type", "application/x-www-form-urlencoded")
    parsed_form = dict(parse_qsl(raw_body.decode("utf-8", errors="ignore"), keep_blank_values=True))

    sale_id = (parsed_form.get("sale_id") or "").strip()
    checkout_email = _gumroad_clean_email(parsed_form.get("email")) or "unknown"
    email = _gumroad_credit_target_email(parsed_form)
    product = (parsed_form.get("product_permalink") or parsed_form.get("permalink") or "").strip() or "unknown"
    product_name = (parsed_form.get("product_name") or "").strip() or None
    price_raw = (parsed_form.get("price") or "").strip() or "0"
    is_test = str(parsed_form.get("test") or "").strip().lower() in {"1", "true", "yes", "on"}
    is_recurring_charge = str(parsed_form.get("is_recurring_charge") or "").strip().lower() in {"1", "true", "yes", "on"}
    refunded = str(parsed_form.get("refunded") or "").strip().lower() in {"1", "true", "yes", "on"}
    subscription_id = (parsed_form.get("subscription_id") or "").strip() or None
    license_key = (parsed_form.get("license_key") or "").strip() or None
    if not sale_id:
        sale_id = f"proxy-{hashlib.sha256(raw_body).hexdigest()[:16]}"

    try:
        price_cents = int(price_raw)
    except Exception:
        price_cents = 0

    product_key = _gumroad_product_key_from_payload(product, product_name)
    local_credits_added = 0
    is_plugin_product = _is_blender_plugin_product(product_key, product_name)
    known_product = (
        product_key in {str(k).strip().lower() for k in GUMROAD_PRODUCT_CREDITS.keys()}
        or is_plugin_product
    )
    should_notify_purchase = False
    # The monthly membership is not a credit pack: it gets its own branch below
    # and must never be paid out as credits.
    is_subscription_product = product_key in AUTORIG_SUBSCRIPTION_PRODUCT_KEYS

    if (
        _is_autorig_credit_product(product_key)
        and not is_subscription_product
        and email and email != "unknown"
    ):
        try:
            async with AsyncSessionLocal() as db:
                purchase = GumroadPurchase(
                    sale_id=sale_id,
                    email=email,
                    product_permalink=product_key,
                    product_name=product_name,
                    price=price_cents,
                    refunded=refunded,
                    is_recurring_charge=is_recurring_charge,
                    subscription_id=subscription_id,
                    license_key=license_key,
                    test=is_test,
                    raw_payload=raw_body.decode("utf-8", errors="ignore"),
                    credited=False,
                    credits_added=0,
                )
                db.add(purchase)
                try:
                    await db.flush()
                except IntegrityError:
                    await db.rollback()
                    purchase = None

                if purchase is not None:
                    credits_to_add = 0 if refunded else int(GUMROAD_PRODUCT_CREDITS.get(product_key, max(price_cents, 0)))
                    user_result = await db.execute(
                        select(User).where(func.lower(User.email) == email.lower())
                    )
                    user = user_result.scalar_one_or_none()
                    if user and credits_to_add > 0:
                        user.balance_credits = max(0, int(user.balance_credits or 0) + credits_to_add)
                        user.gumroad_email = checkout_email if checkout_email != "unknown" else email
                        purchase.credited = True
                        purchase.credits_added = credits_to_add
                        local_credits_added = credits_to_add
                        auto_unlock = await _try_auto_unlock_pending_checkout(db, user, sale_id)
                        if auto_unlock:
                            print(
                                f"[Gumroad] Checkout auto-unlock result sale={sale_id} "
                                f"status={auto_unlock.get('status')} task={auto_unlock.get('task_id')} "
                                f"credits_spent={auto_unlock.get('credits_spent')}",
                                flush=True,
                            )
                    await db.commit()
                    should_notify_purchase = True
        except Exception as e:
            print(f"[Gumroad] Local autorig crediting failed for {sale_id}: {e}", flush=True)

    if is_subscription_product and email and email != "unknown":
        # Every membership event (first sale, monthly renewal, cancellation,
        # refund) is stored in the ledger, then the ledger is replayed onto the
        # user with the same code that runs at login, so a buyer who is already
        # signed in gets the plan at once and one who signs up later gets it then.
        try:
            from auth import apply_pending_gumroad_credits

            async with AsyncSessionLocal() as db:
                purchase = GumroadPurchase(
                    sale_id=sale_id,
                    email=email,
                    product_permalink=product_key,
                    product_name=product_name,
                    price=price_cents,
                    refunded=refunded,
                    is_recurring_charge=is_recurring_charge,
                    subscription_id=subscription_id,
                    license_key=license_key,
                    test=is_test,
                    raw_payload=raw_body.decode("utf-8", errors="ignore"),
                    credited=False,
                    credits_added=0,
                )
                db.add(purchase)
                try:
                    await db.flush()
                except IntegrityError:
                    await db.rollback()
                    purchase = None
                if purchase is not None:
                    user_result = await db.execute(
                        select(User).where(func.lower(User.email) == email.lower())
                    )
                    user = user_result.scalar_one_or_none()
                    if user is None and subscription_id:
                        # Renewals carry no url_params[userid]: find the member
                        # by the membership id stored at the first sale.
                        user_result = await db.execute(
                            select(User).where(User.autorig_subscription_id == subscription_id)
                        )
                        user = user_result.scalars().first()
                    if user is None and checkout_email != "unknown":
                        user_result = await db.execute(
                            select(User).where(func.lower(User.gumroad_email) == checkout_email.lower())
                        )
                        user = user_result.scalars().first()
                    if user:
                        await apply_pending_gumroad_credits(db, user)
                        if checkout_email != "unknown":
                            user.gumroad_email = checkout_email
                        print(
                            f"[Gumroad] Subscription event sale={sale_id} user={email} "
                            f"status={user.autorig_subscription_status} "
                            f"until={user.autorig_subscription_period_end}",
                            flush=True,
                        )
                    await db.commit()
                    should_notify_purchase = True
        except Exception as e:
            print(f"[Gumroad] Subscription handling failed for {sale_id}: {e}", flush=True)

    if is_plugin_product:
        try:
            async with AsyncSessionLocal() as db:
                purchase = GumroadPurchase(
                    sale_id=sale_id,
                    email=email or "unknown",
                    product_permalink=product_key,
                    product_name=product_name,
                    price=price_cents,
                    refunded=refunded,
                    is_recurring_charge=is_recurring_charge,
                    subscription_id=subscription_id,
                    license_key=license_key,
                    test=is_test,
                    raw_payload=raw_body.decode("utf-8", errors="ignore"),
                    credited=False,
                    credits_added=0,
                )
                db.add(purchase)
                try:
                    await db.flush()
                    await db.commit()
                    should_notify_purchase = True
                except IntegrityError:
                    await db.rollback()
        except Exception as e:
            print(f"[Gumroad] Plugin purchase audit failed for {sale_id}: {e}", flush=True)

    if not should_notify_purchase:
        if known_product or price_cents > 0 or refunded or is_test:
            should_notify_purchase = True
        else:
            print(
                f"[GumroadProxy] Ignoring unknown zero-price webhook sale={sale_id} product={product!r}",
                flush=True,
            )

    from telegram_bot import broadcast_credits_purchased
    if should_notify_purchase:
        notice_kind = "plugin" if is_plugin_product else "credits"
        notice_price = _blender_plugin_price_label(product_key, price_cents) if is_plugin_product else str(price_raw)
        notice_package = (
            f"Blender Plugin ABCD {notice_price}" if is_plugin_product else _checkout_pack_label(product_key)
        )
        if is_subscription_product:
            notice_kind = "subscription"
            notice_package = "AutoRig Unlimited Monthly" + (" (renewal)" if is_recurring_charge else "")
        asyncio.create_task(
            broadcast_credits_purchased(
                credits=0 if (is_plugin_product or is_subscription_product) else (local_credits_added if local_credits_added > 0 else max(price_cents, 0)),
                price=notice_price,
                user_email=email,
                product=product_key or product,
                sale_id=sale_id,
                is_test=is_test,
                is_recurring_charge=is_recurring_charge,
                refunded=refunded,
                product_kind=notice_kind,
                package=notice_package,
            )
        )

    try:
        async with worker_http_client(timeout=10.0, follow_redirects=True) as client:
            upstream = await client.post(
                GUMROAD_PROXY_TARGET,
                content=raw_body,
                headers={"Content-Type": content_type},
            )
        if upstream.status_code != 200:
            print(f"[GumroadProxy] Upstream non-200: {upstream.status_code}", flush=True)
    except Exception as e:
        print(f"[GumroadProxy] Upstream request failed: {e}", flush=True)

    return Response(content="ok", media_type="text/plain")


def _task_prepared_glb_ready(task: Task) -> bool:
    """Whether either a private viewer GLB or the legacy prepared GLB is declared."""
    optimized_cache = GLB_CACHE_DIR / f"{task.id}_prepared_viewer.glb"
    optimized_cache_ready = optimized_cache.exists() and _validate_glb_file(optimized_cache)
    optimized_url_ready = bool(
        str(getattr(task, "viewer_prepared_glb_url", None) or "").strip()
    )
    legacy_ready = any(
        "_model_prepared.glb" in str(url or "").lower()
        for url in (task.ready_urls or [])
    )
    return bool(
        optimized_cache_ready
        or optimized_url_ready
        or legacy_ready
        or getattr(task, "fbx_glb_ready", False)
    )

def _downloadable_task_counts(
    task: Task,
    downloadable_output_urls: List[str],
    downloadable_ready_urls: List[str],
) -> Tuple[int, int]:
    """Return ready/total counts without preview-only viewer artifacts."""
    total_count = int(task.total_count or 0)
    ready_count = int(task.ready_count or 0)
    if task.output_urls:
        total_count = min(total_count, len(downloadable_output_urls))
    if task.ready_urls:
        ready_count = min(ready_count, len(downloadable_ready_urls))
    return ready_count, total_count


@app.get("/api/task/{task_id}", response_model=TaskStatusResponse)
async def api_get_task(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get task status and progress"""
    task = await get_task_by_id(db, task_id)
    
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Update progress if still processing, or check video for done tasks
    if not AUTORIG_MIGRATION_READ_ONLY and task.status == "processing":
        task = await update_task_progress(db, task)
    elif not AUTORIG_MIGRATION_READ_ONLY and task.status == "done" and not task.video_ready:
        # Check video availability for completed tasks
        task = await update_task_progress(db, task)

    if (
        not AUTORIG_MIGRATION_READ_ONLY
        and task.status == "done"
        and (
            not getattr(task, "viewer_prepared_glb_url", None)
            or not getattr(task, "viewer_animations_glb_url", None)
        )
    ):
        _schedule_viewer_artifact_reconciliation(task.id)

    if not AUTORIG_MIGRATION_READ_ONLY and _task_needs_poster_classification(task):
        _schedule_poster_recovery_throttled(task.id)
    
    # Find viewer HTML file (_100k .html)
    viewer_html_url = None
    if task.ready_urls:
        viewer_html_url = find_file_by_pattern(task.ready_urls, ".html", "100k")
    
    # Find quick download files
    quick_downloads = {}
    if task.ready_urls:
        # 3ds Max
        max_url = find_file_by_pattern(task.ready_urls, ".max", "100k")
        if max_url:
            quick_downloads["max"] = max_url
        
        # Maya
        maya_url = find_file_by_pattern(task.ready_urls, ".ma", "100k")
        if maya_url:
            quick_downloads["maya"] = maya_url
        
        # Cinema 4D
        c4d_url = find_file_by_pattern(task.ready_urls, ".c4d", "100k")
        if c4d_url:
            quick_downloads["cinema4d"] = c4d_url
        
        # Unity HDRP
        unity_hdrp_url = find_file_by_pattern(task.ready_urls, ".hdrp.unitypackage", "100k")
        if unity_hdrp_url:
            quick_downloads["unity_hdrp"] = unity_hdrp_url
        
        # Unity Standard (if different from HDRP)
        unity_url = find_file_by_pattern(task.ready_urls, ".unitypackage", "100k")
        if unity_url and unity_url != unity_hdrp_url:
            quick_downloads["unity"] = unity_url
        
        # Unreal Engine (FBX)
        unreal_url = find_file_by_pattern(task.ready_urls, ".fbx", "100k")
        if unreal_url:
            quick_downloads["unreal"] = unreal_url
    
    # prepared.glb ready if:
    # - _model_prepared.glb exists in ready_urls (worker uploaded it)
    # - OR for FBX tasks: fbx_glb_ready == True
    # NOTE: Removed fallback (guid is not None and status != 'created') as it
    # caused false positives - returned True before _model_prepared.glb actually exists
    prepared_glb_ready = _task_prepared_glb_ready(task)

    
    def _poster_llm_keywords_list() -> Optional[list]:
        raw = getattr(task, "poster_llm_keywords", None)
        if not raw:
            return None
        try:
            import json
            data = json.loads(raw)
            if isinstance(data, list):
                out = [str(x).strip() for x in data if str(x).strip()]
                return out or None
        except Exception:
            pass
        return None

    kw_list = _poster_llm_keywords_list()
    try:
        collection_tags = json.loads(getattr(task, "collection_tags", None) or "[]")
        if not isinstance(collection_tags, list):
            collection_tags = []
        collection_tags = [str(tag) for tag in collection_tags if str(tag).strip()]
    except Exception:
        collection_tags = []
    poster_free3d_query = build_free3d_similar_query(
        getattr(task, "poster_llm_title", None),
        kw_list,
    )

    rig_v2_animal_detection = None
    viewer_theme_selection = None
    try:
        settings = json.loads(task.viewer_settings or "{}")
        if isinstance(settings, dict):
            detection = settings.get("rig_v2_animal_detection")
            if isinstance(detection, dict):
                rig_v2_animal_detection = detection
            theme = settings.get("viewer_theme_selection")
            if isinstance(theme, dict):
                viewer_theme_selection = theme
    except Exception:
        rig_v2_animal_detection = None
        viewer_theme_selection = None

    def _task_response_animal_type(detection: Optional[dict]) -> Optional[str]:
        if not isinstance(detection, dict):
            return None
        for key in (
            "animal_type",
            "animal_type_string",
            "selected_type_string",
            "candidate_animal_type_string",
            "selected_animal_type",
            "selected_animal_type_string",
        ):
            value = str(detection.get(key) or "").strip().lower()
            if value:
                return value
        first_result = detection.get("first_result")
        if isinstance(first_result, dict):
            for key in ("animal_type", "animal_type_string"):
                value = str(first_result.get(key) or "").strip().lower()
                if value:
                    return value
        return None

    can_download_task = _can_download_task(task=task, user=user, request=request)
    is_admin_viewer = bool(user and is_admin_email(user.email))
    worker_api_for_response = (task.worker_api or None) if is_admin_viewer else None
    blueprint_skeleton_url, blueprint_rig_preview_url = await _resolve_task_blueprint_urls(task)
    response_video_ready = bool(task.video_ready or blueprint_rig_preview_url)
    response_video_url = blueprint_rig_preview_url or task.video_url
    if response_video_ready:
        preview_status = "ready"
        preview_error = None
    elif task.status in {"created", "processing"}:
        preview_status = "pending"
        preview_error = None
    else:
        preview_status = "unavailable"
        preview_error = "preview_artifact_unavailable" if task.status == "done" else None
    response_animal_type = _task_response_animal_type(rig_v2_animal_detection)
    timing_now = datetime.utcnow()
    timing_end = (
        task.updated_at
        if task.status in {"done", "error"} and task.updated_at
        else timing_now
    )
    processing_started_at = getattr(task, "processing_started_at", None)
    if processing_started_at:
        queue_wait_seconds = max(
            0,
            int((processing_started_at - task.created_at).total_seconds()),
        )
        processing_time_seconds = max(
            0,
            int((timing_end - processing_started_at).total_seconds()),
        )
    else:
        queue_wait_seconds = max(
            0,
            int((timing_end - task.created_at).total_seconds()),
        )
        processing_time_seconds = 0
    total_duration_seconds = max(
        0,
        int((timing_end - task.created_at).total_seconds()),
    )

    # Preview-only worker artifacts have dedicated public proxy endpoints. Their
    # upstream URLs must never become downloadable task inventory.
    downloadable_output_urls = [
        url for url in (task.output_urls or []) if not is_viewer_artifact_url(url)
    ]
    downloadable_ready_urls = [
        url for url in (task.ready_urls or []) if not is_viewer_artifact_url(url)
    ]
    downloadable_ready_count, downloadable_total_count = _downloadable_task_counts(
        task,
        downloadable_output_urls,
        downloadable_ready_urls,
    )
    from user_language import task_language_fields as _i18n_task_language

    _owner_lang = await _i18n_task_language(db, task)
    from subscription_access import user_has_active_subscription as _has_sub
    _is_admin_viewer = bool(user and is_admin_email(user.email))
    return TaskStatusResponse(
        owner_language=_owner_lang["owner_language"],
        owner_language_code=_owner_lang["owner_language_code"],
        task_id=task.id,
        is_public=task.is_public is not False,
        is_owner=bool(can_download_task),
        can_manage_visibility=bool(can_download_task) and (_is_admin_viewer or _has_sub(user)),
        status=task.status,
        progress=task.progress,
        ready_count=downloadable_ready_count,
        total_count=downloadable_total_count,
        output_urls=downloadable_output_urls if can_download_task else [],
        ready_urls=downloadable_ready_urls if can_download_task else [],
        video_ready=response_video_ready,
        video_url=response_video_url,
        preview_status=preview_status,
        preview_error=preview_error,
        artifact_cache_status=getattr(task, "artifact_cache_status", None),
        artifact_cache_file_count=int(getattr(task, "artifact_cache_file_count", 0) or 0),
        artifact_cache_bytes=int(getattr(task, "artifact_cache_bytes", 0) or 0),
        artifact_cache_full_until=getattr(task, "artifact_cache_full_until", None),
        artifact_cache_error=getattr(task, "artifact_cache_error", None),
        blueprint_skeleton_ready=bool(blueprint_skeleton_url),
        blueprint_skeleton_url=blueprint_skeleton_url,
        blueprint_rig_preview_ready=bool(blueprint_rig_preview_url),
        blueprint_rig_preview_url=blueprint_rig_preview_url,
        input_url=task.input_url if can_download_task else None,
        input_type=task.input_type,
        animal_type=response_animal_type,
        rig_type=response_animal_type,
        rig_v2_animal_detection=rig_v2_animal_detection,
        viewer_theme_selection=viewer_theme_selection,
        fbx_glb_output_url=task.fbx_glb_output_url if can_download_task else None,
        fbx_glb_model_name=task.fbx_glb_model_name,
        fbx_glb_ready=task.fbx_glb_ready,
        fbx_glb_error=task.fbx_glb_error,
        progress_page=task.progress_page if can_download_task else None,
        worker_api=worker_api_for_response,
        viewer_html_url=viewer_html_url if can_download_task else None,
        quick_downloads=(quick_downloads if quick_downloads else None) if can_download_task else None,
        prepared_glb_ready=prepared_glb_ready,
        error_message=task.error_message,
        guid=task.guid if can_download_task else None,
        content_rating=getattr(task, "content_rating", None),
        content_score=getattr(task, "content_score", None),
        content_classified_at=getattr(task, "content_classified_at", None),
        content_classifier_version=getattr(task, "content_classifier_version", None),
        poster_llm_title=getattr(task, "poster_llm_title", None),
        poster_llm_description=getattr(task, "poster_llm_description", None),
        poster_llm_keywords=kw_list,
        poster_llm_at=getattr(task, "poster_llm_at", None),
        collection_guid=getattr(task, "collection_guid", None),
        collection_title=getattr(task, "collection_title", None),
        collection_description=getattr(task, "collection_description", None),
        collection_tags=collection_tags,
        collection_index=getattr(task, "collection_index", None),
        collection_size=getattr(task, "collection_size", None),
        collection_member_title=getattr(task, "collection_member_title", None),
        poster_free3d_query=poster_free3d_query,
        created_at=task.created_at,
        updated_at=task.updated_at,
        queue_wait_seconds=queue_wait_seconds,
        processing_time_seconds=processing_time_seconds,
        total_duration_seconds=total_duration_seconds,
        pipeline=getattr(task, "pipeline_kind", None) or "rig",
        youtube_video_id=getattr(task, "youtube_video_id", None),
        youtube_upload_status=getattr(task, "youtube_upload_status", None),
    )


@app.get("/api/task/{task_id}/progress_log")
async def api_task_progress_log(
    task_id: str,
    full: Optional[int] = None,
    db: AsyncSession = Depends(get_db)
):
    """Get task progress log from worker"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Need guid and worker_api to fetch log
    if not task.guid or not task.worker_api:
        return {"available": False, "state": task.status}
    
    # Construct log URL on worker
    from workers import get_worker_base_url
    worker_base = get_worker_base_url(task.worker_api)
    log_url = f"{worker_base}/converter/glb/{task.guid}/{task.guid}_progress.txt"
    
    try:
        import httpx
        async with worker_http_client() as client:
            resp = await client.get(log_url, timeout=5.0)
            
            if resp.status_code == 404:
                # Log not created yet
                return {"available": False, "state": task.status}
            
            if resp.status_code != 200:
                return {"available": False, "state": task.status, "error": f"HTTP {resp.status_code}"}
            
            # Normalize line endings (Windows -> Unix)
            full_text = resp.text.replace('\r\n', '\n').replace('\r', '\n')
            lines = full_text.strip().split('\n') if full_text.strip() else []
            
            # Return last N lines as tail, full text if requested
            tail_count = 10
            tail_lines = lines[-tail_count:] if len(lines) > tail_count else lines
            
            return {
                "available": True,
                "state": task.status,
                "full_text": full_text if full else None,
                "tail_lines": tail_lines,
                "total_lines": len(lines),
                "truncated": len(lines) > tail_count and not full
            }
    except Exception as e:
        print(f"[Progress Log] Error fetching log for task {task_id}: {e}")
        return {"available": False, "state": task.status, "error": str(e)}


def _worker_file_totals(files: List[Dict[str, Any]]) -> Dict[str, int]:
    total_size = 0
    for item in files:
        try:
            size = int(item.get("size") or 0)
        except (TypeError, ValueError):
            size = 0
        if size > 0:
            total_size += size
    return {"file_count": len(files), "total_size": total_size}

@app.get("/api/task/{task_id}/worker_files")
async def api_task_worker_files(
    task_id: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get list of files from worker for this task"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)

    available, all_files, data, error = await _fetch_worker_model_files(task)
    if not available:
        return {"available": False, "files": [], "error": error} if error else {"available": False, "files": []}

    downloadable_files = [
        item
        for item in all_files
        if not is_viewer_artifact_url(str(item.get("url") or item.get("rel_path") or ""))
    ]
    return {
        "available": True,
        "exists": data.get("exists", False),
        "files": downloadable_files,
        "totals": _worker_file_totals(downloadable_files),
    }


def _animal_variant_filename(guid: str, animal_type: str, orientation: str, kind: str, *, is_primary: bool) -> str:
    if is_primary:
        if kind == "blend":
            return f"{guid}_rigged.blend"
        if kind == "fbx":
            return f"{guid}_all_animations_unity.fbx"
        if kind == "skeleton":
            return f"{guid}_skeleton.json"
    suffix = f"{animal_type}_{orientation}"
    if kind == "blend":
        return f"{guid}_{suffix}_rigged.blend"
    if kind == "fbx":
        return f"{guid}_{suffix}_all_animations_unity.fbx"
    if kind == "skeleton":
        return f"{guid}_{suffix}_skeleton.json"
    raise ValueError(f"Unknown animal variant kind: {kind}")


def _animal_variant_candidate_filenames(guid: str, animal_type: str, orientation: str, kind: str, *, is_primary: bool) -> List[str]:
    primary = _animal_variant_filename(guid, animal_type, orientation, kind, is_primary=is_primary)
    if not is_primary:
        return [primary]
    if kind == "blend":
        return [primary, f"{guid}_model_prepared_rigged.blend"]
    if kind == "fbx":
        return [primary, f"{guid}_all_animations.fbx"]
    return [primary]


def _animal_variant_public_url(task_id: str, animal_type: str, orientation: str, kind: str, *, preview: bool = False) -> str:
    a = quote(animal_type)
    o = quote(orientation)
    if preview:
        return f"/api/task/{task_id}/animal-variants/{a}/{o}/preview.fbx"
    if kind == "skeleton":
        return f"/api/task/{task_id}/animal-variants/{a}/{o}/skeleton.json"
    return f"/api/task/{task_id}/animal-variants/{a}/{o}/download/{quote(kind)}"


def _animal_variant_file_state(
    item: Optional[Dict[str, Any]],
    task_id: str,
    animal_type: str,
    orientation: str,
    kind: str,
) -> AnimalVariantFileState:
    if not item:
        return AnimalVariantFileState(ready=False)
    return AnimalVariantFileState(
        ready=True,
        url=_animal_variant_public_url(task_id, animal_type, orientation, kind),
        size=item.get("size") if isinstance(item.get("size"), int) else None,
        filename=str(item.get("name") or "") or None,
    )


async def _fetch_animal_variant_matrix(task: Task, file_map: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    matrix_item = file_map.get("animal_variant_matrix.json")
    candidate_urls: List[str] = []
    if matrix_item and matrix_item.get("url"):
        candidate_urls.append(str(matrix_item["url"]))

    worker_root, guid = _infer_worker_root_and_guid(task)
    if worker_root and guid:
        candidate_urls.append(f"{worker_root}/{guid}/logs/animal_variant_matrix.json")

    for url in dict.fromkeys(candidate_urls):
        try:
            async with worker_http_client(timeout=5.0, follow_redirects=True) as client:
                resp = await client.get(url)
            if resp.status_code != 200:
                continue
            payload = resp.json() if resp.content else {}
        except Exception:
            continue

        rows = payload.get("variants") if isinstance(payload, dict) else None
        if rows is None and isinstance(payload, list):
            rows = payload
        if not isinstance(rows, list):
            continue

        out: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            animal = str(row.get("animal_slug") or row.get("animal_type") or row.get("animal") or "").strip().lower()
            orientation = str(row.get("orientation") or row.get("direction") or "").strip().lower()
            suffix = str(row.get("suffix") or "").strip().lower()
            if (not animal or not orientation) and suffix:
                for known in ANIMAL_VARIANT_TYPES:
                    if suffix.startswith(f"{known}_"):
                        animal = known
                        orientation = suffix.rsplit("_", 1)[-1]
                        break
            if animal in ANIMAL_VARIANT_TYPES and orientation in ANIMAL_VARIANT_ORIENTATIONS:
                out[f"{animal}:{orientation}"] = row
        return out
    return {}


def _animal_animation_id(animal_type: str, orientation: str, action_name: str) -> str:
    action_key = _normalize_animation_key(action_name)
    return f"animal_{animal_type}_{orientation}_{action_key}"


def _parse_animal_animation_id(animation_id: str) -> Optional[Tuple[str, str, str]]:
    anim_id = _normalize_animation_key(animation_id)
    if not anim_id.startswith("animal_"):
        return None
    for animal_type in ANIMAL_VARIANT_TYPES:
        for orientation in ANIMAL_VARIANT_ORIENTATIONS:
            prefix = f"animal_{animal_type}_{orientation}_"
            if anim_id.startswith(prefix):
                action_key = anim_id[len(prefix):].strip("_")
                if action_key:
                    return animal_type, orientation, action_key
    return None


def _clean_animal_action_name(value: Any) -> Optional[str]:
    name = str(value or "").strip()
    if not name:
        return None
    if name.endswith("__LD_STAGE4_TUNED"):
        return None
    return name[:128]


def _extract_animal_variant_actions(row: Dict[str, Any], animal_type: str) -> List[str]:
    # Versioned library rows use canonical semantic IDs.  Do not fuzzy-match
    # worker action basenames: only exact IDs or aliases declared in taxonomy.
    if isinstance(row, dict) and row.get("animation_library_revision"):
        raw_ids = row.get("animation_clip_ids")
        if isinstance(raw_ids, list):
            canonical_ids = [canonical_animation_id(value, animal_type) for value in raw_ids]
            if canonical_ids == list(ANIMAL_CLIP_IDS):
                return list(ANIMAL_CLIP_IDS)
        try:
            declared_count = int(row.get("animation_clip_count"))
        except (TypeError, ValueError):
            declared_count = 0
        if declared_count == len(ANIMAL_CLIP_IDS):
            return list(ANIMAL_CLIP_IDS)

    candidates: List[Any] = []
    if isinstance(row, dict):
        stage4 = row.get("stage4_finalize")
        if isinstance(stage4, dict):
            for key in ("after_actions", "actions_after", "actions"):
                raw = stage4.get(key)
                if isinstance(raw, list):
                    candidates.extend(raw)
                    break
            if not candidates:
                raw_before = stage4.get("before_actions")
                if isinstance(raw_before, list):
                    candidates.extend(raw_before)
        for key in ("after_actions", "actions_after", "actions"):
            raw = row.get(key)
            if isinstance(raw, list):
                candidates.extend(raw)
                break

    actions: List[str] = []
    seen: Set[str] = set()
    for raw in candidates:
        clean = _clean_animal_action_name(raw)
        if not clean:
            continue
        key = _normalize_animation_key(clean)
        if not key or key in seen:
            continue
        seen.add(key)
        actions.append(clean)

    if not actions:
        label = animal_type.capitalize()
        actions.append(f"{label}_default")
    return actions


_PRIMARY_ANIMAL_ANIMATION_MANIFEST_MAX_BYTES = 256 * 1024
_PRIMARY_ANIMAL_ANIMATION_CLIP_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_. -]{0,127}$")
_EXACT_GUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)


def _animal_animation_artifact_stem(
    guid: str,
    animal_type: str,
    orientation: str,
    *,
    is_primary: bool,
) -> str:
    if is_primary:
        return guid
    return f"{guid}_{animal_type}_{orientation}"


def _select_exact_animal_animation_manifest(
    task: Task,
    files: List[Dict[str, Any]],
    animal_type: str,
    orientation: str,
) -> Optional[Tuple[str, str]]:
    """Select one root manifest with the exact GUID/variant filename.

    The worker file inventory is authoritative here.  Do not probe guessed URLs
    or accept nested/similarly named files: either one canonical root artifact
    is present or the catalog falls back to its legacy default action.
    """
    worker_root, inferred_guid = _infer_worker_root_and_guid(task)
    task_guid = str(task.guid or "").strip()
    selected_animal = _task_animal_type_from_settings(task)
    if (
        not worker_root
        or not inferred_guid
        or not task_guid
        or inferred_guid != task_guid
        or not _EXACT_GUID_RE.fullmatch(task_guid)
        or animal_type not in ANIMAL_VARIANT_TYPES
        or orientation not in ANIMAL_VARIANT_ORIENTATIONS
    ):
        return None

    is_primary = animal_type == selected_animal and orientation == "front"
    artifact_stem = _animal_animation_artifact_stem(
        task_guid,
        animal_type,
        orientation,
        is_primary=is_primary,
    )
    manifest_name = f"{artifact_stem}_all_animations.manifest.json"
    artifact_name = f"{artifact_stem}_all_animations.glb"
    expected_manifest_url = f"{worker_root.rstrip('/')}/{task_guid}/{manifest_name}"
    expected_artifact_url = f"{worker_root.rstrip('/')}/{task_guid}/{artifact_name}"

    exact_manifest_matches: List[Dict[str, Any]] = []
    exact_artifact_matches: List[Dict[str, Any]] = []
    for item in files:
        if not isinstance(item, dict):
            continue
        if str(item.get("folder") or "") != "root":
            continue
        size = item.get("size")
        if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
            continue
        item_name = str(item.get("name") or "")
        item_rel_path = str(item.get("rel_path") or "")
        item_url = str(item.get("url") or "")
        if (
            item_name == manifest_name
            and item_rel_path == manifest_name
            and item_url == expected_manifest_url
            and size <= _PRIMARY_ANIMAL_ANIMATION_MANIFEST_MAX_BYTES
        ):
            exact_manifest_matches.append(item)
        elif (
            item_name == artifact_name
            and item_rel_path == artifact_name
            and item_url == expected_artifact_url
        ):
            exact_artifact_matches.append(item)

    if len(exact_manifest_matches) != 1 or len(exact_artifact_matches) != 1:
        return None
    return expected_manifest_url, artifact_name


def _parse_exact_animal_animation_manifest(
    payload: Any,
    *,
    expected_artifact_name: str,
) -> List[str]:
    """Validate the worker's compact all-animations manifest fail closed."""
    if not isinstance(payload, dict):
        return []
    schema_version = payload.get("schema_version")
    if (
        isinstance(schema_version, bool)
        or not isinstance(schema_version, int)
        or schema_version != 1
        or payload.get("artifact_type") != "animal_all_animations_glb"
    ):
        return []
    if payload.get("artifact_file") != expected_artifact_name:
        return []

    exported = payload.get("exported_clip_names")
    clips = payload.get("clips")
    clip_count = payload.get("clip_count")
    if (
        not isinstance(exported, list)
        or not exported
        or len(exported) > 128
        or isinstance(clip_count, bool)
        or not isinstance(clip_count, int)
        or clip_count != len(exported)
        or not isinstance(clips, list)
        or len(clips) != len(exported)
    ):
        return []

    actions: List[str] = []
    normalized_names: Set[str] = set()
    for index, raw_name in enumerate(exported):
        if not isinstance(raw_name, str) or raw_name != raw_name.strip():
            return []
        if not _PRIMARY_ANIMAL_ANIMATION_CLIP_NAME_RE.fullmatch(raw_name):
            return []
        if raw_name.endswith("__LD_STAGE4_TUNED"):
            return []
        normalized = _normalize_animation_key(raw_name)
        if not normalized or normalized in normalized_names:
            return []
        clip = clips[index]
        if not isinstance(clip, dict) or clip.get("name") != raw_name:
            return []
        normalized_names.add(normalized)
        actions.append(raw_name)
    return actions


async def _fetch_exact_animal_animation_manifest_actions(
    task: Task,
    files: List[Dict[str, Any]],
    animal_type: str,
    orientation: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
) -> List[str]:
    selected = _select_exact_animal_animation_manifest(task, files, animal_type, orientation)
    if not selected:
        return []
    manifest_url, expected_artifact_name = selected
    owns_client = client is None
    if client is None:
        client = worker_http_client(timeout=5.0, follow_redirects=False)
    response = None
    try:
        request = client.build_request("GET", manifest_url)
        response = await client.send(request, stream=True, follow_redirects=False)
        if response.status_code != 200:
            return []
        raw_content_length = str(response.headers.get("content-length") or "").strip()
        if raw_content_length and (
            not raw_content_length.isdigit()
            or int(raw_content_length) <= 0
            or int(raw_content_length) > _PRIMARY_ANIMAL_ANIMATION_MANIFEST_MAX_BYTES
        ):
            return []

        body = bytearray()
        async for chunk in response.aiter_bytes(chunk_size=64 * 1024):
            if not chunk:
                continue
            remaining = (_PRIMARY_ANIMAL_ANIMATION_MANIFEST_MAX_BYTES + 1) - len(body)
            if remaining <= 0:
                return []
            body.extend(chunk[:remaining])
            if len(body) > _PRIMARY_ANIMAL_ANIMATION_MANIFEST_MAX_BYTES:
                return []
        if not body:
            return []
        payload = json.loads(body.decode("utf-8"))
    except Exception:
        return []
    finally:
        if response is not None:
            try:
                await response.aclose()
            except Exception:
                pass
        if owns_client:
            try:
                await client.aclose()
            except Exception:
                pass
    return _parse_exact_animal_animation_manifest(
        payload,
        expected_artifact_name=expected_artifact_name,
    )


async def _has_animal_animation_pack_purchase(
    db: AsyncSession,
    user: Optional[User],
    task_id: str,
    animal_type: str,
    orientation: str,
) -> bool:
    if not user:
        return False
    if await _has_full_task_download_purchase(db, user, task_id):
        return True
    result = await db.execute(
        select(TaskAnimalAnimationPackPurchase).where(
            TaskAnimalAnimationPackPurchase.task_id == task_id,
            TaskAnimalAnimationPackPurchase.user_email == user.email,
            TaskAnimalAnimationPackPurchase.animal_type == animal_type,
            TaskAnimalAnimationPackPurchase.orientation == orientation,
        )
    )
    return result.scalar_one_or_none() is not None


async def _build_animal_animation_catalog_response(
    task: Task,
    db: AsyncSession,
    user: Optional[User],
    animal_type: Optional[str] = None,
    orientation: Optional[str] = None,
) -> AnimationCatalogResponse:
    selected_animal = _task_animal_type_from_settings(task)
    normalized_animal = str(animal_type or selected_animal or "").strip().lower()
    normalized_orientation = str(orientation or "front").strip().lower()
    if normalized_animal not in ANIMAL_VARIANT_TYPES:
        raise HTTPException(status_code=400, detail="Invalid animal type")
    if normalized_orientation not in ANIMAL_VARIANT_ORIENTATIONS:
        raise HTTPException(status_code=400, detail="Invalid animal orientation")

    file_name: Optional[str] = None
    ready = False
    try:
        _source_url, file_name = await _resolve_animal_variant_source(
            task,
            normalized_animal,
            normalized_orientation,
            "fbx",
        )
        ready = True
    except HTTPException as exc:
        if exc.status_code not in (404,):
            raise

    available, files, _data, _error = await _fetch_worker_model_files(task)
    file_map: Dict[str, Dict[str, Any]] = {}
    if available:
        for item in files:
            name = str(item.get("name") or "").strip()
            if name:
                file_map[name.lower()] = item
    matrix = await _fetch_animal_variant_matrix(task, file_map)
    row = matrix.get(f"{normalized_animal}:{normalized_orientation}") or {}
    action_row = row
    if isinstance(row, dict) and row.get("animation_library_revision"):
        assignment = await activation_for_task(
            db,
            rig_type=normalized_animal,
            task_created_at=task.created_at,
        )
        try:
            if not assignment:
                raise AnimationLibraryError("No task library assignment", status_code=404)
            parse_matrix_animation_artifact(
                row,
                rig_type=normalized_animal,
                orientation=normalized_orientation,
                expected_revision=assignment[1].revision,
            )
        except AnimationLibraryError:
            # Do not backfill old tasks or advertise clips from a mismatched
            # matrix revision.  Preserve only the worker's legacy action list.
            action_row = dict(row)
            for key in (
                "animation_library_revision",
                "animation_clip_count",
                "animation_clip_ids",
            ):
                action_row.pop(key, None)
    if action_row:
        # A concrete matrix row remains authoritative, including its legacy
        # default behavior when the row does not declare action names.
        actions = _extract_animal_variant_actions(action_row, normalized_animal)
    else:
        actions = await _fetch_exact_animal_animation_manifest_actions(
            task,
            files if available else [],
            normalized_animal,
            normalized_orientation,
        )
        if not actions:
            actions = _extract_animal_variant_actions({}, normalized_animal)
    pack_purchased = await _has_animal_animation_pack_purchase(
        db,
        user,
        task.id,
        normalized_animal,
        normalized_orientation,
    )

    items: List[AnimationCatalogItem] = []
    purchased_ids: List[str] = []
    for action_name in actions:
        item_id = _animal_animation_id(normalized_animal, normalized_orientation, action_name)
        if pack_purchased:
            purchased_ids.append(item_id)
        items.append(AnimationCatalogItem(
            id=item_id,
            name=action_name,
            type="animal",
            type_label="Animal actions",
            tags=["animal", normalized_animal, normalized_orientation],
            credits=TASK_UNLOCK_CREDITS,
            format="fbx",
            available=ready,
            ready=ready,
            purchased=pack_purchased,
            file_name=file_name,
            preview_url=f"/api/task/{task.id}/animations/preview/{quote(item_id)}" if ready else None,
            download_url=(
                f"/api/task/{task.id}/animations/download-pack"
                f"?animal_type={quote(normalized_animal)}&orientation={quote(normalized_orientation)}"
            ) if ready else None,
            download_with_base_url=(
                f"/api/task/{task.id}/animations/download-pack"
                f"?animal_type={quote(normalized_animal)}&orientation={quote(normalized_orientation)}"
            ) if ready else None,
            source_kind="animal_variant_pack",
            animal_type=normalized_animal,
            orientation=normalized_orientation,
            action_name=action_name,
            download_scope="variant_pack",
            pack_credits=TASK_UNLOCK_CREDITS,
            pack_purchased=pack_purchased,
        ))

    return AnimationCatalogResponse(
        types=[{"id": "animal", "label": "Animal actions", "count": len(items)}],
        animations=items,
        purchased_all=pack_purchased,
        purchased_ids=sorted(purchased_ids),
        login_required=(user is None),
        user_credits=(user.balance_credits if user else 0),
        pricing={
            "single_animation_credits": TASK_UNLOCK_CREDITS,
            "all_animations_credits": TASK_UNLOCK_CREDITS,
            "animal_animation_pack_credits": TASK_UNLOCK_CREDITS,
            "task_unlock_credits": TASK_UNLOCK_CREDITS,
            "purchase_scope": "task",
            "animal_animation_pack_purchased": pack_purchased,
            "download_format": "fbx",
            "download_scope": "variant_pack",
            "animal_type": normalized_animal,
            "orientation": normalized_orientation,
            "animal_animation_pack_download_url": (
                f"/api/task/{task.id}/animations/download-pack"
                f"?animal_type={quote(normalized_animal)}&orientation={quote(normalized_orientation)}"
            ),
        },
    )


async def _purchase_animal_animation_pack(
    task: Task,
    db: AsyncSession,
    user: User,
    animal_type: Optional[str],
    orientation: Optional[str],
) -> AnimationPurchaseResponse:
    selected_animal = _task_animal_type_from_settings(task)
    normalized_animal = str(animal_type or selected_animal or "").strip().lower()
    normalized_orientation = str(orientation or "front").strip().lower()
    if normalized_animal not in ANIMAL_VARIANT_TYPES:
        raise HTTPException(status_code=400, detail="Invalid animal type")
    if normalized_orientation not in ANIMAL_VARIANT_ORIENTATIONS:
        raise HTTPException(status_code=400, detail="Invalid animal orientation")

    await _resolve_animal_variant_source(task, normalized_animal, normalized_orientation, "fbx")
    already = await _has_animal_animation_pack_purchase(
        db,
        user,
        task.id,
        normalized_animal,
        normalized_orientation,
    )
    if already:
        catalog = await _build_animal_animation_catalog_response(
            task,
            db,
            user,
            animal_type=normalized_animal,
            orientation=normalized_orientation,
        )
        return AnimationPurchaseResponse(
            success=True,
            purchased_animation_ids=sorted(catalog.purchased_ids),
            purchased_all=catalog.purchased_all,
            credits_remaining=user.balance_credits,
        )

    unlock = await _ensure_full_task_unlock(db, task, user)
    if unlock.get("status") == "insufficient_credits":
        raise HTTPException(status_code=402, detail="Insufficient credits")

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()

    catalog = await _build_animal_animation_catalog_response(
        task,
        db,
        user,
        animal_type=normalized_animal,
        orientation=normalized_orientation,
    )
    return AnimationPurchaseResponse(
        success=True,
        purchased_animation_ids=sorted(catalog.purchased_ids),
        purchased_all=catalog.purchased_all,
        credits_remaining=user.balance_credits,
    )


async def _fetch_animal_variant_progress_line(task: Task) -> Optional[str]:
    if not task.guid or not task.worker_api:
        return None
    from workers import get_worker_base_url
    worker_base = get_worker_base_url(task.worker_api)
    if not worker_base:
        return None
    log_url = f"{worker_base.rstrip('/')}/converter/glb/{task.guid}/{task.guid}_progress.txt"
    try:
        async with worker_http_client(timeout=5.0, follow_redirects=True) as client:
            resp = await client.get(log_url)
        if resp.status_code != 200:
            return None
        lines = [ln.strip() for ln in resp.text.replace("\r\n", "\n").replace("\r", "\n").split("\n") if ln.strip()]
    except Exception:
        return None
    for line in reversed(lines):
        if "Animal rigging variants" in line:
            return line[:500]
    return None


async def _build_animal_variants_response(
    task: Task,
    db: AsyncSession,
    user: Optional[User],
) -> AnimalRigVariantsResponse:
    selected_animal = _task_animal_type_from_settings(task)
    if not _is_animal_task(task) or not task.guid or not selected_animal:
        return AnimalRigVariantsResponse(
            available=False,
            task_id=task.id,
            current_animal_type=selected_animal,
            selected_animal_type=selected_animal,
            login_required=not bool(user),
            all_files_credits=_download_all_files_cost(task),
        )

    available, files, _data, _error = await _fetch_worker_model_files(task)
    file_map: Dict[str, Dict[str, Any]] = {}
    if available:
        for item in files:
            name = str(item.get("name") or "").strip()
            if name:
                file_map[name.lower()] = item

    matrix = await _fetch_animal_variant_matrix(task, file_map)
    progress_text = await _fetch_animal_variant_progress_line(task)
    purchased_all = await _has_full_task_download_purchase(db, user, task.id) if user else False
    task_library_assignments = await activations_for_task(db, task_created_at=task.created_at)

    variants: List[AnimalRigVariantItem] = []
    for animal_type in ANIMAL_VARIANT_TYPES:
        for orientation in ANIMAL_VARIANT_ORIENTATIONS:
            is_primary = animal_type == selected_animal and orientation == "front"
            blend_item = next((
                file_map.get(name.lower())
                for name in _animal_variant_candidate_filenames(task.guid, animal_type, orientation, "blend", is_primary=is_primary)
                if file_map.get(name.lower())
            ), None)
            fbx_item = next((
                file_map.get(name.lower())
                for name in _animal_variant_candidate_filenames(task.guid, animal_type, orientation, "fbx", is_primary=is_primary)
                if file_map.get(name.lower())
            ), None)
            skeleton_item = next((
                file_map.get(name.lower())
                for name in _animal_variant_candidate_filenames(task.guid, animal_type, orientation, "skeleton", is_primary=is_primary)
                if file_map.get(name.lower())
            ), None)

            row = matrix.get(f"{animal_type}:{orientation}") or {}
            matrix_status = str(row.get("status") or row.get("state") or "").strip().lower()
            error = str(row.get("error") or row.get("message") or "").strip() or None
            animation_meta = None
            assignment = task_library_assignments.get(animal_type)
            if assignment:
                try:
                    animation_meta = parse_matrix_animation_artifact(
                        row,
                        rig_type=animal_type,
                        orientation=orientation,
                        expected_revision=assignment[1].revision,
                    )
                except AnimationLibraryError:
                    animation_meta = None

            if blend_item and fbx_item:
                status = "ready"
            elif matrix_status in ("failed", "error", "skipped"):
                status = "skipped" if matrix_status == "skipped" else "failed"
            elif task.status == "done":
                status = "missing"
            else:
                status = "pending"

            variants.append(AnimalRigVariantItem(
                animal_type=animal_type,
                orientation=orientation,
                label=f"{animal_type} {orientation}",
                is_primary=is_primary,
                status=status,
                error=error,
                preview_url=_animal_variant_public_url(task.id, animal_type, orientation, "fbx", preview=True) if fbx_item else None,
                animation_manifest_url=(
                    f"/api/task/{task.id}/animation-manifest?rig_type={quote(animal_type)}&orientation={quote(orientation)}"
                    if animation_meta else None
                ),
                animation_glb_url=(
                    f"/api/task/{task.id}/animations.glb?rig_type={quote(animal_type)}&orientation={quote(orientation)}"
                    if animation_meta else None
                ),
                animation_library_revision=animation_meta.library_revision if animation_meta else None,
                animation_clip_count=animation_meta.animation_clip_count if animation_meta else None,
                animation_manifest_sha256=animation_meta.animation_manifest_sha256 if animation_meta else None,
                animation_glb_sha256=animation_meta.animation_glb_sha256 if animation_meta else None,
                blend=_animal_variant_file_state(blend_item, task.id, animal_type, orientation, "blend"),
                fbx=_animal_variant_file_state(fbx_item, task.id, animal_type, orientation, "fbx"),
                skeleton=_animal_variant_file_state(skeleton_item, task.id, animal_type, orientation, "skeleton"),
            ))

    return AnimalRigVariantsResponse(
        available=True,
        task_id=task.id,
        current_animal_type=selected_animal,
        selected_animal_type=selected_animal,
        selected_orientation="front",
        progress_text=progress_text,
        purchased_all=purchased_all,
        login_required=not bool(user),
        all_files_credits=_download_all_files_cost(task),
        variants=variants,
    )


@app.get("/api/task/{task_id}/animal-variants", response_model=AnimalRigVariantsResponse)
async def api_task_animal_variants(
    task_id: str,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    return await _build_animal_variants_response(task, db, user)


def _raise_animation_library_http_error(exc: AnimationLibraryError):
    raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc


@app.get("/api/admin/animation-libraries/taxonomy")
async def api_admin_animation_taxonomy(
    admin: User = Depends(require_admin),
):
    from animal_animation_library import TAXONOMY

    return TAXONOMY


@app.post("/api/admin/animation-libraries")
async def api_admin_create_animation_library(
    body: AnimationLibraryCreateRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        version = await create_library_version(db, body, admin_email=admin.email)
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    return serialize_library_version(version)


@app.get("/api/admin/animation-libraries")
async def api_admin_list_animation_libraries(
    rig_type: Optional[str] = None,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    query = select(AnimalAnimationLibraryVersion).order_by(
        AnimalAnimationLibraryVersion.rig_type.asc(),
        AnimalAnimationLibraryVersion.created_at.desc(),
    )
    if rig_type:
        normalized = str(rig_type).strip().lower()
        if normalized not in ANIMAL_VARIANT_TYPES:
            raise HTTPException(status_code=400, detail="Invalid animal rig type")
        query = query.where(AnimalAnimationLibraryVersion.rig_type == normalized)
    versions = list((await db.execute(query)).scalars().all())
    active_ids: Set[int] = set()
    active_result = await db.execute(
        select(AnimalAnimationLibraryActivation.library_version_id).where(
            AnimalAnimationLibraryActivation.deactivated_at.is_(None)
        )
    )
    active_ids = {int(row[0]) for row in active_result.all()}
    payload = []
    for version in versions:
        artifacts = list((await db.execute(
            select(AnimalAnimationLibraryArtifact).where(
                AnimalAnimationLibraryArtifact.library_version_id == version.id
            )
        )).scalars().all())
        approved_count = int((await db.execute(
            select(func.count(AnimalAnimationApprovedClip.id)).where(
                AnimalAnimationApprovedClip.library_version_id == version.id
            )
        )).scalar() or 0)
        payload.append(serialize_library_version(
            version,
            artifacts=artifacts,
            approved_clip_count=approved_count,
            active=version.id in active_ids,
        ))
    return {"libraries": payload, "total": len(payload)}


@app.get("/api/admin/animation-libraries/{rig_type}/{revision}")
async def api_admin_get_animation_library(
    rig_type: str,
    revision: str,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        version = await find_library_version(db, rig_type, revision)
        active = await current_animation_library_activation(db, version.rig_type)
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    artifacts = list((await db.execute(
        select(AnimalAnimationLibraryArtifact).where(
            AnimalAnimationLibraryArtifact.library_version_id == version.id
        )
    )).scalars().all())
    clips = list((await db.execute(
        select(AnimalAnimationApprovedClip)
        .where(AnimalAnimationApprovedClip.library_version_id == version.id)
        .order_by(AnimalAnimationApprovedClip.clip_order.asc())
    )).scalars().all())
    payload = serialize_library_version(
        version,
        artifacts=artifacts,
        approved_clip_count=len(clips),
        active=bool(active and active[1].id == version.id),
    )
    payload["approved_clips"] = [
        {
            "semantic_id": clip.semantic_id,
            "category": clip.category,
            "order": clip.clip_order,
            "loop": clip.loop,
            "duration": clip.duration,
            "fps": clip.fps,
            "start_pose_id": clip.start_pose_id,
            "end_pose_id": clip.end_pose_id,
            "root_motion_available": clip.root_motion_available,
            "qa_profile_revision": clip.qa_profile_revision,
            "candidate_id": clip.candidate_id,
            "fbx_url": clip.fbx_url,
            "fbx_sha256": clip.fbx_sha256,
            "metrics": json.loads(clip.metrics_json or "{}"),
            "provenance": json.loads(clip.provenance_json or "{}"),
            "approved_by": clip.approved_by,
            "approved_at": clip.approved_at,
        }
        for clip in clips
    ]
    return payload


@app.put("/api/admin/animation-libraries/{rig_type}/{revision}/artifacts/{orientation}")
async def api_admin_put_animation_library_artifact(
    rig_type: str,
    revision: str,
    orientation: str,
    body: AnimationLibraryArtifactPutRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        artifact = await put_library_artifact(
            db,
            rig_type=rig_type,
            revision=revision,
            orientation=orientation,
            request=body,
        )
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    return {
        "orientation": artifact.orientation,
        "manifest_sha256": artifact.manifest_sha256,
        "artifact_sha256": artifact.artifact_sha256,
        "animation_clip_count": artifact.animation_clip_count,
        "animation_glb_url": artifact.animation_glb_url,
        "package_zip_url": artifact.package_zip_url,
    }


@app.post("/api/admin/animation-libraries/{rig_type}/{revision}/activate")
async def api_admin_activate_animation_library(
    rig_type: str,
    revision: str,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        activation = await activate_library_version(
            db,
            rig_type=rig_type,
            revision=revision,
            admin_email=admin.email,
        )
        version = await find_library_version(db, rig_type, revision)
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    return {
        "rig_type": version.rig_type,
        "revision": version.revision,
        "activation_id": activation.id,
        "activated_at": activation.activated_at,
        "reason": activation.reason,
    }


@app.post("/api/admin/animation-libraries/{rig_type}/rollback")
async def api_admin_rollback_animation_library(
    rig_type: str,
    body: AnimationLibraryRollbackRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        activation = await rollback_library_version(
            db,
            rig_type=rig_type,
            target_revision=body.target_revision,
            admin_email=admin.email,
        )
        version_result = await db.execute(
            select(AnimalAnimationLibraryVersion).where(
                AnimalAnimationLibraryVersion.id == activation.library_version_id
            )
        )
        version = version_result.scalar_one()
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    return {
        "rig_type": version.rig_type,
        "revision": version.revision,
        "activation_id": activation.id,
        "activated_at": activation.activated_at,
        "reason": activation.reason,
    }


@app.post("/api/admin/animation-fitting/jobs")
async def api_admin_create_animation_fitting_job(
    body: AnimationFittingJobCreateRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    _require_feature_enabled(ANIMATION_FITTING_ENABLED, "Animation fitting")
    try:
        job = await create_fitting_job(db, body, admin_email=admin.email)
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    return serialize_fitting_job(job)


@app.get("/api/admin/animation-fitting/jobs")
async def api_admin_list_animation_fitting_jobs(
    rig_type: Optional[str] = None,
    semantic_id: Optional[str] = None,
    status: Optional[str] = None,
    limit: int = Query(default=100, ge=1, le=200),
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    _require_feature_enabled(ANIMATION_FITTING_ENABLED, "Animation fitting")
    query = select(AnimalAnimationFittingJob)
    if rig_type:
        normalized_rig = str(rig_type).strip().lower()
        if normalized_rig not in ANIMAL_VARIANT_TYPES:
            raise HTTPException(status_code=400, detail="Invalid animal rig type")
        query = query.where(AnimalAnimationFittingJob.rig_type == normalized_rig)
    if semantic_id:
        canonical = canonical_animation_id(semantic_id)
        if not canonical:
            raise HTTPException(status_code=400, detail="Invalid semantic animation ID")
        query = query.where(AnimalAnimationFittingJob.semantic_id == canonical)
    if status:
        query = query.where(AnimalAnimationFittingJob.status == str(status).strip().lower())
    jobs = list((await db.execute(
        query.order_by(AnimalAnimationFittingJob.created_at.desc()).limit(limit)
    )).scalars().all())
    return {"jobs": [serialize_fitting_job(job) for job in jobs], "total": len(jobs)}


@app.get("/api/admin/animation-fitting/jobs/{job_id}")
async def api_admin_get_animation_fitting_job(
    job_id: str,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    _require_feature_enabled(ANIMATION_FITTING_ENABLED, "Animation fitting")
    try:
        return await get_fitting_job_payload(db, job_id)
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)


@app.post("/api/admin/animation-fitting/jobs/{job_id}/candidates")
async def api_admin_add_animation_fitting_candidate(
    job_id: str,
    body: AnimationCandidateCreateRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    _require_feature_enabled(ANIMATION_FITTING_ENABLED, "Animation fitting")
    try:
        candidate = await add_fitting_candidate(db, job_id=job_id, request=body)
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    return serialize_candidate(candidate)


@app.post("/api/admin/animation-fitting/candidates/{candidate_id}/decision")
async def api_admin_decide_animation_fitting_candidate(
    candidate_id: str,
    body: AnimationCandidateDecisionRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    _require_feature_enabled(ANIMATION_FITTING_ENABLED, "Animation fitting")
    try:
        candidate = await decide_fitting_candidate(
            db,
            candidate_id=candidate_id,
            request=body,
            admin_email=admin.email,
        )
    except AnimationLibraryError as exc:
        _raise_animation_library_http_error(exc)
    return serialize_candidate(candidate)


async def _resolve_animal_variant_source(
    task: Task,
    animal_type: str,
    orientation: str,
    kind: str,
) -> Tuple[str, str]:
    animal_type = str(animal_type or "").strip().lower()
    orientation = str(orientation or "").strip().lower()
    kind = str(kind or "").strip().lower()
    if not _is_animal_task(task):
        raise HTTPException(status_code=404, detail="Animal variants are available for animal rig tasks only")
    if animal_type not in ANIMAL_VARIANT_TYPES or orientation not in ANIMAL_VARIANT_ORIENTATIONS or kind not in ("blend", "fbx", "skeleton"):
        raise HTTPException(status_code=400, detail="Invalid animal variant request")
    if not task.guid:
        raise HTTPException(status_code=404, detail="Variant files are not available yet")

    selected_animal = _task_animal_type_from_settings(task)
    is_primary = animal_type == selected_animal and orientation == "front"
    filenames = _animal_variant_candidate_filenames(task.guid, animal_type, orientation, kind, is_primary=is_primary)

    available, files, _data, _error = await _fetch_worker_model_files(task)
    if available:
        for item in files:
            item_name = str(item.get("name") or "").strip().lower()
            for filename in filenames:
                if item_name == filename.lower() and item.get("url"):
                    return str(item["url"]), filename

    worker_root, guid = _infer_worker_root_and_guid(task)
    if worker_root and guid:
        for filename in filenames:
            url = f"{worker_root}/{guid}/{filename}"
            if await _remote_file_exists(url):
                return url, filename

    raise HTTPException(status_code=404, detail="Variant file not available yet")


def _retryable_animal_variant_not_ready(detail: str) -> HTTPException:
    return HTTPException(
        status_code=503,
        detail=detail,
        headers={"Retry-After": "3", "Cache-Control": "no-store"},
    )


def _remote_file_snapshot_from_headers(
    status_code: int,
    headers: Any,
) -> Optional[Dict[str, Any]]:
    content_length: Optional[int] = None
    if status_code == 206:
        content_range = str(headers.get("content-range") or "")
        match = re.fullmatch(r"bytes\s+\d+-\d+/(\d+)", content_range, re.IGNORECASE)
        if match:
            content_length = int(match.group(1))
    elif status_code == 200:
        raw_length = str(headers.get("content-length") or "").strip()
        if raw_length.isdigit():
            content_length = int(raw_length)

    etag = str(headers.get("etag") or "").strip()
    last_modified = str(headers.get("last-modified") or "").strip()
    if not content_length or content_length <= 0 or not (etag or last_modified):
        return None
    return {
        "content_length": content_length,
        "etag": etag,
        "last_modified": last_modified,
    }


async def _read_remote_file_snapshot(client: httpx.AsyncClient, url: str) -> Optional[Dict[str, Any]]:
    response = await client.head(url)
    if response.status_code == 200:
        return _remote_file_snapshot_from_headers(response.status_code, response.headers)
    if response.status_code not in (405, 501):
        return None

    request = client.build_request("GET", url, headers={"Range": "bytes=0-0"})
    ranged = await client.send(request, stream=True)
    try:
        snapshot = _remote_file_snapshot_from_headers(ranged.status_code, ranged.headers)
        if not snapshot:
            return None
        first_byte = b""
        async for chunk in ranged.aiter_bytes(chunk_size=1):
            if chunk:
                first_byte = chunk
                break
        return snapshot if first_byte else None
    finally:
        await ranged.aclose()


async def _probe_stable_remote_file(
    url: str,
    *,
    client: Optional[httpx.AsyncClient] = None,
    stability_delay_seconds: float = 1.0,
) -> Optional[Dict[str, Any]]:
    """Reject an obvious write race; two samples do not prove publication completeness."""
    owns_client = client is None
    if client is None:
        client = worker_http_client(
            timeout=httpx.Timeout(connect=5.0, read=10.0, write=5.0, pool=5.0),
            follow_redirects=False,
        )
    try:
        first = await _read_remote_file_snapshot(client, url)
        if not first:
            return None
        if stability_delay_seconds > 0:
            await asyncio.sleep(min(stability_delay_seconds, 1.0))
        second = await _read_remote_file_snapshot(client, url)
        if not second or second != first:
            return None
        return first
    except Exception:
        return None
    finally:
        if owns_client:
            await client.aclose()


@app.get("/api/task/{task_id}/animal-variants/{animal_type}/{orientation}/preview.fbx")
async def api_animal_variant_preview_fbx(
    task_id: str,
    animal_type: str,
    orientation: str,
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    source_url, filename = await _resolve_animal_variant_source(task, animal_type, orientation, "fbx")
    return await _proxy_model_file(source_url, filename, as_attachment=False)


@app.get("/api/task/{task_id}/animal-variants/{animal_type}/{orientation}/skeleton.json")
async def api_animal_variant_skeleton(
    task_id: str,
    animal_type: str,
    orientation: str,
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    source_url, filename = await _resolve_animal_variant_source(task, animal_type, orientation, "skeleton")
    return await _proxy_model_file(source_url, filename, as_attachment=False)


@app.get("/api/task/{task_id}/animal-variants/{animal_type}/{orientation}/download/{kind}")
async def api_animal_variant_download(
    task_id: str,
    animal_type: str,
    orientation: str,
    kind: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)
    kind = str(kind or "").strip().lower()
    if kind not in ("blend", "fbx"):
        raise HTTPException(status_code=400, detail="Unsupported variant download kind")
    source_url, filename = await _resolve_animal_variant_source(task, animal_type, orientation, kind)
    stable_snapshot: Optional[Dict[str, Any]] = None
    if kind == "blend":
        stable_snapshot = await _probe_stable_remote_file(source_url)
        if not stable_snapshot:
            raise _retryable_animal_variant_not_ready(
                "Variant Blend is still being written; retry the same download shortly"
            )
        return await _proxy_model_file(
            source_url,
            filename,
            as_attachment=True,
            required_snapshot=stable_snapshot,
        )
    return await _proxy_model_file(source_url, filename, as_attachment=True)


async def _animal_animation_pack_download_response(
    task: Task,
    user: Optional[User],
    request: Request,
    db: AsyncSession,
    animal_type: str,
    orientation: str,
):
    _require_task_download_access(task=task, user=user, request=request)

    animal_type = str(animal_type or "").strip().lower()
    orientation = str(orientation or "").strip().lower()
    if animal_type not in ANIMAL_VARIANT_TYPES:
        raise HTTPException(status_code=400, detail="Invalid animal type")
    if orientation not in ANIMAL_VARIANT_ORIENTATIONS:
        raise HTTPException(status_code=400, detail="Invalid animal orientation")

    source_url, filename = await _resolve_animal_variant_source(task, animal_type, orientation, "fbx")
    fbx_bytes = await _download_worker_file_bytes(
        source_url,
        "Animal animation pack FBX",
        max_bytes=250 * 1024 * 1024,
    )

    safe_variant = re.sub(r"[^a-zA-Z0-9_.-]+", "_", f"{animal_type}_{orientation}").strip("_")
    zip_path = Path(tempfile.gettempdir()) / f"autorig_{task.id}_{safe_variant}_animal_animations_{uuid.uuid4().hex}.zip"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, fbx_bytes)
        zf.writestr(
            "README.txt",
            (
                "This animal animation pack contains one rigged FBX file.\n\n"
                "The FBX includes the selected animal variant rig and all animation clips generated by AutoRig.online for this variant.\n"
                "Use the animation/action list inside your DCC or game engine to select the clip you need.\n"
                "Blend files and full task archives remain separate downloads.\n"
            ),
        )

    if task.ga_client_id:
        asyncio.create_task(send_ga4_event(
            task.ga_client_id,
            "animal_animation_pack_downloaded",
            {
                "task_id": task.id,
                "animal_type": animal_type,
                "orientation": orientation,
                "filename": filename,
            },
        ))

    bundle_name = f"{task.id}_{safe_variant}_animal_animations.zip"
    return FileResponse(
        zip_path,
        media_type="application/zip",
        filename=bundle_name,
        headers={"Cache-Control": "private, max-age=0"},
        background=BackgroundTask(lambda: zip_path.unlink(missing_ok=True)),
    )


@app.get("/api/task/{task_id}/animations/download-pack")
async def api_download_animal_animation_pack(
    task_id: str,
    animal_type: str,
    request: Request,
    orientation: str = "front",
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    if not _is_animal_task(task):
        raise HTTPException(status_code=404, detail="Animal animation packs are available for animal rig tasks only")
    return await _animal_animation_pack_download_response(task, user, request, db, animal_type, orientation)


@app.post("/api/task/{task_id}/retry", response_model=TaskCreateResponse)
async def api_retry_task(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Retry a stuck task (only if older than 2 hours and not done)"""
    from datetime import timedelta
    
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Check if task is owned by current user
    anon_session = await get_anon_session(request, response, db)
    is_owner = (
        (user and task.owner_type == "user" and task.owner_id == user.email) or
        (task.owner_type == "anon" and task.owner_id == anon_session.anon_id)
    )
    
    if not is_owner:
        raise HTTPException(status_code=403, detail="Not authorized to retry this task")
    if str(getattr(task, "pipeline_kind", "") or "") == "v3":
        from v3_runtime_mount import v3_retry

        await v3_retry(db, task)
        return TaskCreateResponse(task_id=task.id, status=task.status, message=None)
    
    # Check if task is eligible for retry
    if task.status == "done":
        raise HTTPException(status_code=400, detail="Task already completed")
    
    task_age = datetime.utcnow() - task.created_at
    if task_age < timedelta(hours=2):
        remaining = timedelta(hours=2) - task_age
        minutes = int(remaining.total_seconds() / 60)
        raise HTTPException(
            status_code=400, 
            detail=f"Task is too recent. Retry available in {minutes} minutes."
        )
    
    # Re-send to worker
    if not task.input_url:
        raise HTTPException(status_code=400, detail="No input URL to retry")
    
    # Downloads · V3: with the classic converter closed to new tasks, a retry of a classic task
    # enters the V3 conveyor with the same uploaded file.
    from v3_intake import classic_new_tasks_enabled as _classic_on

    if not _classic_on():
        from v3_intake import V3IntakeError, admit_upload as _v3_admit_upload, local_upload_path
        from user_language import user_error_detail

        v3_source = local_upload_path(task.input_url)
        if v3_source is None:
            raise HTTPException(status_code=409, detail=user_error_detail("classic_pipeline_off"))
        try:
            new_task = await _v3_admit_upload(
                db, path=v3_source, original_url=task.input_url, filename=v3_source.name,
                owner_type=task.owner_type, owner_id=task.owner_id, origin="retry",
                created_via_api=bool(getattr(task, "created_via_api", False)),
                requested_intent="convert" if (task.pipeline_kind or "rig") == "convert" else "rig",
                input_type=task.input_type or "t_pose", input_bytes=getattr(task, "input_bytes", None),
            )
        except V3IntakeError as exc:
            raise HTTPException(status_code=422, detail={"code": exc.code, "message": exc.detail})
        task.status = "error"
        task.error_message = f"Retried as V3 task {new_task.id}"
        await db.commit()
        return TaskCreateResponse(task_id=new_task.id, status=new_task.status, message="Task resubmitted successfully")

    # Create new task (don't deduct credits - it's a retry)
    new_task, error = await create_conversion_task(
        db,
        task.input_url,
        task.input_type or "t_pose",
        task.owner_type,
        task.owner_id,
        pipeline_kind=getattr(task, "pipeline_kind", None) or "rig",
        input_bytes=getattr(task, "input_bytes", None),
    )
    
    if error == "classic_pipeline_off" and not new_task:
        from user_language import user_error_detail
        raise HTTPException(status_code=409, detail=user_error_detail("classic_pipeline_off"))
    if error and not new_task:
        raise HTTPException(status_code=500, detail=error)
    
    # Mark old task as error
    task.status = "error"
    task.error_message = f"Retried as task {new_task.id}"
    await db.commit()
    
    return TaskCreateResponse(
        task_id=new_task.id,
        status=new_task.status,
        message="Task resubmitted successfully"
    )


@app.post("/api/task/{task_id}/restart", response_model=TaskCreateResponse)
async def api_restart_task(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Restart task with the same task_id (available after 1 minute)"""
    from datetime import timedelta
    from workers import select_best_worker, send_task_to_worker

    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    # Check ownership
    anon_session = await get_anon_session(request, response, db)
    is_admin = bool(user and is_admin_email(user.email))
    is_owner = (
        (user and task.owner_type == "user" and task.owner_id == user.email) or
        (task.owner_type == "anon" and task.owner_id == anon_session.anon_id)
    )
    if not (is_owner or is_admin):
        raise HTTPException(status_code=403, detail="Not authorized to restart this task")

    if str(getattr(task, "pipeline_kind", "") or "") == "v3":
        from v3_runtime_mount import v3_retry

        await v3_retry(db, task)
        return TaskCreateResponse(task_id=task.id, status=task.status, message=None)

    # Age gate: 1 minute
    task_age = datetime.utcnow() - task.created_at
    min_age = timedelta(minutes=1)
    if task_age < min_age:
        remaining = min_age - task_age
        minutes = int(remaining.total_seconds() / 60)
        raise HTTPException(
            status_code=400,
            detail=f"Task is too recent. Restart available in {minutes} minutes."
        )

    if not task.input_url:
        raise HTTPException(status_code=400, detail="No input URL to restart")

    restart_body_data: Dict[str, Any] = {}
    try:
        body = await request.body()
        if body:
            import json as json_module
            parsed_body = json_module.loads(body)
            if isinstance(parsed_body, dict):
                restart_body_data = parsed_body
    except Exception as e:
        print(f"[Restart] Could not parse body: {e}")

    animal_allowed = [x for x in RIG_V2_ALLOWED_ANIMAL_TYPES if x != "humanoid"]
    requested_rig_key = str(
        restart_body_data.get("rig_type")
        or restart_body_data.get("animal_type")
        or restart_body_data.get("input_type")
        or ""
    ).strip().lower()
    if requested_rig_key in ("human", "character", "humanoid", "t_pose", "t-pose"):
        task.input_type = "t_pose"
        restart_animal_type = None
        restart_worker_mode = None
    elif requested_rig_key in animal_allowed:
        task.input_type = "animal"
        restart_animal_type = requested_rig_key
        restart_worker_mode = str(restart_body_data.get("mode") or "only_rig").strip() or "only_rig"
    elif str(restart_body_data.get("input_type") or "").strip().lower() == "animal":
        restart_animal_type = str(restart_body_data.get("animal_type") or "").strip().lower()
        if restart_animal_type not in animal_allowed:
            raise HTTPException(status_code=400, detail="animal_type is required for animal rig restart")
        task.input_type = "animal"
        restart_worker_mode = str(restart_body_data.get("mode") or "only_rig").strip() or "only_rig"
    else:
        restart_animal_type = None
        restart_worker_mode = None

    if not restart_animal_type and str(task.input_type or "").strip().lower() == "animal":
        try:
            settings_for_animal = json.loads(task.viewer_settings or "{}")
            detection_for_animal = settings_for_animal.get("rig_v2_animal_detection") if isinstance(settings_for_animal, dict) else None
            if isinstance(detection_for_animal, dict):
                candidate = str(
                    detection_for_animal.get("animal_type")
                    or detection_for_animal.get("animal_type_string")
                    or detection_for_animal.get("candidate_animal_type_string")
                    or ""
                ).strip().lower()
                if candidate in animal_allowed:
                    restart_animal_type = candidate
                    restart_worker_mode = str(detection_for_animal.get("mode") or "only_rig").strip() or "only_rig"
        except Exception as e:
            print(f"[Restart] Could not read existing animal metadata: {e}")
        if not restart_animal_type:
            raise HTTPException(status_code=400, detail="animal_type is required for animal rig restart")

    if restart_body_data.get("rig_v2_manual_selection") or restart_animal_type:
        try:
            settings = json.loads(task.viewer_settings or "{}")
            if not isinstance(settings, dict):
                settings = {}
        except Exception:
            settings = {}
        if restart_animal_type:
            existing_detection = settings.get("rig_v2_animal_detection")
            if not isinstance(existing_detection, dict):
                existing_detection = {}
            detected_type_before_restart = detected_animal_type(existing_detection)
            admin_experimental_override = bool(
                is_admin
                and restart_body_data.get("experimental_admin_override_bool") is True
            )
            if (
                detected_type_before_restart
                and restart_animal_type != detected_type_before_restart
                and not admin_experimental_override
            ):
                raise HTTPException(
                    status_code=422,
                    detail={
                        "code": "animal_preset_override_rejected",
                        "message": "The selected animal preset does not match the accepted AI classification.",
                        "detected_animal_type": detected_type_before_restart,
                        "selected_animal_type": restart_animal_type,
                    },
                )
            updated_detection = {
                **existing_detection,
                "type": "animal",
                "animal_type": restart_animal_type,
                "animal_type_string": restart_animal_type,
                "mode": restart_worker_mode or "only_rig",
                "source": "manual_task_restart",
                "manual_selection": True,
                "user_selected_bool": True,
            }
            if admin_experimental_override:
                updated_detection.update({
                    "experimental_admin_override_bool": True,
                    "animal_decision_accepted_bool": True,
                    "riggable_bool": True,
                })
            restart_body_topology = str(updated_detection.get("body_topology") or "").strip()
            if (
                not admin_experimental_override
                and not animal_preset_topology_compatible(
                    restart_body_topology,
                    restart_animal_type,
                )
            ):
                raise HTTPException(
                    status_code=422,
                    detail={
                        "code": "animal_preset_topology_mismatch",
                        "message": "The detected body topology is incompatible with the selected animal preset.",
                        "body_topology": restart_body_topology or "unknown",
                        "selected_animal_type": restart_animal_type,
                    },
                )
            if not animal_detection_accepted(updated_detection):
                raise HTTPException(
                    status_code=422,
                    detail={
                        "code": animal_rejection_code(updated_detection),
                        "message": "The model was rejected for automatic animal rigging before queue submission.",
                        "riggable_bool": False,
                        "body_topology": str(updated_detection.get("body_topology") or "unknown"),
                    },
                )
            settings["rig_v2_animal_detection"] = updated_detection
        else:
            existing_detection = settings.get("rig_v2_animal_detection")
            if isinstance(existing_detection, dict):
                settings["rig_v2_animal_detection"] = {
                    **existing_detection,
                    "type": "humanoid",
                    "animal_type": "",
                    "animal_type_string": "",
                    "mode": "t_pose",
                    "source": "manual_task_restart",
                    "accepted": True,
                    "manual_selection": True,
                    "user_selected_bool": True,
                }
        task.viewer_settings = json.dumps(settings, ensure_ascii=False)

    # Increment version (restart_count)
    task.restart_count = (task.restart_count or 0) + 1

    # Reset fields (keep id/owner/input)
    task.worker_api = None
    task.worker_task_id = None
    task.progress_page = None
    task.guid = None
    task.processing_started_at = None
    task.source_attempt_count = 0
    task.source_next_retry_at = None
    task.output_urls = []
    task.ready_urls = []
    task.ready_count = 0
    task.total_count = 0
    task.status = "created"
    task.error_message = None
    task.video_url = None
    task.video_ready = False

    # Reset FBX->GLB state
    task.fbx_glb_output_url = None
    task.fbx_glb_model_name = None
    task.fbx_glb_ready = False
    task.fbx_glb_error = None
    task.viewer_prepared_glb_url = None
    task.viewer_animations_glb_url = None
    
    # Clear ALL local caches for this task (so fresh files are downloaded)
    try:
        import pathlib
        import shutil
        static_dir = pathlib.Path(__file__).parent.parent / "static"
        
        # 1. Clear GLB cache (prepared.glb, animations.glb)
        glb_cache = static_dir / "glb_cache"
        for cache_file in glb_cache.glob(f"{task_id}_*"):
            cache_file.unlink()
            print(f"[Restart] Deleted cached GLB: {cache_file.name}")
        
        # 2. Clear task files cache (downloads: videos, zips, individual files)
        task_cache = static_dir / "tasks" / task_id
        if task_cache.exists():
            shutil.rmtree(task_cache)
            print(f"[Restart] Deleted task cache folder: {task_cache.name}")
            
    except Exception as e:
        print(f"[Restart] Failed to clear caches: {e}")

    await db.commit()
    await db.refresh(task)

    # Start pipeline for the same task_id without blocking on FBX pre-conversion.
    worker_url = await select_best_worker(db=db)
    if not worker_url:
        raise HTTPException(status_code=500, detail="No workers available")

    task.worker_api = worker_url
    task.status = "processing"

    pk_restart = getattr(task, "pipeline_kind", None) or "rig"
    if pk_restart not in ("rig", "convert"):
        pk_restart = "rig"

    # Parse transform params from request body (rig pipeline only)
    transform_params = None
    if pk_restart == "rig":
        if any(k in restart_body_data for k in ("local_position", "local_rotation", "local_scale")):
            transform_params = {
                "local_position": restart_body_data.get("local_position"),
                "local_rotation": restart_body_data.get("local_rotation"),
                "local_scale": restart_body_data.get("local_scale")
            }
            print(f"[Restart] Transform params from request: {transform_params}")

        # Fallback: read from saved viewer_settings if no transforms in request
        if not transform_params and task.viewer_settings:
            try:
                settings = json.loads(task.viewer_settings)
                mt = settings.get("modelTransform")
                if mt and isinstance(mt, dict):
                    pos = mt.get("position", {})
                    rot = mt.get("rotation", {})
                    scale = mt.get("scale", {})
                    # Only use if any value is non-default
                    has_transform = (
                        any(v != 0 for v in [pos.get("x", 0), pos.get("y", 0), pos.get("z", 0)]) or
                        any(v != 0 for v in [rot.get("x", 0), rot.get("y", 0), rot.get("z", 0)]) or
                        any(v != 1 for v in [scale.get("x", 1), scale.get("y", 1), scale.get("z", 1)])
                    )
                    if has_transform:
                        rad_to_deg = 180 / 3.14159265359
                        transform_params = {
                            "local_position": [pos.get("x", 0), pos.get("y", 0), pos.get("z", 0)],
                            "local_rotation": [
                                rot.get("x", 0) * rad_to_deg,
                                rot.get("y", 0) * rad_to_deg,
                                rot.get("z", 0) * rad_to_deg
                            ],
                            "local_scale": [scale.get("x", 1), scale.get("y", 1), scale.get("z", 1)]
                        }
                        print(f"[Restart] Transform params from viewer_settings: {transform_params}")
            except Exception as e:
                print(f"[Restart] Could not read viewer_settings: {e}")

    # Send directly to worker - workers handle GLB/FBX/OBJ natively
    result = await send_task_to_worker(
        worker_url,
        task.input_url,
        task.input_type or "t_pose",
        transform_params=transform_params,
        pipeline_kind=pk_restart,
        animal_type=restart_animal_type,
        mode=restart_worker_mode,
        viewer_environment=(
            build_viewer_environment_from_settings(task.viewer_settings, app_url=APP_URL)
            if pk_restart == "rig"
            else None
        ),
    )
    if not result.success:
        task.status = "error"
        task.error_message = result.error
    else:
        task.worker_task_id = result.task_id
        task.progress_page = result.progress_page
        task.guid = result.guid
        task.output_urls = result.output_urls
        await persist_validated_worker_viewer_artifacts(task, result)
        task.total_count = len(result.output_urls)
        task.status = "processing"
    await db.commit()
    await db.refresh(task)

    return TaskCreateResponse(
        task_id=task.id,
        status=task.status,
        message="Task restarted successfully"
    )


# =============================================================================
# File Purchase Endpoints
# =============================================================================
@app.get("/api/task/{task_id}/purchases", response_model=PurchaseStateResponse)
async def api_get_purchase_state(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get purchase state for a task"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    anon_id = (
        getattr(request.state, "api_key_anon_id", None)
        or request.cookies.get(ANON_COOKIE)
    )
    
    # Check if user is owner
    is_owner = bool(
        (user and task.owner_type == "user" and task.owner_id == user.email) or
        (task.owner_type == "anon" and anon_id and task.owner_id == anon_id)
    )

    can_download = _can_download_task(task=task, user=user, request=request)
    if can_download:
        return PurchaseStateResponse(
            purchased_all=True,
            purchased_files=[],
            is_owner=is_owner,
            login_required=False,
            user_credits=user.balance_credits if user else 0,
            all_files_credits=0,
        )

    if not user:
        return PurchaseStateResponse(
            purchased_all=False,
            purchased_files=[],
            is_owner=is_owner,
            login_required=True,
            user_credits=0,
            all_files_credits=_download_all_files_cost(task),
        )
    
    return PurchaseStateResponse(
        purchased_all=False,
        purchased_files=[],
        is_owner=is_owner,
        login_required=False,
        user_credits=user.balance_credits,
        all_files_credits=_download_all_files_cost(task),
    )


@app.post("/api/task/{task_id}/purchases", response_model=PurchaseResponse)
async def api_purchase_files(
    task_id: str,
    purchase_req: PurchaseRequest,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Purchase files for a task"""
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)

    anon_id = (
        getattr(request.state, "api_key_anon_id", None)
        or request.cookies.get(ANON_COOKIE)
    )
    
    # Check if user is owner (owners must still purchase to download)
    is_owner = bool(
        (user and task.owner_type == "user" and task.owner_id == user.email) or
        (task.owner_type == "anon" and anon_id and task.owner_id == anon_id)
    )
    
    return PurchaseResponse(
        success=True,
        purchased_files=[],
        purchased_all=True,
        credits_remaining=user.balance_credits
    )


@app.get("/api/task/{task_id}/animations/catalog", response_model=AnimationCatalogResponse)
async def api_get_animation_catalog(
    task_id: str,
    animal_type: Optional[str] = None,
    orientation: Optional[str] = None,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Return custom animation catalog + availability + purchase state for a task."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    if _is_animal_task(task):
        return await _build_animal_animation_catalog_response(
            task,
            db,
            user,
            animal_type=animal_type,
            orientation=orientation,
        )

    manifest = _load_animation_manifest()
    raw_items = manifest.get("animations") or []
    if not isinstance(raw_items, list):
        raw_items = []

    file_map = await _build_task_animation_file_map(task, raw_items)
    purchased_ids, purchased_all = await _get_animation_purchase_state(db, user, task_id)

    items: List[AnimationCatalogItem] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        if item.get("enabled", True) is False:
            continue

        anim_id = _normalize_animation_key(str(item.get("id") or item.get("name") or ""))
        if not anim_id:
            continue

        matched = _resolve_animation_file(item, file_map)
        available = matched is not None
        ready = bool(matched and matched.get("ready"))
        file_name = matched.get("clean_filename") if matched else None
        preview_url = f"/api/task/{task_id}/animations/preview/{quote(anim_id)}" if available else None

        tags = item.get("tags") if isinstance(item.get("tags"), list) else []
        items.append(AnimationCatalogItem(
            id=anim_id,
            name=str(item.get("name") or anim_id),
            type=str(item.get("type") or "other"),
            type_label=str(item.get("type_label") or str(item.get("type") or "other").title()),
            tags=[str(t) for t in tags if isinstance(t, str)],
            credits=TASK_UNLOCK_CREDITS,
            format=str(item.get("format") or "fbx"),
            preview_gif=item.get("preview_gif"),
            available=available,
            ready=ready,
            purchased=(purchased_all or (anim_id in purchased_ids)),
            file_name=file_name,
            preview_url=preview_url,
            download_url=f"/api/task/{task_id}/animations/download/{quote(anim_id)}" if ready else None,
            download_with_base_url=f"/api/task/{task_id}/animations/download-with-base/{quote(anim_id)}" if ready else None,
        ))

    items.sort(key=lambda x: (x.type, x.name.lower()))

    types = manifest.get("types")
    if not isinstance(types, list):
        type_counts: Dict[str, int] = {}
        for it in items:
            type_counts[it.type] = type_counts.get(it.type, 0) + 1
        types = [
            {"id": k, "label": k.title(), "count": v}
            for k, v in sorted(type_counts.items(), key=lambda x: x[0])
        ]

    return AnimationCatalogResponse(
        types=types,
        animations=items,
        purchased_all=purchased_all,
        purchased_ids=sorted(purchased_ids),
        login_required=(user is None),
        user_credits=(user.balance_credits if user else 0),
        pricing={
            "single_animation_credits": TASK_UNLOCK_CREDITS,
            "all_animations_credits": TASK_UNLOCK_CREDITS,
            "task_unlock_credits": TASK_UNLOCK_CREDITS,
            "purchase_scope": "task",
            "download_format": "fbx",
            "all_animations_fbx_url": f"/api/task/{task_id}/animations.fbx",
        }
    )


@app.post("/api/task/{task_id}/animations/purchase", response_model=AnimationPurchaseResponse)
async def api_purchase_animation(
    task_id: str,
    purchase_req: AnimationPurchaseRequest,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Legacy animation purchase endpoint; new purchases unlock the whole task."""
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")

    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)
    return AnimationPurchaseResponse(
        success=True,
        purchased_animation_ids=[],
        purchased_all=True,
        credits_remaining=user.balance_credits,
    )

    # Legacy implementation retained below for database compatibility.
    if _is_animal_task(task):
        parsed_animal = _parse_animal_animation_id(str(purchase_req.animation_id or ""))
        if parsed_animal:
            animal_type, orientation, _action_key = parsed_animal
        else:
            animal_type = purchase_req.animal_type
            orientation = purchase_req.orientation
        if purchase_req.all or parsed_animal or animal_type or orientation:
            return await _purchase_animal_animation_pack(
                task,
                db,
                user,
                animal_type=animal_type,
                orientation=orientation,
            )

    manifest = _load_animation_manifest()
    raw_items = manifest.get("animations") or []
    catalog_by_id: Dict[str, dict] = {}
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        if item.get("enabled", True) is False:
            continue
        anim_id = _normalize_animation_key(str(item.get("id") or item.get("name") or ""))
        if anim_id:
            catalog_by_id[anim_id] = item

    purchased_ids, purchased_all = await _get_animation_purchase_state(db, user, task_id)

    if purchase_req.all:
        if purchased_all:
            return AnimationPurchaseResponse(
                success=True,
                purchased_animation_ids=sorted(purchased_ids),
                purchased_all=True,
                credits_remaining=user.balance_credits
            )

        unlock = await _ensure_full_task_unlock(db, task, user)
        if unlock.get("status") == "insufficient_credits":
            raise HTTPException(status_code=402, detail="Insufficient credits")
        await db.commit()

        purchased_ids, purchased_all = await _get_animation_purchase_state(db, user, task_id)
        return AnimationPurchaseResponse(
            success=True,
            purchased_animation_ids=sorted(purchased_ids),
            purchased_all=purchased_all,
            credits_remaining=user.balance_credits
        )

    animation_id = _normalize_animation_key(str(purchase_req.animation_id or ""))
    if not animation_id:
        raise HTTPException(status_code=400, detail="animation_id is required")
    if animation_id not in catalog_by_id:
        raise HTTPException(status_code=404, detail="Animation not found")

    if purchased_all or animation_id in purchased_ids:
        return AnimationPurchaseResponse(
            success=True,
            purchased_animation_ids=sorted(purchased_ids),
            purchased_all=purchased_all,
            credits_remaining=user.balance_credits
        )

    # Guard: animation should exist in this task outputs before purchase.
    file_map = await _build_task_animation_file_map(task, raw_items)
    resolved = _resolve_animation_file(catalog_by_id[animation_id], file_map)
    if not resolved:
        raise HTTPException(status_code=409, detail="Animation is not available for this task yet")

    unlock = await _ensure_full_task_unlock(db, task, user)
    if unlock.get("status") == "insufficient_credits":
        raise HTTPException(status_code=402, detail="Insufficient credits")
    await db.commit()

    purchased_ids, purchased_all = await _get_animation_purchase_state(db, user, task_id)
    return AnimationPurchaseResponse(
        success=True,
        purchased_animation_ids=sorted(purchased_ids),
        purchased_all=purchased_all,
        credits_remaining=user.balance_credits
    )


@app.get("/api/task/{task_id}/animations/preview/{animation_id}")
async def api_preview_animation(
    task_id: str,
    animation_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Stream selected custom animation FBX for in-viewer preview.

    Unlike download endpoint, preview does not require purchase.
    For completed tasks we allow public preview access so animation playback works
    across browsers/sessions (e.g. when owner cookies are missing in another browser).
    """
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    anon_session = None
    try:
        anon_session = await get_anon_session(request, response, db)
    except Exception:
        anon_session = None

    is_owner_or_admin = _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session)
    # Keep strict access for in-progress tasks, but allow preview on completed tasks.
    if not is_owner_or_admin and task.status != "done":
        raise HTTPException(status_code=403, detail="Not authorized to preview this animation")

    anim_id = _normalize_animation_key(animation_id)
    parsed_animal = _parse_animal_animation_id(anim_id)
    if parsed_animal and _is_animal_task(task):
        animal_type, orientation, _action_key = parsed_animal
        source_url, filename = await _resolve_animal_variant_source(task, animal_type, orientation, "fbx")
        return await _proxy_model_file(source_url, filename, as_attachment=False)

    manifest = _load_animation_manifest()
    raw_items = manifest.get("animations") or []
    catalog_by_id: Dict[str, dict] = {}
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        if item.get("enabled", True) is False:
            continue
        key = _normalize_animation_key(str(item.get("id") or item.get("name") or ""))
        if key:
            catalog_by_id[key] = item

    if anim_id not in catalog_by_id:
        raise HTTPException(status_code=404, detail="Animation not found")

    file_map = await _build_task_animation_file_map(task, raw_items)
    resolved = _resolve_animation_file(catalog_by_id[anim_id], file_map)
    if not resolved:
        raise HTTPException(status_code=404, detail="Animation file not ready")

    file_url = resolved["url"]
    client = worker_http_client(timeout=120.0)
    try:
        req = client.build_request("GET", file_url)
        worker_resp = await client.send(req, stream=True)
    except Exception:
        await client.aclose()
        raise HTTPException(status_code=404, detail="Animation file is unavailable")

    if worker_resp.status_code != 200:
        await worker_resp.aclose()
        await client.aclose()
        raise HTTPException(status_code=404, detail="Animation file is unavailable")

    async def _close_stream_resources():
        try:
            await worker_resp.aclose()
        finally:
            await client.aclose()

    return StreamingResponse(
        worker_resp.aiter_bytes(chunk_size=65536),
        media_type="application/octet-stream",
        headers={"Cache-Control": "no-store, max-age=0"},
        background=BackgroundTask(_close_stream_resources)
    )


@app.get("/api/task/{task_id}/animations/download/{animation_id}")
async def api_download_animation(
    task_id: str,
    animation_id: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Download selected custom animation FBX if purchased."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)

    anim_id = _normalize_animation_key(animation_id)
    parsed_animal = _parse_animal_animation_id(anim_id)
    if parsed_animal and _is_animal_task(task):
        animal_type, orientation, _action_key = parsed_animal
        return await _animal_animation_pack_download_response(task, user, request, db, animal_type, orientation)

    manifest = _load_animation_manifest()
    raw_items = manifest.get("animations") or []
    catalog_by_id: Dict[str, dict] = {}
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        if item.get("enabled", True) is False:
            continue
        key = _normalize_animation_key(str(item.get("id") or item.get("name") or ""))
        if key:
            catalog_by_id[key] = item

    if anim_id not in catalog_by_id:
        raise HTTPException(status_code=404, detail="Animation not found")

    file_map = await _build_task_animation_file_map(task, raw_items)
    resolved = _resolve_animation_file(catalog_by_id[anim_id], file_map)
    if not resolved:
        raise HTTPException(status_code=404, detail="Animation file not ready")

    file_url = resolved["url"]
    clean_filename = resolved["clean_filename"]

    # Track download event for paid custom animation
    if task.ga_client_id:
        asyncio.create_task(send_ga4_event(
            task.ga_client_id,
            "custom_animation_downloaded",
            {"animation_id": anim_id, "task_id": task_id, "filename": clean_filename}
        ))

    # Serve from local cache if present
    cached_path = TASK_CACHE_DIR / task_id / clean_filename
    if cached_path.exists():
        return FileResponse(
            cached_path,
            media_type="application/octet-stream",
            filename=clean_filename,
            headers={"Cache-Control": "public, max-age=86400"}
        )

    async def stream_file():
        async with worker_http_client() as client:
            async with client.stream("GET", file_url, timeout=120.0) as response:
                if response.status_code != 200:
                    raise HTTPException(status_code=404, detail="Animation file is unavailable")
                async for chunk in response.aiter_bytes(chunk_size=65536):
                    yield chunk

    return StreamingResponse(
        stream_file(),
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": f"attachment; filename={clean_filename}",
            "Cache-Control": "public, max-age=86400"
        }
    )


@app.get("/api/task/{task_id}/animations/download-with-base/{animation_id}")
async def api_download_animation_with_base(
    task_id: str,
    animation_id: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Download a ZIP containing the package-level _all_animations FBX and the selected custom animation FBX.
    This avoids browser blocking of multiple automatic downloads from one click.
    """
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)

    anim_id = _normalize_animation_key(animation_id)
    parsed_animal = _parse_animal_animation_id(anim_id)
    if parsed_animal and _is_animal_task(task):
        animal_type, orientation, _action_key = parsed_animal
        return await _animal_animation_pack_download_response(task, user, request, db, animal_type, orientation)

    manifest = _load_animation_manifest()
    raw_items = manifest.get("animations") or []
    catalog_by_id: Dict[str, dict] = {}
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        if item.get("enabled", True) is False:
            continue
        key = _normalize_animation_key(str(item.get("id") or item.get("name") or ""))
        if key:
            catalog_by_id[key] = item

    if anim_id not in catalog_by_id:
        raise HTTPException(status_code=404, detail="Animation not found")

    file_map = await _build_task_animation_file_map(task, raw_items)
    resolved = _resolve_animation_file(catalog_by_id[anim_id], file_map)
    if not resolved:
        raise HTTPException(status_code=404, detail="Animation file not ready")

    base_url, base_filename = _resolve_all_animations_fbx_url(task)
    if not base_url or not base_filename:
        raise HTTPException(status_code=404, detail="Animations FBX not available yet")

    custom_url = resolved["url"]
    custom_filename = resolved["clean_filename"]
    base_bytes, custom_bytes = await asyncio.gather(
        _download_worker_file_bytes(base_url, "_all_animations.fbx"),
        _download_worker_file_bytes(custom_url, "Custom animation FBX"),
    )

    safe_anim = re.sub(r"[^a-zA-Z0-9_.-]+", "_", anim_id).strip("_") or "custom_animation"
    zip_path = Path(tempfile.gettempdir()) / f"autorig_{task_id}_{safe_anim}_with_base_{uuid.uuid4().hex}.zip"
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(base_filename, base_bytes)
        zf.writestr(custom_filename, custom_bytes)
        zf.writestr(
            "README.txt",
            (
                "This bundle contains two FBX files.\n\n"
                "1. Use the _all_animations FBX as the rigged character/base animation file.\n"
                "2. The custom animation FBX contains the selected skeleton animation clip only.\n"
                "3. Apply the selected custom clip to the rigged character in Unity, Unreal Engine, Blender, or another DCC/engine.\n"
            ),
        )

    if task.ga_client_id:
        asyncio.create_task(send_ga4_event(
            task.ga_client_id,
            "custom_animation_bundle_downloaded",
            {"animation_id": anim_id, "task_id": task_id, "filename": custom_filename}
        ))

    bundle_name = f"{task_id}_{safe_anim}_with_all_animations.zip"
    return FileResponse(
        zip_path,
        media_type="application/zip",
        filename=bundle_name,
        headers={"Cache-Control": "private, max-age=0"},
        background=BackgroundTask(lambda: zip_path.unlink(missing_ok=True)),
    )


@app.get("/api/history", response_model=TaskHistoryResponse)
async def api_get_history(
    request: Request,
    response: Response,
    page: int = 1,
    per_page: int = 10,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get task history for current user"""
    if user:
        owner_type = "user"
        owner_id = user.email
    else:
        anon_session = await get_anon_session(request, response, db)
        owner_type = "anon"
        owner_id = anon_session.anon_id
    
    tasks, total = await get_user_tasks(db, owner_type, owner_id, page, per_page)

    return TaskHistoryResponse(
        tasks=[
            TaskHistoryItem(
                task_id=t.id,
                status=t.status,
                progress=t.progress,
                created_at=t.created_at,
                input_url=t.input_url,
                video_ready=t.video_ready,
                thumbnail_url=thumb_url_for(t.id) if t.status == "done" and t.video_ready else None,
                content_rating=getattr(t, "content_rating", None),
            )
            for t in tasks
        ],
        total=total,
        page=page,
        per_page=per_page
    )


@app.get("/api/gallery", response_model=GalleryResponse)
async def api_get_gallery(
    request: Request,
    page: int = 1,
    per_page: int = 12,
    sort: str = "likes",
    rig_type: str = "all",
    author: Optional[str] = None,  # Filter by author email
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get public gallery of completed tasks with videos"""
    from sqlalchemy import func, desc, distinct, and_
    from database import Task, TaskFilePurchase

    # Get current user email for liked_by_me check
    user_email = user.email if user else None

    # Build base conditions (must have poster URLs in DB or /api/thumb 404s in the grid)
    # Gallery · V3 only (owner, 2026-10-11): a V3 task is listed by its V3 capture and turntable (made by
    # autorig-gallery-poster for done and needs_review tasks), no classic video needed; V3 tasks come first.
    # V2-only tasks stay until they are re-rigged on open.
    base_conditions = [
        Task.is_public.is_(True),        # private models (2026-10-17): never listed
        or_(
            and_(Task.status == "done", Task.video_ready == True, _gallery_task_has_poster_sql()),
            and_(Task.pipeline_kind == "v3", Task.status.in_(("done", "needs_review")), Task.is_public.is_(True),
                 Task.id.in_(_seo_social.v3_poster_ids())),          # only once its V3 poster exists
        ),
    ]
    _v3_first = desc(Task.pipeline_kind == "v3")
    # site_mode (NSFW split, 2026-10-11): adult tasks are listed only on the adult domain.
    import site_mode as _site_mode
    base_conditions.extend(_site_mode.listing_conditions(request, Task))
    if author:
        # Privacy (2026-10-11): authors are addressed by their public handle, never by e-mail.
        import public_identity
        _owner = await public_identity.owner_for_handle(db, author)
        if _owner is None:
            base_conditions.append(Task.id == "")
        else:
            base_conditions.append(Task.owner_type == _owner[0])
            base_conditions.append(Task.owner_id == _owner[1])

    sort = (sort or "date").strip().lower()
    if sort not in {"date", "likes", "sales"}:
        sort = "date"
    rig_filter = (rig_type or "all").strip().lower()
    if rig_filter not in GALLERY_RIG_TYPES:
        rig_filter = "all"
    should_filter_rig = rig_filter != "all"
    import gallery_categories as _gallery_categories
    if should_filter_rig:
        # V3 categories: filter in SQL on tasks.v3_category, so offset/limit, total and has_more are exact.
        # (None = the column is not there yet: the Python filter below stays in charge.)
        _rig_sql = _gallery_categories.rig_filter_condition(Task, rig_filter)
        if _rig_sql is not None:
            base_conditions.append(_rig_sql)
            should_filter_rig = False

    # Get task IDs with like counts
    offset = (page - 1) * per_page
    page_offset = 0 if should_filter_rig else offset
    page_limit = None if should_filter_rig else per_page

    if sort == "likes":
        # Sort by like count (descending), then by date
        query = (
            select(
                Task,
                func.count(TaskLike.id).label('like_count')
            )
            .outerjoin(TaskLike, Task.id == TaskLike.task_id)
            .where(*base_conditions)
            .group_by(func.coalesce(Task.input_url, Task.id))
            .order_by(_v3_first, desc('like_count'), desc(Task.created_at))
        )
    elif sort == "sales":
        # Sort by sales count (descending), then by date
        query = (
            select(
                Task,
                func.count(TaskLike.id).label('like_count'),
                func.count(distinct(TaskFilePurchase.user_email)).label('sales_count')
            )
            .outerjoin(TaskLike, Task.id == TaskLike.task_id)
            .outerjoin(TaskFilePurchase, Task.id == TaskFilePurchase.task_id)
            .where(*base_conditions)
            .group_by(func.coalesce(Task.input_url, Task.id))
            .order_by(_v3_first, desc('sales_count'), desc(Task.created_at))
        )
    else:
        # Sort by date (newest first) - default
        query = (
            select(
                Task,
                func.count(TaskLike.id).label('like_count')
            )
            .outerjoin(TaskLike, Task.id == TaskLike.task_id)
            .where(*base_conditions)
            .group_by(func.coalesce(Task.input_url, Task.id))
            .order_by(_v3_first, desc(Task.created_at))
        )

    if page_offset:
        query = query.offset(page_offset)
    if page_limit is not None:
        query = query.limit(page_limit)
    
    result = await db.execute(query)
    rows = result.all()
    if should_filter_rig:
        rows = [row for row in rows if _gallery_rig_icon_key(row[0]) == rig_filter]
        total = len(rows)
        rows = rows[offset:offset + per_page]
    else:
        count_result = await db.execute(
            select(func.count(distinct(func.coalesce(Task.input_url, Task.id)))).where(*base_conditions)
        )
        total = count_result.scalar() or 0
    task_ids = [row[0].id for row in rows]
    
    # Get user's likes if logged in
    user_likes = set()
    if user_email and task_ids:
        likes_result = await db.execute(
            select(TaskLike.task_id).where(
                TaskLike.user_email == user_email,
                TaskLike.task_id.in_(task_ids)
            )
        )
        user_likes = set(r[0] for r in likes_result.all())
    
    # Get sales counts per task (count unique buyers, not individual file purchases)
    sales_counts = {}
    if task_ids:
        sales_result = await db.execute(
            select(
                TaskFilePurchase.task_id,
                func.count(distinct(TaskFilePurchase.user_email)).label('sales_count')
            )
            .where(TaskFilePurchase.task_id.in_(task_ids))
            .group_by(TaskFilePurchase.task_id)
        )
        sales_counts = {r[0]: r[1] for r in sales_result.all()}
    
    # Get author nicknames for user-owned tasks
    author_nicknames = {}
    author_user_ids = {}
    owner_emails = [row[0].owner_id for row in rows if row[0].owner_type == "user"]
    if owner_emails:
        users_result = await db.execute(
            select(User.email, User.nickname, User.id).where(User.email.in_(owner_emails))
        )
        _user_rows = users_result.all()
        author_nicknames = {r[0]: r[1] for r in _user_rows}
        author_user_ids = {r[0]: r[2] for r in _user_rows}
    import public_identity
    
    items = []
    for row in rows:
        t = row[0]
        like_count = row[1] if len(row) > 1 else 0
        items.append(GalleryItem(
            task_id=t.id,
            # V3 preview clip first (seo_social: the same turntable as og:video and the Telegram notice).
            video_url=_seo_social.v3_clip_url(t.id) or f"/api/video/{t.id}",
            thumbnail_url=thumb_url_for(t.id),
            created_at=t.created_at,
            time_ago=format_time_ago(t.created_at),
            like_count=like_count,
            liked_by_me=t.id in user_likes,
            sales_count=sales_counts.get(t.id, 0),
            author_email=None,
            **public_identity.card_fields(
                "user" if t.owner_type == "user" else "guest",
                (public_identity.handle_for_user(author_user_ids[t.owner_id])
                 if t.owner_type == "user" and t.owner_id in author_user_ids
                 else (public_identity.handle_for_anon(t.owner_id) if t.owner_type == "anon" else None)),
                author_nicknames.get(t.owner_id) if t.owner_type == "user" else None),
            content_rating=getattr(t, "content_rating", None),
            rig_icon_key=_gallery_rig_icon_key(t),
            category=_gallery_categories.category_for_task(t),
        ))
    
    has_more = (page * per_page) < total
    
    return GalleryResponse(
        items=items,
        total=total,
        page=page,
        per_page=per_page,
        has_more=has_more,
        stats=await get_public_gallery_stats(db),
    )


@app.get("/api/task/{task_id}/card", response_model=TaskCardInfo)
async def api_get_task_card(
    task_id: str,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get task card info (likes, sales, author) for display"""
    from sqlalchemy import func, distinct
    from database import Task, TaskFilePurchase
    
    # Get task
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Get like count
    like_result = await db.execute(
        select(func.count(TaskLike.id)).where(TaskLike.task_id == task_id)
    )
    like_count = like_result.scalar() or 0
    
    # Check if current user liked
    liked_by_me = False
    if user:
        user_like = await db.execute(
            select(TaskLike).where(
                TaskLike.task_id == task_id,
                TaskLike.user_email == user.email
            )
        )
        liked_by_me = user_like.scalar_one_or_none() is not None
    
    # Get sales count (unique buyers)
    sales_result = await db.execute(
        select(func.count(distinct(TaskFilePurchase.user_email))).where(
            TaskFilePurchase.task_id == task_id
        )
    )
    sales_count = sales_result.scalar() or 0
    
    # Get author info
    # Privacy (2026-10-11): the public card carries the author's handle and name, never the e-mail.
    import public_identity
    author_fields = public_identity.card_fields(None, None)
    if task.owner_type == "user":
        user_result = await db.execute(
            select(User.nickname, User.id).where(User.email == task.owner_id)
        )
        row = user_result.first()
        if row:
            author_fields = public_identity.card_fields("user", public_identity.handle_for_user(row[1]), row[0])
    elif task.owner_type == "anon" and task.owner_id:
        author_fields = public_identity.card_fields("guest", public_identity.handle_for_anon(task.owner_id))
    
    return TaskCardInfo(
        task_id=task_id,
        like_count=like_count,
        liked_by_me=liked_by_me,
        sales_count=sales_count,
        author_email=None,
        **author_fields,
        time_ago=format_time_ago(task.created_at),
        version=(task.restart_count or 0) + 1,
        content_rating=getattr(task, "content_rating", None),
    )


@app.get("/api/task/{task_id}/owner_tasks")
async def api_get_owner_tasks(
    task_id: str,
    request: Request,
    page: int = 1,
    per_page: int = 12,
    db: AsyncSession = Depends(get_db)
):
    """Get all tasks from the same owner as the specified task"""
    from tasks import get_user_tasks
    
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    tasks, total = await get_user_tasks(db, task.owner_type, task.owner_id, page, per_page)
    import site_mode as _site_mode  # site_mode (NSFW split, 2026-10-11)
    tasks = [t for t in tasks if not _site_mode.hides(request, t)]
    # Private models (2026-10-17): another visitor never sees the owner's private tasks in this list.
    import task_privacy as _tp
    _hdrs = {k.lower(): v for k, v in request.headers.items()}
    _ip = _hdrs.get("x-real-ip") or (request.client.host if request.client else None)
    tasks = [t for t in tasks if t.is_public is not False
             or _tp.decide("/t/" + t.id, _hdrs.get("cookie", ""), _hdrs, _ip)[0]]
    
    # Get author nicknames if needed
    author_nicknames = {}
    if task.owner_type == "user":
        user_result = await db.execute(
            select(User.email, User.nickname).where(User.email == task.owner_id)
        )
        author_nicknames = {r[0]: r[1] for r in user_result.all()}

    return {
        "tasks": [
            {
                "task_id": t.id,
                "status": t.status,
                "progress": t.progress,
                "created_at": t.created_at,
                "thumbnail_url": thumb_url_for(t.id) if t.status == "done" else None,
                "content_rating": getattr(t, "content_rating", None),
                "owner_type": t.owner_type,
                "owner_id": "user" if t.owner_type == "user" else "anon"      # never the e-mail (2026-10-11)
            }
            for t in tasks
        ],
        "total": total,
        "page": page,
        "per_page": per_page,
        "owner_type": task.owner_type
    }


@app.post("/api/gallery/{task_id}/like", response_model=LikeResponse)
async def api_toggle_like(
    task_id: str,
    user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Toggle like on a task (requires authentication)"""
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    
    # Check if task exists
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Check if already liked
    existing = await db.execute(
        select(TaskLike).where(
            TaskLike.task_id == task_id,
            TaskLike.user_email == user.email
        )
    )
    existing_like = existing.scalar_one_or_none()
    
    if existing_like:
        # Unlike
        await db.delete(existing_like)
        await db.commit()
        liked_by_me = False
    else:
        # Like
        new_like = TaskLike(task_id=task_id, user_email=user.email)
        db.add(new_like)
        await db.commit()
        liked_by_me = True
    
    # Get updated like count
    from sqlalchemy import func
    count_result = await db.execute(
        select(func.count(TaskLike.id)).where(TaskLike.task_id == task_id)
    )
    like_count = count_result.scalar() or 0
    
    return LikeResponse(
        task_id=task_id,
        like_count=like_count,
        liked_by_me=liked_by_me
    )


# =============================================================================
# Queue Status Endpoint
# =============================================================================
@app.get("/api/queue/status", response_model=QueueStatusResponse)
async def api_queue_status(db: AsyncSession = Depends(get_db)):
    """Get global queue status across all workers"""
    status = await get_global_queue_status(db=db)
    
    return QueueStatusResponse(
        workers=[
            WorkerQueueInfo(
                port=w.port,
                available=w.available,
                active=w.total_active,
                pending=w.total_pending,
                queue_size=w.queue_size,
                error=w.error
            )
            for w in status.workers
        ],
        total_active=status.total_active,
        total_pending=status.total_pending,
        total_queue=status.total_queue,
        available_workers=status.available_workers,
        total_workers=status.total_workers,
        estimated_wait_seconds=status.estimated_wait_seconds,
        estimated_wait_formatted=status.estimated_wait_formatted
    )


# =============================================================================
# Admin Endpoints
# =============================================================================
@app.get("/api/admin/scheduler-priority")
async def api_admin_scheduler_priority(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Operational counters for the interactive/background scheduler."""
    rows = await db.execute(
        select(Task.queue_class, Task.status, func.count())
        .where(Task.status.in_(("created", "processing")))
        .group_by(Task.queue_class, Task.status)
    )
    counts = {
        (str(queue_class or QUEUE_CLASS_INTERACTIVE), str(status)): int(count or 0)
        for queue_class, status, count in rows.all()
    }
    queue_status = await get_global_queue_status(db=db)
    healthy_full = sum(
        1
        for worker in queue_status.workers
        if worker.available and not is_worker_quarantined(worker.url)
    )
    return priority_metrics_snapshot(
        interactive_queued=counts.get((QUEUE_CLASS_INTERACTIVE, "created"), 0),
        background_queued=counts.get((QUEUE_CLASS_BACKGROUND, "created"), 0),
        interactive_active=counts.get((QUEUE_CLASS_INTERACTIVE, "processing"), 0),
        background_active=counts.get((QUEUE_CLASS_BACKGROUND, "processing"), 0),
        reserved_full_slots=1 if healthy_full > 0 else 0,
    )


@app.get("/api/admin/workers", response_model=AdminWorkerListResponse)
async def api_admin_workers(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """List configured conversion workers (admin only)."""
    from sqlalchemy import desc, func, case
    from database import Task

    res = await db.execute(
        select(WorkerEndpoint).order_by(
            desc(WorkerEndpoint.enabled),
            desc(WorkerEndpoint.weight),
            WorkerEndpoint.id
        )
    )
    workers = res.scalars().all()

    # Stats: count how many tasks each worker actually processed.
    # We focus on done_tasks for "who does most of the work".
    stats_res = await db.execute(
        select(
            Task.worker_api.label("worker_api"),
            func.count(Task.id).label("total_tasks"),
            func.sum(case((Task.status == "done", 1), else_=0)).label("done_tasks"),
        )
        .where(Task.worker_api.is_not(None))
        .group_by(Task.worker_api)
    )
    stats_rows = stats_res.all()

    def _norm(url: str) -> str:
        url = (url or "").strip()
        while url.endswith("/"):
            url = url[:-1]
        return url

    stats_by_url = {}
    for row in stats_rows:
        url = _norm(row.worker_api)
        stats_by_url[url] = {
            "total_tasks": int(row.total_tasks or 0),
            "done_tasks": int(row.done_tasks or 0),
        }

    total_done_all = 0
    for w in workers:
        s = stats_by_url.get(_norm(w.url))
        if s:
            total_done_all += int(s.get("done_tasks", 0))

    return AdminWorkerListResponse(
        workers=[
            AdminWorkerItem(
                id=w.id,
                url=w.url,
                enabled=bool(w.enabled),
                weight=int(w.weight or 0),
                created_at=w.created_at,
                updated_at=w.updated_at,
                done_tasks=int(stats_by_url.get(_norm(w.url), {}).get("done_tasks", 0)),
                total_tasks=int(stats_by_url.get(_norm(w.url), {}).get("total_tasks", 0)),
                done_share_pct=(
                    (float(stats_by_url.get(_norm(w.url), {}).get("done_tasks", 0)) / float(total_done_all)) * 100.0
                    if total_done_all > 0 else 0.0
                )
            )
            for w in workers
        ]
    )


@app.post("/api/admin/workers", response_model=AdminWorkerItem)
async def api_admin_create_worker(
    data: AdminWorkerCreate,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Create a new worker endpoint (admin only)."""
    url = _validate_worker_url(data.url)
    worker = WorkerEndpoint(
        url=url,
        enabled=bool(data.enabled),
        weight=int(data.weight or 0)
    )
    db.add(worker)
    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="Worker url already exists")

    await db.refresh(worker)
    return AdminWorkerItem(
        id=worker.id,
        url=worker.url,
        enabled=bool(worker.enabled),
        weight=int(worker.weight or 0),
        created_at=worker.created_at,
        updated_at=worker.updated_at,
        done_tasks=0,
        total_tasks=0,
        done_share_pct=0.0
    )


@app.put("/api/admin/workers/{worker_id}", response_model=AdminWorkerItem)
async def api_admin_update_worker(
    worker_id: int,
    data: AdminWorkerUpdate,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Update worker endpoint (admin only)."""
    res = await db.execute(select(WorkerEndpoint).where(WorkerEndpoint.id == worker_id))
    worker = res.scalar_one_or_none()
    if not worker:
        raise HTTPException(status_code=404, detail="Worker not found")

    if data.url is not None:
        worker.url = _validate_worker_url(data.url)
    if data.enabled is not None:
        worker.enabled = bool(data.enabled)
    if data.weight is not None:
        worker.weight = int(data.weight)

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        raise HTTPException(status_code=409, detail="Worker url already exists")

    await db.refresh(worker)
    return AdminWorkerItem(
        id=worker.id,
        url=worker.url,
        enabled=bool(worker.enabled),
        weight=int(worker.weight or 0),
        created_at=worker.created_at,
        updated_at=worker.updated_at,
        done_tasks=0,
        total_tasks=0,
        done_share_pct=0.0
    )


@app.delete("/api/admin/workers/{worker_id}")
async def api_admin_delete_worker(
    worker_id: int,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Delete worker endpoint (admin only)."""
    res = await db.execute(select(WorkerEndpoint).where(WorkerEndpoint.id == worker_id))
    worker = res.scalar_one_or_none()
    if not worker:
        raise HTTPException(status_code=404, detail="Worker not found")
    await db.delete(worker)
    await db.commit()
    return {"ok": True, "id": worker_id}


@app.get("/api/admin/stats", response_model=AdminStatsResponse)
async def api_admin_stats(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Get admin dashboard stats (admin only)"""
    from sqlalchemy import func
    from database import Task
    
    # Count total users
    users_count = await db.execute(select(func.count(User.id)))
    total_users = users_count.scalar() or 0
    
    # Count total credits across all users
    credits_sum = await db.execute(select(func.sum(User.balance_credits)))
    total_credits = credits_sum.scalar() or 0
    
    # Count tasks by status
    tasks_by_status = {}
    for status in ["created", "processing", "done", "error"]:
        count_result = await db.execute(
            select(func.count(Task.id)).where(Task.status == status)
        )
        tasks_by_status[status] = count_result.scalar() or 0
    
    total_tasks = sum(tasks_by_status.values())
    
    return AdminStatsResponse(
        total_users=total_users,
        total_tasks=total_tasks,
        tasks_by_status=tasks_by_status,
        total_credits=total_credits
    )


@app.get("/api/admin/overlay-metrics", response_model=AdminOverlayMetricsResponse)
async def api_admin_overlay_metrics(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Статистика для панели оверлея: текущие статусы по БД + периодные счётчики завершений."""
    tasks_by_status: dict = {}
    for status in ["created", "processing", "done", "error"]:
        count_result = await db.execute(
            select(func.count(Task.id)).where(Task.status == status)
        )
        tasks_by_status[status] = count_result.scalar() or 0
    total_tasks = sum(tasks_by_status.values())
    done_n = tasks_by_status.get("done", 0) or 0
    err_n = tasks_by_status.get("error", 0) or 0
    rating_percent = None
    if done_n + err_n > 0:
        rating_percent = round(100.0 * float(done_n) / float(done_n + err_n), 1)

    row = await get_or_create_admin_overlay_counters(db)
    sc = int(row.completed_count or 0)
    st = float(row.total_duration_seconds or 0.0)
    session_avg = None
    if sc > 0:
        session_avg = round(st / float(sc), 1)

    return AdminOverlayMetricsResponse(
        tasks_by_status=tasks_by_status,
        total_tasks=total_tasks,
        rating_percent=rating_percent,
        session_completed=sc,
        session_total_duration_seconds=st,
        session_avg_seconds=session_avg,
    )


@app.post("/api/admin/overlay-metrics/reset", response_model=AdminBulkAffectedResponse)
async def api_admin_overlay_metrics_reset(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Обнулить периодные счётчики (завершения и сумму длительностей) в БД."""
    await reset_admin_overlay_counters(db)
    return AdminBulkAffectedResponse(affected=1)


@app.get("/api/admin/users", response_model=AdminUserListResponse)
async def api_admin_users(
    query: Optional[str] = None,
    sort_by: str = "created_at",
    sort_desc: bool = True,
    page: int = 1,
    per_page: int = 20,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Get list of users (admin only)"""
    users, total = await get_all_users(
        db, search=query, sort_by=sort_by, 
        sort_desc=sort_desc, page=page, per_page=per_page
    )
    
    return AdminUserListResponse(
        users=[
            AdminUserListItem(
                id=u.id,
                email=u.email,
                name=u.name,
                balance_credits=u.balance_credits,
                total_tasks=u.total_tasks,
                created_at=u.created_at,
                last_login_at=u.last_login_at
            )
            for u in users
        ],
        total=total,
        page=page,
        per_page=per_page
    )


@app.post("/api/admin/user/{user_id}/balance", response_model=AdminBalanceResponse)
async def api_admin_update_balance(
    user_id: int,
    data: AdminBalanceUpdate,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Update user balance (admin only)"""
    user, old_balance, new_balance = await update_user_balance(
        db, user_id, delta=data.delta, set_to=data.set_to
    )
    
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    return AdminBalanceResponse(
        user_id=user.id,
        email=user.email,
        old_balance=old_balance,
        new_balance=new_balance
    )


@app.get("/api/admin/user/{user_id}/tasks", response_model=AdminUserTasksResponse)
async def api_admin_user_tasks(
    user_id: int,
    page: int = 1,
    per_page: int = 20,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Get tasks for a specific user (admin only)"""
    # Get user by ID
    result = await db.execute(
        select(User).where(User.id == user_id)
    )
    user = result.scalar_one_or_none()
    
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    # Get user tasks
    tasks, total = await get_user_tasks(
        db, owner_type="user", owner_id=user.email, page=page, per_page=per_page
    )
    
    return AdminUserTasksResponse(
        tasks=[
            AdminUserTaskItem(
                task_id=task.id,
                status=task.status,
                progress=task.progress,
                ready_count=task.ready_count,
                total_count=task.total_count,
                created_at=task.created_at,
                updated_at=task.updated_at,
                input_url=task.input_url,
                content_rating=getattr(task, "content_rating", None),
            )
            for task in tasks
        ],
        total=total,
        page=page,
        per_page=per_page
    )


@app.get("/api/admin/tasks", response_model=AdminTaskListResponse)
async def api_admin_all_tasks(
    status: Optional[str] = None,
    pipeline_kind: Optional[str] = None,
    query: Optional[str] = None,
    sort_by: str = "created_at",
    sort_desc: bool = True,
    page: int = 1,
    per_page: int = 20,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Get all tasks with filtering, sorting, and pagination (admin only)"""
    from sqlalchemy import func, or_, desc
    from database import Task

    page = max(1, page)
    per_page = min(max(1, per_page), 200)

    _VALID_STATUS = frozenset({"created", "processing", "done", "error"})
    _ALLOWED_SORT = frozenset({"created_at", "updated_at", "pipeline_kind", "status", "progress", "id"})

    # Base query
    base_query = select(Task)

    # Filter by status: omit / "all" = any; one value; or comma-separated (e.g. created,processing)
    if status and status.strip() and status.strip().lower() != "all":
        parts = [s.strip().lower() for s in status.split(",") if s.strip()]
        parts = [p for p in parts if p in _VALID_STATUS]
        if len(parts) == 1:
            base_query = base_query.where(Task.status == parts[0])
        elif len(parts) > 1:
            base_query = base_query.where(Task.status.in_(parts))

    if pipeline_kind and pipeline_kind in ("rig", "convert"):
        base_query = base_query.where(Task.pipeline_kind == pipeline_kind)
    
    # Search by task_id or owner_id
    if query:
        search_pattern = f"%{query}%"
        base_query = base_query.where(
            or_(
                Task.id.ilike(search_pattern),
                Task.owner_id.ilike(search_pattern)
            )
        )
    
    # Count total
    count_query = select(func.count()).select_from(base_query.subquery())
    count_result = await db.execute(count_query)
    total = count_result.scalar() or 0

    # Sort (whitelist column names)
    if sort_by not in _ALLOWED_SORT:
        sort_by = "created_at"
    sort_column = getattr(Task, sort_by, Task.created_at)
    if sort_desc:
        base_query = base_query.order_by(desc(sort_column))
    else:
        base_query = base_query.order_by(sort_column)
    
    # Paginate
    offset = (page - 1) * per_page
    result = await db.execute(base_query.offset(offset).limit(per_page))
    tasks = result.scalars().all()
    
    def _err_preview(msg: Optional[str]) -> Optional[str]:
        if not msg:
            return None
        s = msg.strip()
        if len(s) <= 280:
            return s
        return s[:279] + "…"

    def _admin_input_bytes(t) -> Optional[int]:
        ib = getattr(t, "input_bytes", None)
        if ib is not None:
            return int(ib)
        return _task_cache_dir_size_bytes(t.id)

    def _admin_poster_url(t) -> Optional[str]:
        if t.status != "done":
            return None
        if not _task_has_poster(t):
            return None
        return f"/thumb/{t.id}"

    return AdminTaskListResponse(
        tasks=[
            AdminTaskListItem(
                task_id=t.id,
                owner_type=t.owner_type,
                owner_id=t.owner_id,
                owner_email=(t.owner_id if t.owner_type == "user" else None),
                status=t.status,
                progress=t.progress,
                ready_count=t.ready_count,
                total_count=t.total_count,
                input_url=t.input_url,
                worker_api=t.worker_api,
                worker_task_id=t.worker_task_id,
                guid=t.guid,
                restart_count=t.restart_count or 0,
                pipeline_kind=(getattr(t, "pipeline_kind", None) or "rig"),
                error_message=_err_preview(t.error_message),
                video_ready=t.video_ready,
                content_rating=getattr(t, "content_rating", None),
                content_score=getattr(t, "content_score", None),
                content_classifier_version=getattr(t, "content_classifier_version", None),
                input_bytes=_admin_input_bytes(t),
                poster_url=_admin_poster_url(t),
                created_at=t.created_at,
                updated_at=t.updated_at,
                age_seconds=_task_age_seconds(t.created_at),
            )
            for t in tasks
        ],
        total=total,
        page=page,
        per_page=per_page
    )


@app.get("/api/admin/task/{task_id}/inspect", response_model=AdminTaskInspectResponse)
async def api_admin_task_inspect(
    task_id: str,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Extended task fields for admin overlay (admin only)."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _ib = getattr(task, "input_bytes", None)
    if _ib is not None:
        _ib = int(_ib)
    else:
        _ib = _task_cache_dir_size_bytes(task.id)

    _poster = None
    if task.status == "done" and _task_has_poster(task):
        _poster = f"/thumb/{task.id}"

    return AdminTaskInspectResponse(
        task_id=task.id,
        owner_type=task.owner_type,
        owner_id=task.owner_id,
        owner_email=(task.owner_id if task.owner_type == "user" else None),
        status=task.status,
        progress=task.progress,
        ready_count=task.ready_count,
        total_count=task.total_count,
        restart_count=task.restart_count or 0,
        input_url=task.input_url,
        input_type=task.input_type,
        pipeline_kind=(getattr(task, "pipeline_kind", None) or "rig"),
        input_bytes=_ib,
        poster_url=_poster,
        worker_api=task.worker_api,
        worker_task_id=task.worker_task_id,
        progress_page=task.progress_page,
        guid=task.guid,
        error_message=task.error_message,
        last_progress_at=task.last_progress_at,
        fbx_glb_output_url=task.fbx_glb_output_url,
        fbx_glb_model_name=task.fbx_glb_model_name,
        fbx_glb_ready=task.fbx_glb_ready,
        fbx_glb_error=task.fbx_glb_error,
        video_ready=task.video_ready,
        video_url=task.video_url,
        created_at=task.created_at,
        updated_at=task.updated_at,
        age_seconds=_task_age_seconds(task.created_at),
    )


@app.post("/api/admin/tasks/bulk-restart-count", response_model=AdminBulkAffectedResponse)
async def api_admin_bulk_restart_count(
    body: AdminBulkTaskIdsRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """
    Admin only. Для задач в status=error — полный requeue в created (как в карточке).
    Для остальных — только restart_count=0.
    """
    ids = list(dict.fromkeys([x for x in (body.task_ids or []) if x]))
    if not ids:
        return AdminBulkAffectedResponse(affected=0)
    n = 0
    for tid in ids:
        task = await get_task_by_id(db, tid)
        if not task:
            continue
        if task.status == "error":
            if not await admin_requeue_task_to_created(db, task):
                continue
        else:
            task.restart_count = 0
            task.updated_at = datetime.utcnow()
        n += 1
    if n:
        await db.commit()
    return AdminBulkAffectedResponse(affected=n)


@app.post("/api/admin/tasks/bulk-restart-count-recent", response_model=AdminBulkAffectedResponse)
async def api_admin_bulk_restart_count_recent(
    body: AdminBulkRestartCountRecentRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Set restart_count=0 for all tasks created within the last `hours` (admin only)."""
    hours = max(0.01, float(body.hours))
    cutoff = datetime.utcnow() - timedelta(hours=hours)
    r = await db.execute(
        update(Task)
        .where(Task.created_at >= cutoff)
        .values(restart_count=0, updated_at=datetime.utcnow())
    )
    await db.commit()
    return AdminBulkAffectedResponse(affected=int(r.rowcount or 0))


@app.post("/api/admin/tasks/bulk-requeue", response_model=AdminBulkAffectedResponse)
async def api_admin_bulk_requeue(
    body: AdminBulkTaskIdsRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Requeue tasks to status=created with cleared worker state (admin only)."""
    ids = list(dict.fromkeys([x for x in (body.task_ids or []) if x]))
    n = 0
    for tid in ids:
        task = await get_task_by_id(db, tid)
        if task:
            if await admin_requeue_task_to_created(db, task):
                n += 1
    if n:
        await db.commit()
    return AdminBulkAffectedResponse(affected=n)


@app.post("/api/admin/tasks/bulk-delete", response_model=AdminBulkAffectedResponse)
async def api_admin_bulk_delete_tasks(
    body: AdminBulkTaskIdsRequest,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """Delete tasks and on-disk artifacts (admin only)."""
    ids = list(dict.fromkeys([x for x in (body.task_ids or []) if x]))
    n = 0
    for tid in ids:
        if await admin_delete_task_full(db, tid):
            n += 1
    return AdminBulkAffectedResponse(affected=n)


@app.delete("/api/admin/task/{task_id}")
async def api_admin_delete_task(
    task_id: str,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """Delete a task by id including artifacts (admin only)."""
    ok = await admin_delete_task_full(db, task_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Task not found")
    return {"ok": True, "task_id": task_id}


@app.post("/api/admin/service/restart")
async def api_admin_restart_service(
    request: Request,
    admin: User = Depends(require_admin),
):
    """
    Restart backend service (admin only).
    Implementation: restart background worker in-process, then terminate the process.
    With systemd Restart=always, the service will come back up automatically.
    """
    import os
    import signal

    # Best-effort: restart background worker now (useful if process doesn't restart immediately)
    try:
        await restart_background_worker(request.app)
    except Exception as e:
        print(f"[Admin] Failed to restart background worker: {e}")

    async def _terminate_soon():
        await asyncio.sleep(0.5)
        os.kill(os.getpid(), signal.SIGTERM)

    asyncio.create_task(_terminate_soon())
    return {"ok": True, "message": "Service restart scheduled"}


@app.delete("/api/admin/tasks/all")
async def api_admin_delete_all_tasks(
    request: Request,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """
    Delete ALL tasks from database and restart service (admin only).
    DANGEROUS: This action cannot be undone!
    """
    import os
    import signal
    from database import Task
    from sqlalchemy import delete
    
    # Count tasks before deletion
    from sqlalchemy import func
    count_result = await db.execute(select(func.count(Task.id)))
    total_deleted = count_result.scalar() or 0
    
    # Delete all tasks
    await db.execute(delete(Task))
    await db.commit()
    
    print(f"[Admin] Deleted ALL {total_deleted} tasks by {admin.email}")
    
    # Schedule service restart
    async def _terminate_soon():
        await asyncio.sleep(1.0)
        os.kill(os.getpid(), signal.SIGTERM)

    asyncio.create_task(_terminate_soon())
    
    return {"ok": True, "deleted_count": total_deleted, "message": "All tasks deleted. Service restarting..."}


@app.post("/api/admin/tasks/purge-no-poster-video")
async def api_admin_purge_no_poster_video(
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """
    1) Purge terminal rows with no poster filename in JSON.
    2) Purge gallery-eligible rows whose poster/video URLs 404 on workers (files TTL-expired).
    Admin only — same as background jobs.
    """
    if not AUTOMATIC_TASK_DB_DELETION:
        raise HTTPException(
            status_code=403,
            detail="Automatic task DB deletion is disabled (set AUTOMATIC_TASK_DB_DELETION=1 to enable).",
        )
    a = await purge_tasks_without_poster_and_video(db)
    upstream_total = 0
    upstream_off = 0
    rounds = 0
    last_b: dict = {}
    batch = max(GALLERY_UPSTREAM_PURGE_BATCH, 200)
    for _ in range(500):
        b = await purge_gallery_upstream_dead_tasks(db, batch=batch, offset=upstream_off)
        last_b = b
        upstream_total += b["deleted"]
        rounds += 1
        if b["scanned"] == 0:
            break
        if b["deleted"] > 0:
            upstream_off = 0
        else:
            upstream_off += b["scanned"]
    print(
        f"[Admin] purge-no-poster-video by {admin.email}: string={a} "
        f"upstream_deleted={upstream_total} rounds={rounds} last={last_b}"
    )
    return {
        "ok": True,
        "string_purge": a,
        "upstream_purge": last_b,
        "upstream_deleted_total": upstream_total,
        "upstream_rounds": rounds,
    }


@app.post("/api/admin/cleanup")
async def api_admin_cleanup(
    request: Request,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """
    Manually trigger disk cleanup (admin only).
    Runs pressure cleanup until MIN_FREE_SPACE_GB is available.
    """
    import shutil
    
    # Get current disk stats
    disk_usage = shutil.disk_usage("/")
    initial_free_gb = disk_usage.free / (1024**3)
    
    # Run cleanup (task rows only if AUTOMATIC_TASK_DB_DELETION)
    from main import cleanup_disk_space
    result = await cleanup_disk_space(
        min_free_gb=MIN_FREE_SPACE_GB,
        db=db,
        delete_task_rows=AUTOMATIC_TASK_DB_DELETION,
    )
    
    # Get final disk stats
    disk_usage = shutil.disk_usage("/")
    final_free_gb = disk_usage.free / (1024**3)
    
    print(f"[Admin] Manual disk cleanup by {admin.email}: deleted {result['deleted_count']} items, freed {result['freed_gb']:.2f} GB")
    
    return {
        "ok": True,
        "initial_free_gb": round(initial_free_gb, 2),
        "final_free_gb": round(final_free_gb, 2),
        "freed_gb": round(result["freed_gb"], 2),
        "deleted_count": result["deleted_count"],
        "target_free_gb": MIN_FREE_SPACE_GB,
        "deleted_items": result.get("deleted_items", [])[:20]  # Limit to first 20 items
    }


def _dir_size_bytes(path: Path) -> int:
    """Sum file sizes under path (file or directory)."""
    if not path.exists():
        return 0
    total = 0
    try:
        if path.is_file():
            return path.stat().st_size
        for root, _dirs, files in os.walk(str(path)):
            for fn in files:
                fp = os.path.join(root, fn)
                try:
                    total += os.path.getsize(fp)
                except OSError:
                    pass
    except OSError:
        return 0
    return total


def _sqlite_db_path_and_bytes() -> Tuple[Optional[str], int]:
    """If DATABASE_URL is SQLite, return (path string, file size) or (None, 0)."""
    try:
        from sqlalchemy.engine.url import make_url

        u = make_url(DATABASE_URL)
    except Exception:
        return None, 0
    if not u.drivername.startswith("sqlite") or not u.database:
        return None, 0
    p = Path(u.database)
    if not p.is_absolute():
        p = (BASE_DIR / p).resolve()
    if not p.is_file():
        return str(p), 0
    try:
        return str(p), p.stat().st_size
    except OSError:
        return str(p), 0


@app.get("/api/admin/disk-stats")
async def api_admin_disk_stats(
    request: Request,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    """
    Get disk usage statistics (admin only).
    Includes per-directory size breakdown (GB) for main data categories.
    """
    import shutil

    disk_usage = shutil.disk_usage("/")

    # Count items in each cleanable directory
    task_cache_count = len(list(TASK_CACHE_DIR.iterdir())) if TASK_CACHE_DIR.exists() else 0
    glb_cache_count = len(list(GLB_CACHE_DIR.iterdir())) if GLB_CACHE_DIR.exists() else 0

    upload_dir = pathlib.Path(UPLOAD_DIR)
    upload_count = len(list(upload_dir.iterdir())) if upload_dir.exists() else 0

    videos_dir = pathlib.Path("/var/autorig/videos")
    videos_count = len(list(videos_dir.iterdir())) if videos_dir.exists() else 0

    task_b = _dir_size_bytes(TASK_CACHE_DIR)
    task_cache_max_gb = await get_effective_task_cache_max_gb(db)
    glb_b = _dir_size_bytes(GLB_CACHE_DIR)
    upload_b = _dir_size_bytes(upload_dir)
    videos_b = _dir_size_bytes(videos_dir)
    static_total_b = _dir_size_bytes(STATIC_DIR)
    static_assets_b = max(0, static_total_b - task_b - glb_b)
    db_path, db_b = _sqlite_db_path_and_bytes()

    used_b = disk_usage.used
    tracked_b = static_total_b + upload_b + videos_b + db_b
    other_b = max(0, used_b - tracked_b)

    def _gb(x: int) -> float:
        return round(x / (1024**3), 2)

    breakdown_gb = {
        "task_cache": _gb(task_b),
        "glb_cache": _gb(glb_b),
        "static_assets": _gb(static_assets_b),
        "uploads": _gb(upload_b),
        "videos": _gb(videos_b),
        "database_sqlite": _gb(db_b) if db_b > 0 else None,
        "other_on_disk": _gb(other_b),
    }

    return {
        "ok": True,
        "disk": {
            "total_gb": round(disk_usage.total / (1024**3), 2),
            "used_gb": round(disk_usage.used / (1024**3), 2),
            "free_gb": round(disk_usage.free / (1024**3), 2),
            "percent_used": round(disk_usage.used / disk_usage.total * 100, 1),
        },
        "breakdown_gb": breakdown_gb,
        "database_path": db_path,
        "cleanable_items": {
            "task_cache": task_cache_count,
            "glb_cache": glb_cache_count,
            "uploads": upload_count,
            "videos": videos_count,
        },
        "task_cache_bytes": task_b,
        "task_cache_max_gb": round(float(task_cache_max_gb), 4),
        "task_cache_max_gb_default": round(float(TASK_CACHE_MAX_GB), 4),
        "settings": {
            "min_free_space_gb": round(float(MIN_FREE_SPACE_GB), 2),
            "new_task_min_free_gb": round(float(NEW_TASK_MIN_FREE_GB), 2),
            "new_task_purge_max_freed_gb": round(float(NEW_TASK_PURGE_TASKS_MAX_FREED_GB), 2),
            "cleanup_interval_cycles": CLEANUP_CHECK_INTERVAL_CYCLES,
            "min_age_hours": CLEANUP_MIN_AGE_HOURS,
            "upload_pressure_cleanup_min_age_hours": round(float(UPLOAD_PRESSURE_CLEANUP_MIN_AGE_HOURS), 2),
            "gallery_db_purge_interval_cycles": GALLERY_DB_PURGE_INTERVAL_CYCLES,
            "automatic_task_db_deletion": AUTOMATIC_TASK_DB_DELETION,
            "task_cache_max_gb": round(float(task_cache_max_gb), 4),
            "task_cache_max_gb_default": round(float(TASK_CACHE_MAX_GB), 4),
        },
    }


@app.patch("/api/admin/settings/task-cache-max")
async def api_admin_settings_task_cache_max(
    body: AdminTaskCacheMaxUpdate,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db),
):
    row = await get_or_create_admin_overlay_counters(db)
    row.task_cache_max_gb = float(body.task_cache_max_gb)
    await db.commit()
    await db.refresh(row)
    return {"ok": True, "task_cache_max_gb": float(row.task_cache_max_gb)}


@app.post("/api/admin/tasks/restart-incomplete")
async def api_admin_restart_incomplete_tasks(
    request: Request,
    admin: User = Depends(require_admin),
    db: AsyncSession = Depends(get_db)
):
    """
    Restart all incomplete tasks (status: created, processing, error).
    Admin only. No age gate. Runs in background to avoid timeout.
    """
    from database import Task
    
    # Count incomplete tasks (V3 rows restart only as a new V3 attempt)
    result = await db.execute(
        select(Task).where(
            Task.status.in_(["created", "processing", "error"]),
            Task.pipeline_kind != "v3",
        )
    )
    incomplete_tasks = result.scalars().all()
    task_count = len(incomplete_tasks)
    
    if task_count == 0:
        return {"ok": True, "restarted_count": 0, "message": "No incomplete tasks found"}
    
    # Get task IDs to restart
    task_ids = [t.id for t in incomplete_tasks]
    admin_email = admin.email
    
    # Run restart in background
    async def restart_tasks_background():
        from database import AsyncSessionLocal, Task
        from workers import select_best_worker, send_task_to_worker
        from telegram_bot import broadcast_task_restarted, broadcast_bulk_restart_summary
        
        async with AsyncSessionLocal() as bg_db:
            restarted = 0
            errors = []
            
            for task_id in task_ids:
                try:
                    # Re-fetch task in this session
                    result = await bg_db.execute(select(Task).where(Task.id == task_id))
                    task = result.scalar_one_or_none()
                    if not task:
                        continue
                    
                    if not task.input_url:
                        errors.append(f"{task_id[:8]}: no input URL")
                        continue
                    
                    # Reset task fields
                    task.worker_api = None
                    task.worker_task_id = None
                    task.progress_page = None
                    task.guid = None
                    task.processing_started_at = None
                    task.source_attempt_count = 0
                    task.source_next_retry_at = None
                    task.output_urls = []
                    task.ready_urls = []
                    task.ready_count = 0
                    task.total_count = 0
                    task.status = "created"
                    task.error_message = None
                    task.video_url = None
                    task.video_ready = False
                    task.fbx_glb_output_url = None
                    task.fbx_glb_model_name = None
                    task.fbx_glb_ready = False
                    task.fbx_glb_error = None
                    task.viewer_prepared_glb_url = None
                    task.viewer_animations_glb_url = None
                    
                    # Select worker and send task
                    worker_url = await select_best_worker(db=bg_db)
                    if not worker_url:
                        task.status = "error"
                        task.error_message = "No workers available"
                        errors.append(f"{task_id[:8]}: no workers")
                        await bg_db.commit()
                        continue
                    
                    task.worker_api = worker_url
                    task.status = "processing"
                    
                    pk_ad = getattr(task, "pipeline_kind", None) or "rig"
                    if pk_ad not in ("rig", "convert"):
                        pk_ad = "rig"
                    send_result = await send_task_to_worker(
                        worker_url,
                        task.input_url,
                        task.input_type or "t_pose",
                        pipeline_kind=pk_ad,
                        viewer_environment=(
                            build_viewer_environment_from_settings(task.viewer_settings, app_url=APP_URL)
                            if pk_ad == "rig"
                            else None
                        ),
                    )
                    if not send_result.success:
                        task.status = "error"
                        task.error_message = send_result.error
                        errors.append(f"{task_id[:8]}: {send_result.error}")
                    else:
                        task.worker_task_id = send_result.task_id
                        task.progress_page = send_result.progress_page
                        task.guid = send_result.guid
                        task.output_urls = send_result.output_urls
                        await persist_validated_worker_viewer_artifacts(task, send_result)
                        task.total_count = len(send_result.output_urls)
                        task.status = "processing"
                        restarted += 1
                        
                        # Send Telegram notification for each restarted task
                        try:
                            await broadcast_task_restarted(task_id, reason="admin bulk restart", admin_email=admin_email)
                        except Exception as e:
                            print(f"[Admin] Failed to send restart notification: {e}")
                    
                    await bg_db.commit()
                    
                except Exception as e:
                    errors.append(f"{task_id[:8]}: {str(e)}")
            
            print(f"[Admin] Background restart complete: {restarted}/{len(task_ids)} tasks by {admin_email}")
            if errors:
                print(f"[Admin] Restart errors: {errors}")
            
            # Send summary notification
            try:
                await broadcast_bulk_restart_summary(len(task_ids), restarted, errors, admin_email)
            except Exception as e:
                print(f"[Admin] Failed to send bulk restart summary: {e}")
    
    # Start background task
    asyncio.create_task(restart_tasks_background())
    
    return {
        "ok": True,
        "total_incomplete": task_count,
        "message": f"Restarting {task_count} incomplete tasks in background..."
    }


# =============================================================================
# Upload Serving
# =============================================================================
@app.get("/u/{token}/{filename}")
async def serve_upload(token: str, filename: str):
    """Serve uploaded files"""
    filepath = os.path.join(UPLOAD_DIR, token, filename)
    if not os.path.exists(filepath):
        raise HTTPException(status_code=404, detail="File not found")
    return FileResponse(filepath)


# =============================================================================
# File & Video Proxy (to avoid Mixed Content issues)
# =============================================================================
import httpx
import asyncio
from fastapi.responses import StreamingResponse

@app.get("/api/video/{task_id}")
async def proxy_video(
    task_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    """Proxy video from worker to serve over HTTPS"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    local_video_path = Path("/var/autorig/videos") / f"{task_id}.mp4"
    if local_video_path.exists() and local_video_path.stat().st_size > 0:
        file_size = local_video_path.stat().st_size
        start, end = 0, file_size - 1
        status_code = 200
        range_header = request.headers.get("range")
        if range_header:
            match = re.fullmatch(r"bytes=(\d*)-(\d*)", range_header.strip(), re.IGNORECASE)
            if not match or (not match.group(1) and not match.group(2)):
                return Response(status_code=416, headers={"Content-Range": f"bytes */{file_size}"})
            if match.group(1):
                start = int(match.group(1))
                end = int(match.group(2)) if match.group(2) else file_size - 1
            else:
                suffix_length = int(match.group(2))
                start = max(0, file_size - suffix_length)
            end = min(end, file_size - 1)
            if start < 0 or start >= file_size or end < start:
                return Response(status_code=416, headers={"Content-Range": f"bytes */{file_size}"})
            status_code = 206

        async def stream_local_video():
            remaining = end - start + 1
            with local_video_path.open("rb") as source:
                source.seek(start)
                while remaining > 0:
                    chunk = source.read(min(64 * 1024, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    yield chunk

        local_headers = {
            "Content-Disposition": f'inline; filename="{task_id}_video.mp4"',
            "Cache-Control": "public, max-age=0, must-revalidate",
            "Content-Encoding": "identity",
            "Accept-Ranges": "bytes",
            "Content-Length": str(end - start + 1),
        }
        if status_code == 206:
            local_headers["Content-Range"] = f"bytes {start}-{end}/{file_size}"
        return StreamingResponse(
            stream_local_video(),
            status_code=status_code,
            media_type="video/mp4",
            headers=local_headers,
        )
    
    source_video_url = await _resolve_task_video_source_url(task)
    if not source_video_url:
        raise HTTPException(status_code=404, detail="Video not available")

    durable_video = lookup_cached_artifact(task_id, source_url=source_video_url)
    if durable_video:
        return _x_accel_artifact_response(
            durable_video,
            filename=Path(urlsplit(source_video_url).path).name or f"{task_id}.mp4",
            media_type="video/quicktime" if source_video_url.lower().endswith(".mov") else "video/mp4",
            as_attachment=False,
        )

    # Forward range headers so browser can seek to arbitrary frames.
    # Without 206 + Content-Range, timeline scrubbing in <video> is broken.
    upstream_headers: Dict[str, str] = {}
    range_header = request.headers.get("range")
    if range_header:
        upstream_headers["Range"] = range_header
    if_range = request.headers.get("if-range")
    if if_range:
        upstream_headers["If-Range"] = if_range

    client = worker_http_client(timeout=120.0)
    try:
        req = client.build_request("GET", source_video_url, headers=upstream_headers)
        worker_resp = await client.send(req, stream=True)
    except Exception:
        await client.aclose()
        raise HTTPException(status_code=502, detail="Video source unavailable")

    if worker_resp.status_code not in (200, 206):
        code = worker_resp.status_code if worker_resp.status_code in (401, 403, 404) else 502
        try:
            await worker_resp.aclose()
        finally:
            await client.aclose()
        raise HTTPException(status_code=code, detail="Video is unavailable")

    async def _close_stream_resources():
        try:
            await worker_resp.aclose()
        finally:
            await client.aclose()

    _source_lower = source_video_url.lower()
    if "_rig_preview.mp4" in _source_lower:
        _vname = f"{task_id}_rig_preview.mp4"
    elif "_video_small.mp4" in _source_lower:
        _vname = f"{task_id}_video_small.mp4"
    else:
        _vname = f"{task_id}_video.mp4"
    response_headers: Dict[str, str] = {
        "Content-Disposition": f'inline; filename="{_vname}"',
        "Cache-Control": "public, max-age=0, must-revalidate",
        # Prevent GZip middleware from wrapping video stream and breaking ranges.
        "Content-Encoding": "identity",
        "Accept-Ranges": "bytes",
    }

    content_length = worker_resp.headers.get("content-length")
    content_range = worker_resp.headers.get("content-range")
    etag = worker_resp.headers.get("etag")
    last_modified = worker_resp.headers.get("last-modified")
    if content_length:
        response_headers["Content-Length"] = content_length
    if content_range:
        response_headers["Content-Range"] = content_range
    if etag:
        response_headers["ETag"] = etag
    if last_modified:
        response_headers["Last-Modified"] = last_modified

    media_type = worker_resp.headers.get("content-type") or "video/mp4"
    return StreamingResponse(
        worker_resp.aiter_bytes(chunk_size=65536),
        status_code=worker_resp.status_code,
        media_type=media_type,
        headers=response_headers,
        background=BackgroundTask(_close_stream_resources),
    )


def _is_preview_asset(filename: str) -> bool:
    name = (filename or "").lower()
    if name.endswith((".png", ".jpg", ".jpeg", ".webp", ".gif", ".mp4", ".mov", ".html", ".mview", ".json")):
        return True
    if name.endswith(".glb") and ("model_prepared" in name or "prepared" in name):
        return True
    return False


async def _has_paid_access(
    db: AsyncSession,
    user: Optional[User],
    task_id: str,
    file_index: Optional[int]
) -> bool:
    if not user:
        return False
    result = await db.execute(
        select(TaskFilePurchase).where(
            TaskFilePurchase.task_id == task_id,
            TaskFilePurchase.user_email == user.email
        )
    )
    purchases = result.scalars().all()
    if any(p.file_index is None for p in purchases):
        return True
    task = await get_task_by_id(db, task_id)
    if task and _is_animal_download_task(task):
        return False
    if file_index is None:
        return False
    purchased_indices = {p.file_index for p in purchases if p.file_index is not None}
    return file_index in purchased_indices


def _x_accel_artifact_response(
    entry: Dict[str, Any],
    *,
    filename: str,
    media_type: str,
    as_attachment: bool,
) -> Response:
    """Let nginx serve an authorized cached file, including native ranges."""
    disposition = "attachment" if as_attachment else "inline"
    headers = {
        "X-Accel-Redirect": str(entry["internal_uri"]),
        "Content-Disposition": f'{disposition}; filename="{Path(filename).name}"',
        "Content-Type": media_type,
        "Content-Encoding": "identity",
        "Accept-Ranges": "bytes",
        "Cache-Control": "private, max-age=0" if as_attachment else "public, max-age=86400",
        "X-Artifact-Cache": "hit",
    }
    if entry.get("etag"):
        headers["ETag"] = str(entry["etag"])
    if entry.get("last_modified"):
        headers["Last-Modified"] = str(entry["last_modified"])
    return Response(status_code=200, headers=headers, media_type=media_type)


def _x_accel_glb_cache_response(
    path: Path,
    *,
    filename: str,
    headers: Optional[Dict[str, str]] = None,
) -> Response:
    """Serve a validated viewer GLB through nginx with native byte ranges."""
    root = Path(GLB_CACHE_DIR).resolve()
    candidate = Path(path).resolve(strict=True)
    try:
        relative = candidate.relative_to(root)
    except ValueError as exc:
        raise RuntimeError("GLB cache path escaped the configured root") from exc
    if not candidate.is_file():
        raise RuntimeError("GLB cache entry is not a regular file")
    internal_uri = "/_autorig_glb_cache/" + "/".join(
        quote(part, safe="") for part in relative.parts
    )
    response_headers: Dict[str, str] = {
        "X-Accel-Redirect": internal_uri,
        "Content-Disposition": f'inline; filename="{Path(filename).name}"',
        "Content-Type": "model/gltf-binary",
        "Content-Encoding": "identity",
        "Accept-Ranges": "bytes",
        "Cache-Control": "public, max-age=86400",
        "X-GLB-Cache": "hit",
    }
    response_headers.update(headers or {})
    return Response(
        status_code=200,
        headers=response_headers,
        media_type="model/gltf-binary",
    )


def _x_accel_task_cache_response(
    path: Path,
    *,
    filename: str,
    media_type: str,
) -> Response:
    """Serve an authorized owner download through nginx with native ranges."""
    root = Path(TASK_CACHE_DIR).resolve()
    candidate = Path(path).resolve(strict=True)
    try:
        relative = candidate.relative_to(root)
    except ValueError as exc:
        raise RuntimeError("task cache path escaped the configured root") from exc
    if not candidate.is_file():
        raise RuntimeError("task cache entry is not a regular file")
    internal_uri = "/_autorig_task_cache/" + "/".join(
        quote(part, safe="") for part in relative.parts
    )
    return Response(
        status_code=200,
        headers={
            "X-Accel-Redirect": internal_uri,
            "Content-Disposition": f'attachment; filename="{Path(filename).name}"',
            "Content-Type": media_type,
            "Content-Encoding": "identity",
            "Accept-Ranges": "bytes",
            "Cache-Control": "private, max-age=0",
            "X-Task-Cache": "hit",
        },
        media_type=media_type,
    )


@app.get("/api/file/{task_id}/{file_index}")
async def proxy_file(
    task_id: str,
    file_index: int,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Proxy file from worker to serve over HTTPS"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)
    
    ready_urls = task.ready_urls
    if file_index < 0 or file_index >= len(ready_urls):
        raise HTTPException(status_code=404, detail="File not found")
    
    file_url = ready_urls[file_index]
    filename = file_url.split("/")[-1]
    
    # Clean filename for download (remove GUID)
    clean_filename = filename
    import re
    clean_filename = re.sub(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}_', '', filename, flags=re.IGNORECASE)
    
    # Determine content type
    ext = clean_filename.split(".")[-1].lower()
    content_types = {
        "glb": "model/gltf-binary",
        "gltf": "model/gltf+json",
        "fbx": "application/octet-stream",
        "blend": "application/x-blender",
        "unitypackage": "application/octet-stream",
        "png": "image/png",
        "jpg": "image/jpeg",
        "jpeg": "image/jpeg",
        "webp": "image/webp",
        "gif": "image/gif",
        "mp4": "video/mp4",
        "mov": "video/quicktime",
        "json": "application/json",
    }
    content_type = content_types.get(ext, "application/octet-stream")

    durable_entry = lookup_cached_artifact(task_id, source_url=file_url)
    if durable_entry:
        return _x_accel_artifact_response(
            durable_entry,
            filename=clean_filename,
            media_type=content_type,
            as_attachment=True,
        )
    
    # Serve from local cache if present
    cached_path = TASK_CACHE_DIR / task_id / clean_filename
    if cached_path.exists():
        file_headers: Dict[str, str] = {"Cache-Control": "public, max-age=86400"}
        if content_type == "model/gltf-binary":
            file_headers["Content-Encoding"] = "identity"
        return FileResponse(
            cached_path,
            media_type=content_type,
            filename=clean_filename,
            headers=file_headers,
        )
    
    async def stream_file():
        async with worker_http_client() as client:
            async with client.stream("GET", file_url, timeout=120.0) as response:
                if response.status_code != 200:
                    return
                async for chunk in response.aiter_bytes(chunk_size=65536):
                    yield chunk
    
    stream_headers: Dict[str, str] = {
        "Content-Disposition": f"attachment; filename={clean_filename}",
        "Cache-Control": "public, max-age=86400",
    }
    if content_type == "model/gltf-binary":
        stream_headers["Content-Encoding"] = "identity"
    return StreamingResponse(
        stream_file(),
        media_type=content_type,
        headers=stream_headers,
    )


@app.get("/api/file/{task_id}/download/{filename:path}")
async def proxy_file_by_name(
    task_id: str,
    filename: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Proxy file from worker by filename to serve over HTTPS"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)

    # Old converter outputs may already be gone while the storage host still
    # owns protected viewer GLBs.  Expose only the fixed recovery filenames;
    # never turn this into arbitrary task-cache path access.
    recovery_files = _materialize_task_recovery_files(task)
    recovery_name = Path(unquote(filename)).name
    if recovery_name == filename and recovery_name in recovery_files:
        return _x_accel_task_cache_response(
            recovery_files[recovery_name],
            media_type="model/gltf-binary",
            filename=recovery_name,
        )
    
    # Search in output_urls first, then ready_urls
    file_url = None
    all_urls = (task.output_urls or []) + (task.ready_urls or [])
    
    for url in all_urls:
        url_clean = url.strip()
        if url_clean.endswith(filename) or filename in url_clean.split('/')[-1]:
            file_url = url_clean
            break
    
    if not file_url:
        raise HTTPException(status_code=404, detail="File not found")
    
    # Clean filename for download (remove GUID)
    clean_filename = filename
    import re
    clean_filename = re.sub(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}_', '', filename, flags=re.IGNORECASE)
    
    # Determine index in download list (for purchase checks)
    download_urls = (task.output_urls or []) if (task.output_urls and len(task.output_urls) > 0) else (task.ready_urls or [])
    file_index = None
    for idx, url in enumerate(download_urls):
        url_clean = (url or "").strip()
        if url_clean.endswith(filename) or filename in url_clean.split('/')[-1]:
            file_index = idx
            break
    
    # Determine content type
    ext = clean_filename.split(".")[-1].lower()
    content_types = {
        "glb": "model/gltf-binary",
        "gltf": "model/gltf+json",
        "fbx": "application/octet-stream",
        "blend": "application/x-blender",
        "unitypackage": "application/octet-stream",
        "png": "image/png",
        "jpg": "image/jpeg",
        "jpeg": "image/jpeg",
        "webp": "image/webp",
        "gif": "image/gif",
        "mp4": "video/mp4",
        "mov": "video/quicktime",
        "json": "application/json",
    }
    content_type = content_types.get(ext, "application/octet-stream")

    durable_entry = lookup_cached_artifact(task_id, source_url=file_url)
    if durable_entry:
        return _x_accel_artifact_response(
            durable_entry,
            filename=clean_filename,
            media_type=content_type,
            as_attachment=True,
        )
    
    if task.ga_client_id:
        asyncio.create_task(send_ga4_event(
            task.ga_client_id,
            "rig_downloaded",
            {"filename": clean_filename, "task_id": task_id}
        ))
    
    # Serve from local cache if present
    cached_path = TASK_CACHE_DIR / task_id / clean_filename
    if cached_path.exists():
        file_headers_dn: Dict[str, str] = {"Cache-Control": "public, max-age=86400"}
        if content_type == "model/gltf-binary":
            file_headers_dn["Content-Encoding"] = "identity"
        return FileResponse(
            cached_path,
            media_type=content_type,
            filename=clean_filename,
            headers=file_headers_dn,
        )
    
    async def stream_file():
        async with worker_http_client() as client:
            async with client.stream("GET", file_url, timeout=120.0) as response:
                if response.status_code != 200:
                    return
                async for chunk in response.aiter_bytes(chunk_size=65536):
                    yield chunk
    
    stream_headers_dn: Dict[str, str] = {
        "Content-Disposition": f"attachment; filename={clean_filename}",
        "Cache-Control": "public, max-age=86400",
    }
    if content_type == "model/gltf-binary":
        stream_headers_dn["Content-Encoding"] = "identity"
    return StreamingResponse(
        stream_file(),
        media_type=content_type,
        headers=stream_headers_dn,
    )


def _task_bundle_meta_cache_path(task_id: str) -> Path:
    return TASK_CACHE_DIR / task_id / ".meta" / "bundle.json"


_TASK_PREVIEW_SUFFIXES = (
    "_video.mp4",
    "_video_small.mp4",
    "_rig_preview.mp4",
    "_video_poster.jpg",
    "_threejs_video_poster.jpg",
)


def _task_primary_download_urls(task: Task) -> List[str]:
    urls = list(dict.fromkeys((task.ready_urls or []) + (task.output_urls or [])))
    return [
        url for url in urls
        if (
            not urlsplit(str(url)).path.lower().endswith(_TASK_PREVIEW_SUFFIXES)
            and not is_viewer_artifact_url(url)
        )
    ]


def _task_primary_download_names(task: Task) -> set[str]:
    return {
        _clean_filename_for_cache(url, task.guid)
        for url in _task_primary_download_urls(task)
    }


_RECOVERY_DELIVERABLES_DIR = Path(
    os.getenv("AUTORIG_DELIVERABLES_DIR", "/var/autorig/deliverables")
)


def _valid_recovery_glb(path: Path) -> bool:
    try:
        if not path.is_file() or path.stat().st_size < 12:
            return False
        with path.open("rb") as stream:
            return stream.read(4) == b"glTF"
    except OSError:
        return False


def _task_recovery_sources(task: Task) -> Dict[str, Path]:
    """Return protected local rig outputs that remain useful after worker expiry."""
    specs = {
        "model_prepared.glb": f"{task.id}_prepared.glb",
        "all_animations.glb": f"{task.id}_animations.glb",
    }
    recovered: Dict[str, Path] = {}
    for download_name, stored_name in specs.items():
        for root in (GLB_CACHE_DIR, _RECOVERY_DELIVERABLES_DIR):
            candidate = root / stored_name
            if _valid_recovery_glb(candidate):
                recovered[download_name] = candidate
                break
    return recovered


def _materialize_task_recovery_files(task: Task) -> Dict[str, Path]:
    """Hard-link protected outputs into the owner-download cache atomically."""
    sources = _task_recovery_sources(task)
    if not sources:
        return {}
    cache_dir = TASK_CACHE_DIR / str(task.id)
    cache_dir.mkdir(parents=True, exist_ok=True)
    materialized: Dict[str, Path] = {}
    for download_name, source in sources.items():
        destination = cache_dir / download_name
        if not _valid_recovery_glb(destination):
            temporary = cache_dir / f".{download_name}.{uuid.uuid4().hex}.tmp"
            try:
                try:
                    os.link(source, temporary)
                except OSError:
                    shutil.copy2(source, temporary)
                if not _valid_recovery_glb(temporary):
                    raise RuntimeError(f"invalid recovery artifact {source}")
                os.replace(temporary, destination)
            finally:
                temporary.unlink(missing_ok=True)
        materialized[download_name] = destination
    return materialized


def _bundle_meta_response(
    *,
    ready: bool,
    source: str,
    file_count: Optional[int] = None,
    total_size: Optional[int] = None,
    generated_at: Optional[str] = None,
    converter_version: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        "bundle_file_count": file_count if ready else None,
        "bundle_file_count_ready": bool(ready),
        "bundle_file_count_source": source,
        "bundle_total_size": total_size,
        "bundle_meta_generated_at": generated_at,
        "bundle_converter_version": converter_version,
    }


def _normalize_bundle_meta(raw: Any, *, source: str, worker_zip_url: Optional[str] = None) -> Optional[Dict[str, Any]]:
    if not isinstance(raw, dict):
        return None
    try:
        file_count = int(raw.get("bundle_file_count", raw.get("file_count", 0)) or 0)
    except Exception:
        file_count = 0
    if file_count <= 0:
        return None

    total_size_raw = raw.get("bundle_total_size", raw.get("zip_size"))
    try:
        total_size = int(total_size_raw) if total_size_raw is not None else None
    except Exception:
        total_size = None

    meta_source = str(raw.get("bundle_file_count_source") or raw.get("source") or source or "unknown")
    return _bundle_meta_response(
        ready=True,
        source=meta_source,
        file_count=file_count,
        total_size=total_size,
        generated_at=raw.get("bundle_meta_generated_at") or raw.get("generated_at"),
        converter_version=raw.get("bundle_converter_version") or raw.get("converter_version"),
    )


def _read_cached_task_bundle_meta(task_id: str, worker_zip_url: Optional[str]) -> Optional[Dict[str, Any]]:
    path = _task_bundle_meta_cache_path(task_id)
    if not path.exists():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None

    cached_zip_url = raw.get("bundle_worker_zip_url") or raw.get("worker_zip_url")
    if cached_zip_url and worker_zip_url and cached_zip_url != worker_zip_url:
        return None
    return _normalize_bundle_meta(raw, source="metadata_cache", worker_zip_url=worker_zip_url)


def _write_cached_task_bundle_meta(task_id: str, meta: Dict[str, Any]) -> None:
    try:
        path = _task_bundle_meta_cache_path(task_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, path)
    except Exception as e:
        print(f"[BundleMeta] Failed to write metadata cache for task {task_id}: {e}")


async def _worker_bundle_zip_available(zip_url: str) -> bool:
    try:
        async with worker_http_client(timeout=6.0, follow_redirects=True) as client:
            # A one-byte Range can succeed through the public gateway even when
            # a normal full response is rejected as too large.
            async with client.stream("GET", zip_url) as response:
                return response.status_code in (200, 206)
    except Exception:
        return False


async def _load_task_bundle_meta(
    task: Task,
    *,
    fallback_file_count: int = 0,
    fallback_total_size: int = 0,
) -> Dict[str, Any]:
    zip_url = resolve_worker_full_bundle_zip_url(task)
    cached_meta = _read_cached_task_bundle_meta(task.id, zip_url)
    primary_file_count = len(_task_primary_download_urls(task))

    if fallback_file_count > 0:
        local_bundle_path = _task_bundle_meta_cache_path(task.id).parent / "primary-bundle.zip"
        local_bundle_size = (
            local_bundle_path.stat().st_size
            if local_bundle_path.is_file()
            else int(fallback_total_size or 0)
        )
        return _bundle_meta_response(
            ready=True,
            source="fallback_cache",
            file_count=int(fallback_file_count),
            total_size=local_bundle_size,
        )

    if zip_url:
        worker_zip_available = await _worker_bundle_zip_available(zip_url)
        meta_url = f"{zip_url}.meta.json"
        try:
            async with worker_http_client(timeout=6.0, follow_redirects=True) as client:
                response = await client.get(meta_url, headers={"Accept": "application/json"})
            if response.status_code == 200:
                worker_meta = _normalize_bundle_meta(
                    response.json(),
                    source="worker_meta",
                    worker_zip_url=zip_url,
                )
                if worker_meta and worker_zip_available:
                    if primary_file_count > 0:
                        worker_meta["bundle_file_count"] = primary_file_count
                    worker_meta["bundle_file_count_source"] = "worker_meta"
                    worker_meta_cache = dict(worker_meta)
                    worker_meta_cache["worker_zip_url"] = zip_url
                    _write_cached_task_bundle_meta(task.id, worker_meta_cache)
                    return worker_meta
        except Exception as e:
            print(f"[BundleMeta] Worker metadata unavailable for task {task.id}: {e}")

        if worker_zip_available:
            return _bundle_meta_response(
                ready=False,
                source="worker_meta_missing",
            )

    if cached_meta and cached_meta.get("bundle_file_count_source") == "fallback_cache":
        return cached_meta

    return _bundle_meta_response(
        ready=False,
        source="unknown" if task.status == "done" else "task_not_done",
    )


async def task_download_recovery_state(task: Task) -> Dict[str, Any]:
    """Whether this task can still be downloaded, and what to offer if not.

    Files live on the converter, which evicts its output whenever it needs the
    space, so a finished task quietly stops being downloadable. When that
    happens the only useful answer is to rebuild it - which is possible exactly
    when the original upload is still on this box.
    """
    state: Dict[str, Any] = {
        "downloads_expired": False,
        "restart_available": False,
        "restart_reason": "",
    }
    if task.status != "done":
        return state

    # A protected prepared model plus animation GLB is still a downloadable
    # rig even when the converter has evicted its larger format bundle.
    if _task_recovery_sources(task):
        return state

    urls = _task_primary_download_urls(task)
    if not urls:
        return state
    if lookup_cached_artifact(task.id, role="full_bundle"):
        return state
    if all(lookup_cached_artifact(task.id, source_url=url) for url in urls):
        return state
    if _has_complete_primary_task_cache(task):
        return state
    try:
        async with worker_http_client(timeout=8.0, follow_redirects=True) as client:
            if await _probe_http_asset_reachable(client, urls[0]):
                return state
    except Exception:
        # Cannot reach the worker right now: that is an outage, not an expiry,
        # and telling the user to re-run would throw away a good result.
        return state

    state["downloads_expired"] = True
    source = str(task.input_url or "")
    token = _extract_upload_token_from_input_url(source)
    upload_path = _upload_path_for_token(token) if token else None
    if upload_path is not None and upload_path.is_dir() and any(upload_path.iterdir()):
        state["restart_available"] = True
        state["restart_reason"] = "source_available"
    elif source.startswith(("http://", "https://")) and not token:
        # Pasted link rather than an upload: the pipeline can fetch it again.
        state["restart_available"] = True
        state["restart_reason"] = "source_is_remote_url"
    else:
        state["restart_reason"] = "source_deleted"
    return state


@app.get("/api/task/{task_id}/cached-files")
async def api_task_cached_files(
    task_id: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """
    Get list of cached files for a task.
    Returns files from /static/tasks/{task_id}/ if cached,
    otherwise triggers caching and returns status.
    """
    from urllib.parse import quote

    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)
    
    cache_dir = TASK_CACHE_DIR / task_id
    primary_names = _task_primary_download_names(task)
    recovery_files = _materialize_task_recovery_files(task)
    downloadable_names = primary_names | set(recovery_files)
    
    # If files are already cached, return them
    if cache_dir.exists():
        files = []
        total_size = 0
        for f in sorted(cache_dir.iterdir()):
            if f.is_file() and f.name in downloadable_names and not f.name.endswith('.tmp'):
                size = f.stat().st_size
                total_size += size
                files.append({
                    "name": f.name,
                    "size": size,
                    "url": f"/api/file/{task_id}/download/{quote(f.name)}"
                })
        
        if files:
            bundle_meta = await _load_task_bundle_meta(
                task,
                fallback_file_count=len(files),
                fallback_total_size=total_size,
            )
            return {
                "cached": True,
                "task_id": task_id,
                "files": files,
                "total_size": total_size,
                "file_count": len(files),
                **bundle_meta,
            }

    durable_files = []
    durable_total = 0
    for source_url in _task_primary_download_urls(task):
        entry = lookup_cached_artifact(task_id, source_url=source_url)
        if not entry:
            continue
        name = _clean_filename_for_cache(source_url, task.guid)
        size = int(entry.get("size") or 0)
        durable_total += size
        durable_files.append({
            "name": name,
            "size": size,
            "url": f"/api/file/{task_id}/download/{quote(name)}",
        })
    durable_bundle = lookup_cached_artifact(task_id, role="full_bundle")
    if durable_files or durable_bundle:
        file_count = len(durable_files)
        bundle_size = int((durable_bundle or {}).get("size") or 0)
        return {
            "cached": True,
            "task_id": task_id,
            "files": durable_files,
            "total_size": durable_total,
            "file_count": file_count,
            "bundle_file_count": file_count or None,
            "bundle_file_count_ready": bool(file_count),
            "bundle_file_count_source": "durable_cache",
            "bundle_total_size": bundle_size or durable_total,
            "artifact_cache_status": task.artifact_cache_status,
        }
    
    # If task is done but not cached yet, enqueue the durable worker. Never
    # download synchronously from a user request: global/per-worker limits must
    # apply equally to automatic and click-triggered caching.
    if task.status == "done" and (task.ready_urls or task.output_urls):
        try:
            from artifact_cache import enqueue_artifact_cache

            await enqueue_artifact_cache(db, task)
            await db.commit()
        except Exception as exc:
            await db.rollback()
            print(f"[ArtifactCache] click enqueue failed for {task_id}: {exc}")
        recovery = await task_download_recovery_state(task)
        return {
            "cached": False,
            "task_id": task_id,
            "files": [],
            "total_size": int(task.artifact_cache_bytes or 0),
            "file_count": int(task.artifact_cache_file_count or 0),
            "message": "Files are being copied to durable storage",
            "artifact_cache_status": task.artifact_cache_status or "pending",
            "errors": [task.artifact_cache_error] if task.artifact_cache_error else [],
            **recovery,
            **_bundle_meta_response(ready=False, source="durable_cache_pending"),
        }
    
    # Task not ready yet
    bundle_meta = (
        await _load_task_bundle_meta(task)
        if task.status == "done"
        else _bundle_meta_response(ready=False, source="task_not_done")
    )
    recovery = await task_download_recovery_state(task)
    if recovery["downloads_expired"]:
        message = (
            "The generated files are no longer stored. Re-run the task to build "
            "a fresh set of downloads."
            if recovery["restart_available"]
            else "The generated files are no longer stored, and the original "
            "model is gone too. Upload it again to rebuild the rig."
        )
    else:
        message = "Task not completed yet" if task.status != "done" else "No files to cache"
    return {
        "cached": False,
        "task_id": task_id,
        "files": [],
        "total_size": 0,
        "file_count": 0,
        "message": message,
        **recovery,
        **bundle_meta,
    }


async def _ensure_purchased_worker_bundle_zip_url(
    db: AsyncSession,
    user: Optional[User],
    request: Request,
    task_id: str,
    *,
    verify_worker_byte: bool,
) -> Tuple[Task, Optional[str]]:
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    _require_task_download_access(task=task, user=user, request=request)
    if task.status != "done":
        raise HTTPException(status_code=400, detail="Task is not completed yet")
    zip_url = resolve_worker_full_bundle_zip_url(task)

    if verify_worker_byte and zip_url:
        try:
            async with worker_http_client(timeout=30.0) as client:
                async with client.stream(
                    "GET",
                    zip_url,
                    follow_redirects=True,
                    headers={"Range": "bytes=0-0"},
                ) as r:
                    if r.status_code not in (200, 206):
                        raise HTTPException(
                            status_code=404,
                            detail=f"Worker bundle not available (HTTP {r.status_code})",
                        )
        except HTTPException:
            raise
        except Exception as e:
            raise HTTPException(status_code=502, detail=f"Worker bundle check failed: {e}") from e

    return task, zip_url


_WORKER_BUNDLE_RANGE_CHUNK_BYTES = 8 * 1024 * 1024
_WORKER_BUNDLE_RANGE_ATTEMPTS = 3


def _parse_single_http_byte_range(range_header: Optional[str], total_size: int) -> Tuple[int, int, bool]:
    """Parse one RFC 7233 byte range for a known-size artifact."""
    if total_size <= 0:
        raise ValueError("artifact size must be positive")
    value = str(range_header or "").strip()
    if not value:
        return 0, total_size - 1, False
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", value, flags=re.IGNORECASE)
    if not match or (not match.group(1) and not match.group(2)):
        raise ValueError("invalid or multipart byte range")
    if match.group(1):
        start = int(match.group(1))
        end = int(match.group(2)) if match.group(2) else total_size - 1
    else:
        suffix_size = int(match.group(2))
        if suffix_size <= 0:
            raise ValueError("invalid suffix byte range")
        start = max(0, total_size - suffix_size)
        end = total_size - 1
    end = min(end, total_size - 1)
    if start < 0 or start >= total_size or end < start:
        raise ValueError("unsatisfiable byte range")
    return start, end, True


async def _probe_worker_file_range(url: str) -> Dict[str, Any]:
    """Get worker artifact size without asking the relay to buffer the full body."""
    timeout = httpx.Timeout(connect=30.0, read=60.0, write=30.0, pool=30.0)
    try:
        async with worker_http_client(timeout=timeout, follow_redirects=True) as client:
            async with client.stream("GET", url, headers={"Range": "bytes=0-0"}) as response:
                if response.status_code != 206:
                    raise HTTPException(
                        status_code=404 if response.status_code == 404 else 502,
                        detail=f"Worker bundle range probe returned HTTP {response.status_code}",
                    )
                content_range = str(response.headers.get("Content-Range") or "")
                match = re.fullmatch(r"bytes\s+0-0/(\d+)", content_range, flags=re.IGNORECASE)
                if not match or int(match.group(1)) <= 0:
                    raise HTTPException(status_code=502, detail="Worker bundle returned invalid Content-Range")
                return {
                    "total_size": int(match.group(1)),
                    "content_type": response.headers.get("Content-Type") or "application/zip",
                    "etag": response.headers.get("ETag"),
                    "last_modified": response.headers.get("Last-Modified"),
                }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Worker bundle range probe failed: {exc}") from exc


async def _iter_worker_file_ranges(
    url: str,
    start: int,
    end: int,
    *,
    total_size: int,
    chunk_bytes: int = _WORKER_BUNDLE_RANGE_CHUNK_BYTES,
):
    """Yield verified relay-friendly ranges, buffering one chunk before publishing it."""
    timeout = httpx.Timeout(connect=30.0, read=180.0, write=30.0, pool=30.0)
    position = start
    async with worker_http_client(timeout=timeout, follow_redirects=True) as client:
        while position <= end:
            range_end = min(end, position + max(1, int(chunk_bytes)) - 1)
            expected_length = range_end - position + 1
            payload: Optional[bytes] = None
            last_error: Optional[Exception] = None
            for _attempt in range(_WORKER_BUNDLE_RANGE_ATTEMPTS):
                try:
                    async with client.stream(
                        "GET",
                        url,
                        headers={"Range": f"bytes={position}-{range_end}"},
                    ) as response:
                        if response.status_code != 206:
                            raise RuntimeError(f"range request returned HTTP {response.status_code}")
                        content_range = str(response.headers.get("Content-Range") or "")
                        expected_range = f"bytes {position}-{range_end}/{total_size}"
                        if content_range.lower() != expected_range.lower():
                            raise RuntimeError(f"unexpected Content-Range {content_range!r}")
                        candidate = await response.aread()
                        if len(candidate) != expected_length:
                            raise RuntimeError(
                                f"range returned {len(candidate)} bytes, expected {expected_length}"
                            )
                        payload = candidate
                        break
                except Exception as exc:
                    last_error = exc
            if payload is None:
                raise RuntimeError(
                    f"worker bundle range {position}-{range_end} failed after "
                    f"{_WORKER_BUNDLE_RANGE_ATTEMPTS} attempts: {last_error}"
                )
            yield payload
            position = range_end + 1


async def _proxy_worker_bundle_by_ranges(url: str, filename: str, request: Request) -> StreamingResponse:
    """Stream a large worker ZIP without requiring a full response through the farm relay."""
    probe = await _probe_worker_file_range(url)
    total_size = int(probe["total_size"])
    try:
        start, end, is_partial = _parse_single_http_byte_range(
            request.headers.get("range"),
            total_size,
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=416,
            detail=str(exc),
            headers={"Content-Range": f"bytes */{total_size}"},
        ) from exc

    headers = {
        "Content-Disposition": f'attachment; filename="{filename}"',
        "Cache-Control": "private, max-age=0",
        "Access-Control-Allow-Origin": "*",
        "X-Content-Type-Options": "nosniff",
        "Content-Encoding": "identity",
        "Accept-Ranges": "bytes",
        "Content-Length": str(end - start + 1),
    }
    if is_partial:
        headers["Content-Range"] = f"bytes {start}-{end}/{total_size}"
    if probe.get("etag"):
        headers["ETag"] = str(probe["etag"])
    if probe.get("last_modified"):
        headers["Last-Modified"] = str(probe["last_modified"])
    return StreamingResponse(
        _iter_worker_file_ranges(url, start, end, total_size=total_size),
        status_code=206 if is_partial else 200,
        media_type=str(probe.get("content_type") or "application/zip"),
        headers=headers,
    )


async def _build_task_bundle_zip_from_cache(task: Task) -> Response:
    urls_to_cache = _task_primary_download_urls(task)
    expected_names = _task_primary_download_names(task)
    cache_dir = TASK_CACHE_DIR / task.id
    recovery_files = _materialize_task_recovery_files(task)
    bundle_names = expected_names | set(recovery_files)
    if urls_to_cache and not recovery_files:
        await cache_task_files(task.id, urls_to_cache, task.guid)

    files = [
        p for p in sorted(cache_dir.iterdir())
        if (
            p.is_file()
            and p.name in bundle_names
            and not p.name.endswith(".tmp")
            and not p.name.startswith(".")
        )
    ] if cache_dir.exists() else []
    if not files:
        recovery = await task_download_recovery_state(task)
        raise HTTPException(
            status_code=404,
            detail=(
                "These files are no longer stored. Re-run the task to build a "
                "fresh set of downloads."
                if recovery["restart_available"]
                else "These files are no longer stored, and the original model is "
                "gone too. Upload it again to rebuild the rig."
            ),
        )

    safe_guid = (task.guid or task.id).strip()
    bundle_dir = cache_dir / ".meta"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    zip_path = bundle_dir / "primary-bundle.zip"
    temp_zip_path = bundle_dir / f".primary-bundle.{uuid.uuid4().hex}.tmp"
    with zipfile.ZipFile(temp_zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in files:
            zf.write(file_path, arcname=file_path.name)
    os.replace(temp_zip_path, zip_path)

    fallback_meta = _bundle_meta_response(
        ready=True,
        source="fallback_cache",
        file_count=len(files),
        total_size=zip_path.stat().st_size if zip_path.exists() else None,
        generated_at=datetime.utcnow().isoformat(timespec="seconds") + "Z",
    )
    fallback_meta_cache = dict(fallback_meta)
    fallback_meta_cache["worker_zip_url"] = resolve_worker_full_bundle_zip_url(task)
    _write_cached_task_bundle_meta(task.id, fallback_meta_cache)

    return _x_accel_task_cache_response(
        zip_path,
        media_type="application/zip",
        filename=f"{safe_guid}.zip",
    )


def _has_complete_primary_task_cache(task: Task) -> bool:
    expected_names = _task_primary_download_names(task)
    if not expected_names:
        return False
    cache_dir = TASK_CACHE_DIR / task.id
    return all((cache_dir / name).is_file() for name in expected_names)


@app.get("/api/task/{task_id}/downloads/bundle-url")
async def api_task_worker_bundle_url(
    task_id: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """
    Validate download access and return the stable same-origin bundle URL.
    Worker availability is handled by /bundle.zip, which can fall back to cached primary files.
    """
    await _ensure_purchased_worker_bundle_zip_url(
        db, user, request, task_id, verify_worker_byte=False
    )

    return {"task_id": task_id, "url": f"/api/task/{task_id}/bundle.zip"}


async def _notify_task_bundle_download(task_id: str, actor: str) -> None:
    try:
        from telegram_bot import broadcast_full_bundle_download
        await broadcast_full_bundle_download(task_id, actor)
    except Exception as exc:
        print(f"[Bundle] Download notification failed for task {task_id}: {exc}")


def _schedule_task_bundle_download_notification(task_id: str, user: Optional[User]) -> None:
    actor = user.email if user and user.email else "anonymous owner"
    try:
        asyncio.create_task(_notify_task_bundle_download(task_id, actor))
    except Exception as exc:
        print(f"[Bundle] Could not schedule download notification for task {task_id}: {exc}")


async def _stream_purchased_task_bundle_zip(
    task_id: str,
    user: Optional[User],
    request: Request,
    db: AsyncSession,
) -> StreamingResponse:
    """Stream full-task ZIP from worker over HTTPS (same checks as bundle-url except byte probe)."""
    task, zip_url = await _ensure_purchased_worker_bundle_zip_url(
        db, user, request, task_id, verify_worker_byte=False
    )
    _schedule_task_bundle_download_notification(task_id, user)

    safe_guid = (task.guid or task_id).strip()
    filename = f"{safe_guid}.zip"
    durable_bundle = lookup_cached_artifact(task_id, role="full_bundle")
    if durable_bundle:
        return _x_accel_artifact_response(
            durable_bundle,
            filename=filename,
            media_type="application/zip",
            as_attachment=True,
        )
    if _has_complete_primary_task_cache(task):
        return await _build_task_bundle_zip_from_cache(task)
    if zip_url:
        try:
            return await _proxy_worker_bundle_by_ranges(zip_url, filename, request)
        except HTTPException as exc:
            print(f"[Bundle] Worker ZIP unavailable for task {task_id}: {exc.detail}; building fallback")
    else:
        print(f"[Bundle] Worker ZIP URL unresolved for task {task_id}; building fallback")
    return await _build_task_bundle_zip_from_cache(task)


@app.get("/api/task/{task_id}/downloads/bundle")
async def api_task_download_bundle(
    task_id: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """
    Stream worker ZIP over HTTPS (proxied). Same purchase checks as bundle-url; avoids http:// worker in the browser.
    """
    return await _stream_purchased_task_bundle_zip(task_id, user, request, db)


@app.get("/api/task/{task_id}/bundle.zip")
async def api_task_download_bundle_zip(
    task_id: str,
    request: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Same as /downloads/bundle — stable path next to model.glb / prepared.glb (avoids missing route on some deploys)."""
    return await _stream_purchased_task_bundle_zip(task_id, user, request, db)


@app.get("/api/task/{task_id}/viewer")
async def api_proxy_viewer(
    task_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Proxy 3D viewer HTML file from worker to avoid mixed content issues"""
    import re
    from urllib.parse import urlparse, urljoin
    
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Find viewer HTML file
    viewer_url = None
    if task.ready_urls:
        viewer_url = find_file_by_pattern(task.ready_urls, ".html", "100k")
    
    if not viewer_url:
        raise HTTPException(status_code=404, detail="Viewer file not found")
    
    # Get base URL from viewer_url (e.g., http://5.129.157.224:5132)
    parsed = urlparse(viewer_url)
    worker_base = f"{parsed.scheme}://{parsed.netloc}"
    
    # Proxy the HTML file
    async with worker_http_client() as client:
        try:
            response = await client.get(viewer_url, timeout=30.0, follow_redirects=True)
            response.raise_for_status()
            
            # Get HTML content
            html_content = response.text
            
            # Replace relative paths with proxy URLs
            # Extract GUID from viewer URL
            guid_match = re.search(r'/converter/glb/([a-f0-9\-]+)/', viewer_url)
            if guid_match:
                guid = guid_match.group(1)
            else:
                guid = task.guid or task_id
            
            converter_base = f"/converter/glb/{guid}"
            from urllib.parse import quote
            
            # Strategy: Replace paths in two passes to avoid recursion
            # First pass: Find and replace paths that are NOT inside viewer-resource URLs
            # Use negative lookahead to ensure we don't touch already replaced paths
            
            # Replace absolute paths: "/converter/glb/..." 
            # Only match if NOT followed by viewer-resource in the same attribute/string
            def replace_absolute_path(match):
                quote_char = match.group(1)
                path = match.group(2)
                # Double check - if path somehow contains our proxy, skip
                if '/api/task/' in path or 'viewer-resource' in path:
                    return match.group(0)
                encoded_path = quote(path, safe='/')
                return f'{quote_char}/api/task/{task_id}/viewer-resource?path={encoded_path}{quote_char}'
            
            # Use negative lookahead to avoid matching inside already replaced URLs
            html_content = re.sub(
                r'(["\'])(/converter/glb/[^"\']+)(["\'])(?![^"\']*viewer-resource)',
                replace_absolute_path,
                html_content
            )
            
            # Replace relative paths: "./file.mview", "../file.mview"
            def replace_relative_path(match):
                quote_char = match.group(1)
                rel_path = match.group(2).lstrip('./')
                if '/api/task/' in rel_path or 'viewer-resource' in rel_path:
                    return match.group(0)
                if not rel_path.startswith(guid):
                    full_path = f"{converter_base}/{guid}_100k/{rel_path}"
                else:
                    full_path = f"{converter_base}/{rel_path}"
                encoded_path = quote(full_path, safe='/')
                return f'{quote_char}/api/task/{task_id}/viewer-resource?path={encoded_path}{quote_char}'
            
            html_content = re.sub(
                r'(["\'])(\.?\.?/[^"\']+\.(mview|json|png|jpg|jpeg|webp)[^"\']*)(["\'])(?![^"\']*viewer-resource)',
                replace_relative_path,
                html_content
            )
            
            # Handle bare filenames (e.g., "model.mview")
            def replace_bare_filename(match):
                quote_char = match.group(1)
                filename = match.group(2)
                closing_quote = match.group(3)
                if '/api/task/' in filename or 'viewer-resource' in filename:
                    return match.group(0)
                full_path = f"{converter_base}/{guid}_100k/{filename}"
                encoded_path = quote(full_path, safe='/')
                return f'{quote_char}/api/task/{task_id}/viewer-resource?path={encoded_path}{closing_quote}'
            
            html_content = re.sub(
                r'(["\'])([^/"\']+\.(mview|json|png|jpg|jpeg|webp))(["\'])(?![^"\']*viewer-resource)',
                replace_bare_filename,
                html_content
            )
            
            # Handle paths in JavaScript (src=, href=, etc.) - be more careful
            def replace_js_path(match):
                attr = match.group(1)
                path = match.group(2)
                if '/api/task/' in path or 'viewer-resource' in path:
                    return match.group(0)
                encoded_path = quote(path, safe='/')
                return f'{attr}="/api/task/{task_id}/viewer-resource?path={encoded_path}"'
            
            html_content = re.sub(
                r'(src|href|url|load)\s*[:=]\s*["\']?(/converter/glb/[^"\'\s\)]+)["\']?(?![^"\']*viewer-resource)',
                replace_js_path,
                html_content
            )
            
            # Return as HTML with proper headers
            return Response(
                content=html_content,
                media_type="text/html",
                headers={
                    "X-Frame-Options": "SAMEORIGIN",
                    "Cache-Control": "public, max-age=3600"
                }
            )
        except httpx.RequestError as e:
            raise HTTPException(status_code=502, detail=f"Failed to fetch viewer: {str(e)}")
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail="Viewer not available")


@app.get("/api/task/{task_id}/viewer-resource")
async def api_proxy_viewer_resource(
    task_id: str,
    path: str,
    db: AsyncSession = Depends(get_db)
):
    """Proxy resources (like .mview files) for the 3D viewer"""
    from urllib.parse import unquote
    
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Get worker base URL
    if not task.worker_api:
        raise HTTPException(status_code=404, detail="Worker info not found")
    
    from workers import get_worker_base_url
    worker_base = get_worker_base_url(task.worker_api)
    
    # Decode path (in case it was double-encoded or has quotes)
    path = unquote(path)
    # Remove any leading/trailing quotes that might have been included
    path = path.strip("'\"")
    
    # Construct full URL
    resource_url = f"{worker_base}{path}"
    
    # Proxy the resource
    async with worker_http_client() as client:
        try:
            response = await client.get(resource_url, timeout=30.0, follow_redirects=True)
            response.raise_for_status()
            
            # Determine content type
            content_type = response.headers.get("content-type", "application/octet-stream")
            if not content_type or content_type == "application/octet-stream":
                if path.endswith(".mview"):
                    content_type = "application/octet-stream"
                elif path.endswith(".png"):
                    content_type = "image/png"
                elif path.endswith(".jpg") or path.endswith(".jpeg"):
                    content_type = "image/jpeg"
                elif path.endswith(".json"):
                    content_type = "application/json"
            
            return Response(
                content=response.content,
                media_type=content_type,
                headers={
                    "Cache-Control": "public, max-age=3600",
                    "Access-Control-Allow-Origin": "*"
                }
            )
        except httpx.RequestError as e:
            raise HTTPException(status_code=502, detail=f"Failed to fetch resource: {str(e)}")
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail="Resource not available")


# =============================================================================
# Model File Proxy Endpoints (for 3D viewer)
# =============================================================================
def _find_file_in_ready_urls(ready_urls: list, pattern: str, extension: str = None) -> Optional[str]:
    """Find a file in ready_urls matching the pattern (case-insensitive).
    
    Args:
        ready_urls: List of URLs to search
        pattern: Pattern to match (case-insensitive)
        extension: Optional extension filter (e.g., ".glb") - must match exactly
    
    Returns:
        First matching URL (trimmed) or None
    """
    pattern_lower = pattern.lower()
    for url in ready_urls:
        url_clean = url.strip()  # Remove trailing whitespace
        if pattern_lower in url_clean.lower():
            if extension:
                if url_clean.lower().endswith(extension.lower()):
                    return canonical_worker_artifact_url(url_clean)
            else:
                return canonical_worker_artifact_url(url_clean)
    return None


def _find_exact_file_in_ready_urls(ready_urls: list, filename: str) -> Optional[str]:
    """Find a URL whose decoded path basename exactly matches ``filename``."""
    filename_lower = str(filename or "").strip().lower()
    if not filename_lower:
        return None
    for url in ready_urls:
        url_clean = str(url or "").strip()
        if not url_clean:
            continue
        basename = Path(unquote(urlparse(url_clean).path)).name.lower()
        if basename == filename_lower:
            return url_clean
    return None


BLUEPRINT_SKELETON_SUFFIX = "_skeleton.json"
BLUEPRINT_RIG_PREVIEW_SUFFIX = "_rig_preview.mp4"


def _is_animal_task(task: Task) -> bool:
    return str(getattr(task, "input_type", "") or "").strip().lower() == "animal"


def _find_cached_blueprint_file(task_id: str, guid: Optional[str], suffix: str) -> Optional[Path]:
    cache_dir = TASK_CACHE_DIR / task_id
    if not cache_dir.exists():
        return None
    if suffix == BLUEPRINT_SKELETON_SUFFIX:
        names = ["skeleton.json"]
    elif suffix == BLUEPRINT_RIG_PREVIEW_SUFFIX:
        names = ["rig_preview.mp4"]
    else:
        names = []
    if guid:
        names.append(f"{guid}{suffix}")
    for name in names:
        path = cache_dir / name
        if path.exists() and path.is_file() and path.stat().st_size > 0:
            return path
    # Skeleton variants such as ``dog_front_skeleton.json`` are diagnostic
    # outputs and must never replace the task's canonical skeleton.
    if suffix == BLUEPRINT_SKELETON_SUFFIX:
        return None
    matches = sorted(cache_dir.glob(f"*{suffix}"))
    for path in matches:
        if path.is_file() and path.stat().st_size > 0:
            return path
    return None


async def _remote_file_exists(url: str) -> bool:
    try:
        async with worker_http_client(timeout=4.0, follow_redirects=True) as client:
            resp = await client.head(url)
            if 200 <= resp.status_code < 400:
                return True
            if resp.status_code not in (405, 501):
                return False
            resp = await client.get(url, headers={"Range": "bytes=0-0"})
            return resp.status_code in (200, 206)
    except Exception:
        return False


async def _resolve_task_worker_file_url(task: Task, suffix: str) -> Optional[str]:
    urls = list(task.ready_urls or []) + list(task.output_urls or [])
    if suffix == BLUEPRINT_SKELETON_SUFFIX:
        if not task.guid:
            return None
        canonical_filename = f"{task.guid}{suffix}"
        existing = _find_exact_file_in_ready_urls(urls, canonical_filename)
    else:
        canonical_filename = ""
        existing = _find_file_in_ready_urls(urls, suffix)
    if existing:
        return existing
    if not task.guid or not task.worker_api:
        return None

    from workers import get_worker_base_url

    worker_base = get_worker_base_url(task.worker_api)
    if not worker_base:
        return None
    worker_base = worker_base.rstrip("/")
    worker_root = f"{worker_base}/converter/glb"

    direct_url = f"{worker_root}/{task.guid}/{task.guid}{suffix}"
    if await _remote_file_exists(direct_url):
        return direct_url

    files_url = f"{worker_base}/api-converter-glb/model-files/{task.guid}"
    try:
        async with worker_http_client(timeout=6.0, follow_redirects=True) as client:
            resp = await client.get(files_url)
        if resp.status_code != 200:
            return None
        data = resp.json() if resp.content else {}
    except Exception:
        return None

    for folder_data in (data.get("folders") or {}).values():
        if not isinstance(folder_data, dict):
            continue
        for item in folder_data.get("files") or []:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "")
            rel_path = str(item.get("rel_path") or "")
            if not rel_path:
                continue
            if suffix == BLUEPRINT_SKELETON_SUFFIX:
                item_basename = Path(unquote(urlparse(rel_path).path)).name
                if item_basename.lower() != canonical_filename.lower():
                    continue
            elif not name.lower().endswith(suffix):
                continue
            return f"{worker_root}/{task.guid}/{rel_path}"
    return None


async def _resolve_task_blueprint_urls(task: Task) -> Tuple[Optional[str], Optional[str]]:
    if not _is_animal_task(task):
        return None, None

    skeleton_cached = _find_cached_blueprint_file(task.id, task.guid, BLUEPRINT_SKELETON_SUFFIX)
    rig_preview_cached = _find_cached_blueprint_file(task.id, task.guid, BLUEPRINT_RIG_PREVIEW_SUFFIX)

    skeleton_url = (
        f"/api/task/{task.id}/blueprint/skeleton.json"
        if skeleton_cached or await _resolve_task_worker_file_url(task, BLUEPRINT_SKELETON_SUFFIX)
        else None
    )
    rig_preview_url = (
        f"/api/task/{task.id}/blueprint/rig-preview.mp4"
        if rig_preview_cached or await _resolve_task_worker_file_url(task, BLUEPRINT_RIG_PREVIEW_SUFFIX)
        else None
    )
    return skeleton_url, rig_preview_url


async def _resolve_task_video_source_url(task: Task) -> Optional[str]:
    """Return the preferred upstream video source for public playback/upload flows."""
    if _is_animal_task(task):
        rig_preview_url = await _resolve_task_worker_file_url(task, BLUEPRINT_RIG_PREVIEW_SUFFIX)
        if rig_preview_url:
            return rig_preview_url
    return (task.video_url or "").strip() or None


async def _resolve_task_blueprint_model_url(task: Task) -> Optional[str]:
    urls = list(task.ready_urls or []) + list(task.output_urls or [])
    for pattern in ("_model_prepared.glb", "_model_prepared_temp.glb"):
        existing = _find_file_in_ready_urls(urls, pattern, ".glb")
        if existing:
            return existing
    if not task.guid or not task.worker_api:
        return None

    from workers import get_worker_base_url

    worker_base = get_worker_base_url(task.worker_api)
    if not worker_base:
        return None
    worker_base = worker_base.rstrip("/")
    worker_root = f"{worker_base}/converter/glb"
    for filename in (
        f"{task.guid}_model_prepared.glb",
        f"{task.guid}_model_prepared_temp.glb",
        f"{task.guid}.glb",
    ):
        direct_url = f"{worker_root}/{task.guid}/{filename}"
        if await _remote_file_exists(direct_url):
            return direct_url

    files_url = f"{worker_base}/api-converter-glb/model-files/{task.guid}"
    try:
        async with worker_http_client(timeout=6.0, follow_redirects=True) as client:
            resp = await client.get(files_url)
        if resp.status_code != 200:
            return None
        data = resp.json() if resp.content else {}
    except Exception:
        return None

    priority = (
        f"{task.guid}_model_prepared.glb",
        f"{task.guid}_model_prepared_temp.glb",
        f"{task.guid}.glb",
    )
    candidates: Dict[str, str] = {}
    for folder_data in (data.get("folders") or {}).values():
        if not isinstance(folder_data, dict):
            continue
        for item in folder_data.get("files") or []:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name") or "")
            rel_path = str(item.get("rel_path") or "")
            if rel_path and name in priority:
                candidates[name] = f"{worker_root}/{task.guid}/{rel_path}"
    for name in priority:
        if name in candidates:
            return candidates[name]
    return None


def _task_has_poster(task: Task) -> bool:
    """True if ready_urls/output_urls contain a file usable as /api/thumb source (same rules as api_proxy_thumb)."""
    urls = list(task.ready_urls or []) + list(task.output_urls or [])
    if not urls:
        return False
    if _find_file_in_ready_urls(urls, "_video_poster.jpg"):
        return True
    if _find_file_in_ready_urls(urls, "_poster.jpg"):
        return True
    if _find_file_in_ready_urls(urls, "icon.png"):
        return True
    if _find_file_in_ready_urls(urls, "Render_1_view.jpg"):
        return True
    return False


def resolve_poster_url_for_task(task: Task) -> Optional[str]:
    """First poster/thumb URL for /api/thumb — searches ready_urls and output_urls (same order as thumb proxy)."""
    urls = list(task.ready_urls or []) + list(task.output_urls or [])
    if not urls:
        return None
    for pattern in ("_video_poster.jpg", "_poster.jpg", "icon.png", "Render_1_view.jpg"):
        u = _find_file_in_ready_urls(urls, pattern)
        if u:
            return u.strip()
    return None


def _gallery_task_has_poster_sql():
    """
    SQL condition aligned with _task_has_poster(): JSON URL text must contain a thumb filename.
    Used so /api/gallery does not list tasks whose /api/thumb would 404.
    """
    pats = ("_video_poster.jpg", "_poster.jpg", "icon.png", "Render_1_view.jpg")
    cols = (Task._ready_urls, Task._output_urls)
    return or_(*[func.instr(col, p) > 0 for col in cols for p in pats])


# V3 category slugs first (gallery_categories.V3_CATEGORIES), then the old V2 animal presets, which stay accepted.
GALLERY_RIG_TYPES = (
    "humanoid",
    "quadruped",
    "equine",
    "bird",
    "serpent",
    "monster",
    "multilimb",
    "hands",
    "vehicle",
    "dog",
    "bear",
    "cat",
    "cow",
    "deer",
    "elephant",
    "giraffe",
    "horse",
    "mouse",
    "pig",
    "rabbit",
    "turtle",
)


def _gallery_rig_icon_key(task: Task) -> str:
    """Humanoid vs animal rig key for gallery UI icons and filters."""
    input_type = str(getattr(task, "input_type", "") or "").strip().lower()
    if input_type != "animal":
        import gallery_categories as _gallery_categories
        return _gallery_categories.icon_key_for_task(task)  # V3: quadruped -> dog, equine -> horse, else humanoid
    try:
        settings = json.loads(getattr(task, "viewer_settings", None) or "{}")
    except Exception:
        settings = {}
    det = settings.get("rig_v2_animal_detection") if isinstance(settings, dict) else None
    if not isinstance(det, dict):
        return "humanoid"
    animal = str(
        det.get("animal_type")
        or det.get("animal_type_string")
        or ""
    ).strip().lower()
    return animal if animal in GALLERY_RIG_TYPES and animal != "humanoid" else "humanoid"


RIG_ARTICLE_LANGS: Dict[str, Dict[str, str]] = {
    "en": {
        "suffix": "",
        "html_lang": "en",
        "guides": "Guides",
        "kicker": "Rig type SEO guide",
        "overview": "What this rig type is for",
        "workflow": "How it works",
        "prep": "Model preparation tips",
        "examples": "Real AutoRig examples",
        "faq": "FAQ",
        "cta_upload": "Start auto rigging online",
        "cta_gallery": "Browse real examples",
        "empty": "Real public examples for this rig type will appear here automatically after matching completed tasks are published in the gallery.",
        "open_example": "Open rig preview",
        "examples_intro": "These examples are pulled from completed public AutoRig tasks and refreshed from the live gallery data.",
    },
    "ru": {
        "suffix": "-ru",
        "html_lang": "ru",
        "guides": "Руководства",
        "kicker": "SEO-статья по типу рига",
        "overview": "Для чего нужен этот тип рига",
        "workflow": "Как это работает",
        "prep": "Как подготовить модель",
        "examples": "Реальные примеры AutoRig",
        "faq": "FAQ",
        "cta_upload": "Запустить auto rigging online",
        "cta_gallery": "Смотреть реальные примеры",
        "empty": "Реальные публичные примеры для этого типа появятся здесь автоматически после публикации подходящих задач в галерее.",
        "open_example": "Открыть preview рига",
        "examples_intro": "Эти примеры подтягиваются из завершённых публичных задач AutoRig и обновляются по live gallery data.",
    },
    "zh": {
        "suffix": "-zh",
        "html_lang": "zh",
        "guides": "指南",
        "kicker": "绑定类型 SEO 指南",
        "overview": "这个绑定类型适合什么",
        "workflow": "工作方式",
        "prep": "模型准备建议",
        "examples": "真实 AutoRig 示例",
        "faq": "FAQ",
        "cta_upload": "开始在线自动绑定",
        "cta_gallery": "浏览真实示例",
        "empty": "当图库中出现匹配的已完成公开任务后，此处会自动显示该绑定类型的真实示例。",
        "open_example": "打开绑定预览",
        "examples_intro": "这些示例来自已完成的公开 AutoRig 任务，并从实时图库数据刷新。",
    },
    "hi": {
        "suffix": "-hi",
        "html_lang": "hi",
        "guides": "Guides",
        "kicker": "Rig type SEO guide",
        "overview": "यह rig type किसके लिए है",
        "workflow": "यह कैसे काम करता है",
        "prep": "Model preparation tips",
        "examples": "Real AutoRig examples",
        "faq": "FAQ",
        "cta_upload": "Online auto rigging शुरू करें",
        "cta_gallery": "Real examples देखें",
        "empty": "इस rig type के real public examples matching completed tasks gallery में publish होते ही यहां automatically दिखेंगे।",
        "open_example": "Rig preview खोलें",
        "examples_intro": "ये examples completed public AutoRig tasks से आते हैं और live gallery data से refresh होते हैं।",
    },
}

# Generated rig-type pages are currently indexed in English first. The localized
# variants stay routable, but are not advertised in sitemap/hreflang until their
# copy is fully reviewed.
RIG_ARTICLE_INDEXED_LANGS: Tuple[str, ...] = ("en",)

RIG_ARTICLE_EXAMPLE_KEYWORDS: Dict[str, Tuple[str, ...]] = {
    "dog": ("dog", "dogs", "wolf", "wolves", "canine", "puppy", "fox"),
    "bear": ("bear", "bears", "cub", "grizzly", "panda"),
    "cat": ("cat", "cats", "kitten", "feline", "panther", "tiger", "lion"),
    "cow": ("cow", "cows", "bull", "cattle", "calf", "ox"),
    "deer": ("deer", "stag", "elk", "antler", "antlers", "doe"),
    "elephant": ("elephant", "elephants", "mammoth", "trunk"),
    "giraffe": ("giraffe", "giraffes", "long neck", "long-necked"),
    "horse": ("horse", "horses", "pony", "ponies", "equine", "unicorn", "mount"),
    "mouse": ("mouse", "mice", "rat", "rats", "rodent", "hamster"),
    "pig": ("pig", "pigs", "piglet", "boar", "hog", "swine"),
    "rabbit": ("rabbit", "rabbits", "bunny", "bunnies", "hare"),
    "turtle": ("turtle", "turtles", "tortoise", "tortoises", "shell", "reptile"),
}

RIG_ARTICLE_STATIC_EXAMPLES: Dict[str, Dict[str, str]] = {
    "cat": {
        "title": "Quadruped rig: cat family animation example",
        "image": "/static/images/animal-rig/cat-quadruped.jpg",
        "url": "/animal-rig#examples",
    },
    "horse": {
        "title": "Equine rig: horse gallop animation example",
        "image": "/static/images/animal-rig/cat-equine.jpg",
        "url": "/animal-rig#examples",
    },
    "rabbit": {
        "title": "Quadruped rig: small animal animation example",
        "image": "/static/images/animal-rig/cat-quadruped.jpg",
        "url": "/animal-rig#examples",
    },
    "turtle": {
        "title": "Low-body quadruped rig animation example",
        "image": "/static/images/animal-rig/g-bear.jpg",
        "url": "/animal-rig#examples",
    },
}

DEFAULT_RIG_ARTICLE_STATIC_EXAMPLE: Dict[str, str] = {
    "title": "AutoRig V3 animal rig categories",
    "image": "/static/images/animal-rig/cat-quadruped.jpg",
    "url": "/animal-rig#examples",
}


RIG_ARTICLE_TYPES: Dict[str, Dict[str, Any]] = {
    "humanoid": {
        "labels": {"en": "humanoid character", "ru": "humanoid-персонаж", "zh": "人形角色", "hi": "humanoid character"},
        "shape": {"en": "biped characters with arms, legs, hands, head, and animation-ready proportions", "ru": "двуногие персонажи с руками, ногами, кистями, головой и animation-ready пропорциями", "zh": "带有手臂、腿部、手、头部和动画比例的人形角色", "hi": "arms, legs, hands, head और animation-ready proportions वाले biped characters"},
        "use": {"en": "game heroes, NPCs, stylized people, robots, and human-like creatures", "ru": "игровых героев, NPC, stylized people, роботов и human-like creatures", "zh": "游戏主角、NPC、风格化人物、机器人和类人生物", "hi": "game heroes, NPCs, stylized people, robots और human-like creatures"},
        "tip": {"en": "Any pose works, because the rig is fitted to the model as it is. Keep arms and legs clear of the torso, and avoid fused fingers if hand motion matters.", "ru": "Подойдёт любая поза: риг подгоняется под модель как есть. Держите руки и ноги отдельно от корпуса и не склеивайте пальцы, если важна анимация кистей.", "zh": "任意姿势都可以，因为绑定会按模型当前的样子拟合。让手臂和腿离开躯干；如果需要手部动画，避免手指粘连。", "hi": "कोई भी पोज़ चलता है, क्योंकि रिग मॉडल पर वैसे ही फ़िट होता है जैसा वह है। हाथ-पैर धड़ से अलग रखें, और हाथ की गति चाहिए तो उँगलियाँ आपस में न जुड़ी हों।"},
    },
    "dog": {
        "labels": {"en": "dog and wolf", "ru": "собака и wolf", "zh": "狗和狼", "hi": "dog और wolf"},
        "shape": {"en": "quadruped bodies with paws, tail motion, shoulder/hip deformation, and low head posture", "ru": "quadruped body с лапами, tail motion, shoulder/hip deformation и низким положением головы", "zh": "具有爪子、尾巴运动、肩/髋变形和较低头部姿态的四足身体", "hi": "paws, tail motion, shoulder/hip deformation और low head posture वाले quadruped bodies"},
        "use": {"en": "dogs, wolves, stylized pets, fantasy companions, and canine game creatures", "ru": "собак, волков, stylized pets, fantasy companions и canine game creatures", "zh": "狗、狼、风格化宠物、奇幻伙伴和犬科游戏生物", "hi": "dogs, wolves, stylized pets, fantasy companions और canine game creatures"},
        "tip": {"en": "Keep legs separated, make paws visible, and leave enough mesh loops around shoulders, hips, neck, and tail.", "ru": "Разведите лапы, сделайте paws читаемыми и оставьте достаточно mesh loops у плеч, таза, шеи и хвоста.", "zh": "让四肢分开、爪子清晰，并在肩部、髋部、颈部和尾巴周围保留足够网格环。", "hi": "Legs अलग रखें, paws visible रखें, और shoulders, hips, neck तथा tail के आसपास पर्याप्त mesh loops रखें।"},
    },
    "bear": {
        "labels": {"en": "bear", "ru": "медведь", "zh": "熊", "hi": "bear"},
        "shape": {"en": "heavy quadrupeds with broad shoulders, thick paws, short tail, and powerful torso motion", "ru": "тяжёлые quadrupeds с широкими плечами, мощными лапами, коротким хвостом и массивным корпусом", "zh": "宽肩、厚爪、短尾和强壮躯干运动的大型四足动物", "hi": "broad shoulders, thick paws, short tail और powerful torso motion वाले heavy quadrupeds"},
        "use": {"en": "bears, stylized cubs, fantasy beasts, and bulky animal characters", "ru": "медведей, stylized cubs, fantasy beasts и bulky animal characters", "zh": "熊、风格化幼熊、奇幻野兽和大型动物角色", "hi": "bears, stylized cubs, fantasy beasts और bulky animal characters"},
        "tip": {"en": "Avoid merged front legs and give the shoulder area enough geometry for weight transfer during walking animations.", "ru": "Не склеивайте передние лапы и добавьте геометрию в зоне плеч для корректного переноса веса при walk animations.", "zh": "避免前腿粘连，并为肩部区域提供足够几何，以支持行走动画中的重心转移。", "hi": "Front legs merge न करें और walking animations में weight transfer के लिए shoulder area में enough geometry रखें।"},
    },
    "cat": {
        "labels": {"en": "cat", "ru": "кошка", "zh": "猫", "hi": "cat"},
        "shape": {"en": "flexible quadrupeds with arched backs, small paws, long tails, and agile spine motion", "ru": "гибкие quadrupeds с арочной спиной, маленькими лапами, длинным хвостом и agile spine motion", "zh": "具有弓背、小爪、长尾和灵活脊柱运动的四足动物", "hi": "arched backs, small paws, long tails और agile spine motion वाले flexible quadrupeds"},
        "use": {"en": "cats, kittens, cartoon pets, feline companions, and stylized fantasy animals", "ru": "кошек, kittens, cartoon pets, feline companions и stylized fantasy animals", "zh": "猫、小猫、卡通宠物、猫科伙伴和风格化奇幻动物", "hi": "cats, kittens, cartoon pets, feline companions और stylized fantasy animals"},
        "tip": {"en": "Keep the tail detached from the body silhouette and make the spine topology clean enough for curved poses.", "ru": "Держите хвост отдельным от силуэта тела и сделайте topology спины достаточно чистой для curved poses.", "zh": "让尾巴在轮廓上与身体分离，并保持脊柱拓扑干净，以支持弯曲姿态。", "hi": "Tail को body silhouette से अलग रखें और curved poses के लिए spine topology clean रखें।"},
    },
    "cow": {
        "labels": {"en": "cow", "ru": "корова", "zh": "牛", "hi": "cow"},
        "shape": {"en": "large farm quadrupeds with hooves, broad torso, neck motion, and optional horns or udder details", "ru": "крупные farm quadrupeds с копытами, широким корпусом, neck motion и optional horns/udder details", "zh": "带蹄、宽大躯干、颈部运动以及可选角/乳房细节的大型农场四足动物", "hi": "hooves, broad torso, neck motion और optional horns/udder details वाले large farm quadrupeds"},
        "use": {"en": "cows, bulls, calves, farm animals, and stylized livestock for games or animation", "ru": "коров, быков, телят, farm animals и stylized livestock для игр или animation", "zh": "奶牛、公牛、小牛、农场动物和游戏/动画中的风格化家畜", "hi": "cows, bulls, calves, farm animals और games या animation के stylized livestock"},
        "tip": {"en": "Separate hooves clearly, avoid a single fused underside mesh, and keep horns as readable geometry if they should move with the head.", "ru": "Чётко разделите копыта, не делайте слитную нижнюю часть mesh и оставьте horns читаемой геометрией, если они должны двигаться с головой.", "zh": "清晰分离蹄子，避免底部网格完全粘连；如果角要随头部移动，应保持角的几何清晰。", "hi": "Hooves clearly separate रखें, underside mesh fused न रखें, और horns को readable geometry रखें यदि वे head के साथ move करने चाहिए।"},
    },
    "deer": {
        "labels": {"en": "deer", "ru": "олень", "zh": "鹿", "hi": "deer"},
        "shape": {"en": "slender quadrupeds with thin legs, light torso, neck motion, and optional antlers", "ru": "стройные quadrupeds с тонкими ногами, лёгким корпусом, neck motion и optional antlers", "zh": "细腿、轻盈躯干、颈部运动和可选鹿角的纤细四足动物", "hi": "thin legs, light torso, neck motion और optional antlers वाले slender quadrupeds"},
        "use": {"en": "deer, elk-like creatures, forest animals, fantasy mounts, and elegant wildlife models", "ru": "оленей, elk-like creatures, forest animals, fantasy mounts и elegant wildlife models", "zh": "鹿、麋鹿类生物、森林动物、奇幻坐骑和优雅野生动物模型", "hi": "deer, elk-like creatures, forest animals, fantasy mounts और elegant wildlife models"},
        "tip": {"en": "Give thin legs enough thickness for skin weights and keep antlers separate enough to avoid confusing them with ears.", "ru": "Сделайте тонкие ноги достаточно толстыми для skin weights и отделите antlers от ушей, чтобы модель читалась правильно.", "zh": "让细腿有足够厚度以便蒙皮权重稳定，并让鹿角与耳朵足够分离。", "hi": "Thin legs में skin weights के लिए enough thickness रखें और antlers को ears से clear separation दें।"},
    },
    "elephant": {
        "labels": {"en": "elephant", "ru": "слон", "zh": "大象", "hi": "elephant"},
        "shape": {"en": "large quadrupeds with heavy legs, big ears, trunk silhouette, and slow weight-shift motion", "ru": "крупные quadrupeds с массивными ногами, большими ушами, trunk silhouette и slow weight-shift motion", "zh": "具有粗壮腿、大耳朵、象鼻轮廓和缓慢重心移动的大型四足动物", "hi": "heavy legs, big ears, trunk silhouette और slow weight-shift motion वाले large quadrupeds"},
        "use": {"en": "elephants, mammoths, fantasy giants, stylized zoo animals, and large creature rigs", "ru": "слонов, мамонтов, fantasy giants, stylized zoo animals и large creature rigs", "zh": "大象、猛犸、奇幻巨兽、风格化动物园动物和大型生物绑定", "hi": "elephants, mammoths, fantasy giants, stylized zoo animals और large creature rigs"},
        "tip": {"en": "Keep the trunk visible and separated from the legs, and avoid very thin ear geometry that cannot deform cleanly.", "ru": "Держите trunk видимым и отделённым от ног, избегайте слишком тонкой геометрии ушей, которая плохо деформируется.", "zh": "保持象鼻清晰并与腿部分离，避免耳朵几何过薄导致变形不干净。", "hi": "Trunk को visible और legs से separate रखें, और बहुत thin ear geometry से बचें जो clean deform नहीं कर सके।"},
    },
    "giraffe": {
        "labels": {"en": "giraffe", "ru": "жираф", "zh": "长颈鹿", "hi": "giraffe"},
        "shape": {"en": "tall quadrupeds with long necks, long legs, small horns, and high center-of-mass motion", "ru": "высокие quadrupeds с длинной шеей, длинными ногами, маленькими horns и высоким center-of-mass motion", "zh": "长颈、长腿、小角和高重心运动的高大四足动物", "hi": "long necks, long legs, small horns और high center-of-mass motion वाले tall quadrupeds"},
        "use": {"en": "giraffes, tall fantasy herbivores, stylized safari animals, and long-necked creatures", "ru": "жирафов, tall fantasy herbivores, stylized safari animals и long-necked creatures", "zh": "长颈鹿、高大奇幻食草动物、风格化 safari 动物和长颈生物", "hi": "giraffes, tall fantasy herbivores, stylized safari animals और long-necked creatures"},
        "tip": {"en": "Keep the neck segmented with enough topology and avoid merging thin legs into the body silhouette.", "ru": "Добавьте достаточно topology по шее и не сливайте тонкие ноги с body silhouette.", "zh": "颈部需要足够分段拓扑，并避免细腿与身体轮廓粘连。", "hi": "Neck में enough segmented topology रखें और thin legs को body silhouette में merge न करें।"},
    },
    "horse": {
        "labels": {"en": "horse", "ru": "лошадь", "zh": "马", "hi": "horse"},
        "shape": {"en": "equine quadrupeds with long legs, hooves, mane, tail, and gait-focused deformation", "ru": "equine quadrupeds с длинными ногами, копытами, гривой, хвостом и gait-focused deformation", "zh": "长腿、蹄、鬃毛、尾巴和步态变形重点的马类四足动物", "hi": "long legs, hooves, mane, tail और gait-focused deformation वाले equine quadrupeds"},
        "use": {"en": "horses, ponies, mounts, unicorns, and stylized riding animals", "ru": "лошадей, пони, mounts, unicorns и stylized riding animals", "zh": "马、小马、坐骑、独角兽和风格化骑乘动物", "hi": "horses, ponies, mounts, unicorns और stylized riding animals"},
        "tip": {"en": "Make hooves distinct, keep the tail separate, and add clean loops around shoulders and hips for walk and run cycles.", "ru": "Сделайте копыта различимыми, отделите хвост и добавьте clean loops вокруг плеч и таза для walk/run cycles.", "zh": "让蹄子清晰、尾巴分离，并在肩部和髋部添加干净网格环以支持走/跑循环。", "hi": "Hooves distinct रखें, tail separate रखें, और walk/run cycles के लिए shoulders और hips के आसपास clean loops रखें।"},
    },
    "mouse": {
        "labels": {"en": "mouse", "ru": "мышь", "zh": "老鼠", "hi": "mouse"},
        "shape": {"en": "small rodent bodies with short legs, round torso, large ears, and a thin tail", "ru": "маленькие rodent bodies с короткими ногами, круглым корпусом, большими ушами и тонким хвостом", "zh": "短腿、圆身体、大耳朵和细尾巴的小型啮齿动物身体", "hi": "short legs, round torso, large ears और thin tail वाले small rodent bodies"},
        "use": {"en": "mice, rats, cartoon rodents, tiny game companions, and stylized mascot animals", "ru": "мышей, крыс, cartoon rodents, tiny game companions и stylized mascot animals", "zh": "老鼠、鼠类、卡通啮齿动物、小型游戏伙伴和风格化吉祥物动物", "hi": "mice, rats, cartoon rodents, tiny game companions और stylized mascot animals"},
        "tip": {"en": "Keep the tail and ears readable, and avoid paws that are too small to deform in preview animations.", "ru": "Держите хвост и уши читаемыми, избегайте лап, слишком маленьких для деформации в preview animations.", "zh": "保持尾巴和耳朵清晰，避免爪子过小导致预览动画无法良好变形。", "hi": "Tail और ears readable रखें, और paws इतने छोटे न हों कि preview animations में deform न हो सकें।"},
    },
    "pig": {
        "labels": {"en": "pig", "ru": "свинья", "zh": "猪", "hi": "pig"},
        "shape": {"en": "compact quadrupeds with short legs, rounded torso, snout, ears, and small tail motion", "ru": "compact quadrupeds с короткими ногами, круглым корпусом, snout, ушами и small tail motion", "zh": "短腿、圆躯干、猪鼻、耳朵和小尾巴运动的紧凑四足动物", "hi": "short legs, rounded torso, snout, ears और small tail motion वाले compact quadrupeds"},
        "use": {"en": "pigs, boars, farm animals, cartoon mascots, and stylized livestock characters", "ru": "свиней, кабанов, farm animals, cartoon mascots и stylized livestock characters", "zh": "猪、野猪、农场动物、卡通吉祥物和风格化家畜角色", "hi": "pigs, boars, farm animals, cartoon mascots और stylized livestock characters"},
        "tip": {"en": "Leave space under the belly, separate the legs clearly, and keep the snout geometry attached cleanly to the head.", "ru": "Оставьте пространство под животом, чётко разделите ноги и аккуратно соедините snout geometry с головой.", "zh": "腹部下方留出空间，腿部清晰分离，并让猪鼻几何干净连接到头部。", "hi": "Belly के नीचे space रखें, legs clear separate रखें, और snout geometry को head से clean attach करें।"},
    },
    "rabbit": {
        "labels": {"en": "rabbit", "ru": "кролик", "zh": "兔子", "hi": "rabbit"},
        "shape": {"en": "small quadrupeds with long ears, strong back legs, compact torso, and short tail", "ru": "small quadrupeds с длинными ушами, сильными задними ногами, compact torso и short tail", "zh": "长耳、强后腿、紧凑躯干和短尾的小型四足动物", "hi": "long ears, strong back legs, compact torso और short tail वाले small quadrupeds"},
        "use": {"en": "rabbits, hares, cartoon pets, fantasy familiars, and cute game creatures", "ru": "кроликов, зайцев, cartoon pets, fantasy familiars и cute game creatures", "zh": "兔子、野兔、卡通宠物、奇幻伙伴和可爱游戏生物", "hi": "rabbits, hares, cartoon pets, fantasy familiars और cute game creatures"},
        "tip": {"en": "Keep long ears separate from the body and give the rear legs enough topology for crouch and hop poses.", "ru": "Держите длинные уши отдельно от тела и добавьте topology задним ногам для crouch/hop poses.", "zh": "长耳要与身体分离，并为后腿提供足够拓扑以支持蹲伏和跳跃姿态。", "hi": "Long ears को body से separate रखें और crouch/hop poses के लिए rear legs में enough topology दें।"},
    },
    "turtle": {
        "labels": {"en": "turtle", "ru": "черепаха", "zh": "乌龟", "hi": "turtle"},
        "shape": {"en": "shell-based non-humanoid bodies with short legs, neck motion, tail, and rigid shell areas", "ru": "shell-based non-humanoid bodies с короткими ногами, neck motion, хвостом и rigid shell areas", "zh": "基于龟壳的非人形身体，带短腿、颈部运动、尾巴和刚性龟壳区域", "hi": "short legs, neck motion, tail और rigid shell areas वाले shell-based non-humanoid bodies"},
        "use": {"en": "turtles, tortoises, armored creatures, stylized reptiles, and shell-backed game characters", "ru": "черепах, tortoises, armored creatures, stylized reptiles и shell-backed game characters", "zh": "乌龟、陆龟、装甲生物、风格化爬行动物和带壳游戏角色", "hi": "turtles, tortoises, armored creatures, stylized reptiles और shell-backed game characters"},
        "tip": {"en": "Keep the shell as a clear rigid volume and separate the neck and legs enough for visible motion.", "ru": "Держите панцирь как clear rigid volume и отделите шею и ноги достаточно для заметного motion.", "zh": "龟壳应保持清晰刚性体积，颈部和腿部要足够分离以显示运动。", "hi": "Shell को clear rigid volume रखें और visible motion के लिए neck तथा legs को enough separate रखें।"},
    },
}


def _rig_article_path(rig_key: str, lang: str = "en") -> str:
    suffix = RIG_ARTICLE_LANGS.get(lang, RIG_ARTICLE_LANGS["en"])["suffix"]
    return f"/{rig_key}-auto-rig{suffix}"


def _rig_article_localized_urls(base: str, rig_key: str) -> Dict[str, str]:
    return {
        lang: f"{base}{_rig_article_path(rig_key, lang)}"
        for lang in RIG_ARTICLE_LANGS
    }


# Site refresh to V3 (2026-10-16): the per-animal pages describe the V3 conveyor and the category the engine
# really uses: quadruped for most animals, the equine template for horse and deer, a low-body quadruped for the
# turtle (there is no turtle template), biped for the humanoid page. Value: (short phrase, one sentence).
RIG_ARTICLE_V3_CATEGORIES: Dict[str, Dict[str, Tuple[str, str]]] = {
    "quadruped": {
        "en": ("quadruped category", "The rig uses the quadruped category, with a skeleton template, fit rules, skin rules and a clip library made for four-legged bodies."),
        "ru": ("категория четвероногих", "Риг строится в категории четвероногих: свой шаблон скелета, правила подгонки и скина и библиотека клипов для четвероногих тел."),
        "zh": ("四足动物类别", "绑定使用四足动物类别：拥有专为四足身体准备的骨架模板、拟合规则、蒙皮规则和动画库。"),
        "hi": ("चौपाए श्रेणी", "रिग चौपाए श्रेणी का इस्तेमाल करता है: चार पैरों वाले शरीरों के लिए बना कंकाल टेम्पलेट, फ़िट नियम, स्किन नियम और क्लिप लाइब्रेरी।"),
    },
    "equine": {
        "en": ("equine template", "The rig uses the equine template: scapula, elbow, mid-neck and leg profile joints, and planted-hoof gaits (walk, trot, gallop) that keep the hooves on the ground."),
        "ru": ("шаблон лошадиных", "Риг строится по шаблону лошадиных: лопатка, локоть, середина шеи и профильные суставы ноги, а походки (шаг, рысь, галоп) держат копыта на земле."),
        "zh": ("马科模板", "绑定使用马科模板：肩胛、肘部、颈中段和腿部轮廓关节，步态（行走、小跑、飞奔）让蹄子始终踩稳地面。"),
        "hi": ("अश्व टेम्पलेट", "रिग अश्व टेम्पलेट का इस्तेमाल करता है: स्कैपुला, कोहनी, गर्दन का मध्य और पैर की रूपरेखा वाले जोड़, और चालें (चलना, ट्रॉट, गैलप) जिनमें खुर ज़मीन पर टिके रहते हैं।"),
    },
    "turtle": {
        "en": ("low-body quadruped rig", "The rig is a low-body quadruped: four short legs, a neck and a tail around a rigid shell volume. There is no separate turtle template."),
        "ru": ("риг низкого четвероногого", "Риг строится как у низкого четвероногого: четыре короткие ноги, шея и хвост вокруг жёсткого объёма панциря. Отдельного шаблона черепахи нет."),
        "zh": ("低身体四足动物绑定", "绑定按低身体四足动物构建：四条短腿、脖子和尾巴围绕刚性的龟壳体积。没有单独的乌龟模板。"),
        "hi": ("कम ऊँचाई वाले चौपाए का रिग", "रिग कम ऊँचाई वाले चौपाए की तरह बनता है: कठोर कवच के आसपास चार छोटे पैर, गर्दन और पूँछ। कछुए का अलग टेम्पलेट नहीं है।"),
    },
    "biped": {
        "en": ("biped category", "The rig uses the biped category, which also covers primates. If the legs do not stand side by side, the leg on the floor sets the bone lengths for the other leg."),
        "ru": ("категория двуногих", "Риг строится в категории двуногих, куда входят и приматы. Если ноги стоят не рядом, нога на полу задаёт длины костей для другой ноги."),
        "zh": ("双足类别", "绑定使用双足类别，灵长类也属于此类。如果双腿没有并排站立，踩在地面上的那条腿会决定另一条腿的骨骼长度。"),
        "hi": ("द्विपाद श्रेणी", "रिग द्विपाद श्रेणी का इस्तेमाल करता है, जिसमें प्राइमेट भी आते हैं। अगर पैर साथ-साथ नहीं खड़े, तो ज़मीन पर टिका पैर दूसरे पैर की हड्डियों की लंबाई तय करता है।"),
    },
}
RIG_ARTICLE_V3_CATEGORY_BY_KEY: Dict[str, str] = {"horse": "equine", "deer": "equine", "turtle": "turtle", "humanoid": "biped"}


def _rig_article_v3_category(rig_key: str, lang: str) -> Tuple[str, str]:
    """V3 rig category of a per-animal page: (short phrase, one sentence) in the page language."""
    texts = RIG_ARTICLE_V3_CATEGORIES[RIG_ARTICLE_V3_CATEGORY_BY_KEY.get(rig_key, "quadruped")]
    return texts.get(lang, texts["en"])


def _rig_article_text(rig_key: str, lang: str) -> Dict[str, Any]:
    ui = RIG_ARTICLE_LANGS.get(lang, RIG_ARTICLE_LANGS["en"])
    info = RIG_ARTICLE_TYPES[rig_key]
    label = info["labels"].get(lang, info["labels"]["en"])
    shape = info["shape"].get(lang, info["shape"]["en"])
    use = info["use"].get(lang, info["use"]["en"])
    tip = info["tip"].get(lang, info["tip"]["en"])
    cat_short, cat_line = _rig_article_v3_category(rig_key, lang)
    if lang == "ru":
        title = f"AI auto rigging online: {label} | AutoRig.online"
        description = f"Онлайн авториг для типа «{label}»: риг за секунды, клипы сразу, вьювер с режимом чертежа, экспорт GLB/FBX для Blender, Unity и Unreal."
        h1 = f"AI auto rigging online: {label}"
        lead = f"AutoRig.online ригует модели «{label}» одним конвейером: {shape}. {cat_line} Скелет и скин строятся за секунды, клипы анимации сразу переносятся на модель, а всё открывается в одном вьювере."
        workflow = f"Перетащите GLB, FBX, OBJ, ZIP с текстурами или картинку в зону загрузки. Быстрый риг строит скелет и скин за секунды, а клипы из библиотеки категории сразу переносятся на модель. Вьювер предлагает подтвердить скелет (это никогда не обязательно), создаёт текстуры для модели без них и запускает проверки качества в фоне. Затем скачайте GLB, FBX, USDZ, ZIP, пакет Unity или файл Blender для Blender, Unity, Unreal Engine или веба. Процесс рассчитан на {use}."
        prep = tip
        faq = [
            (f"Можно ли сделать auto rig для {label} онлайн?", f"Да. Загрузите GLB, FBX или OBJ, ZIP с текстурами или картинку. Движок сам выбирает категорию рига ({cat_short}), за секунды строит скелет и скин и сразу переносит клипы анимации."),
            (f"Какие файлы подходят для {label} rigging?", "Ничего особенного. Риг подгоняется под модель как есть, в любой позе. Чистый силуэт, разделённые конечности и достаточная топология у суставов дают самый чистый результат, а вьювер предлагает подтвердить скелет, что можно пропустить."),
            (f"Можно ли использовать результат в Blender, Unity и Unreal Engine?", "Да. Скачайте GLB, FBX, USDZ, ZIP, пакет Unity или файл Blender из вьювера и используйте их в обычных 3D-пайплайнах и пайплайнах игр."),
        ]
    elif lang == "zh":
        title = f"{label} AI 在线自动绑定 | AutoRig.online"
        description = f"在线为{label}自动绑定：几秒内完成绑定，动画片段即时生成，查看器带蓝图模式，可导出 GLB/FBX 用于 Blender、Unity 和 Unreal。"
        h1 = f"{label} AI 在线自动绑定"
        lead = f"AutoRig.online 用一条流水线为 {label} 完成绑定：{shape}。{cat_line}骨架和蒙皮在几秒内生成，动画片段立即重定向，所有内容在同一个查看器中打开。"
        workflow = f"把 GLB、FBX、OBJ、带贴图的 ZIP 或一张图片放入上传区。快速绑定在几秒内生成骨架和蒙皮，类别动画库中的片段立即重定向。查看器会提示确认骨架（绝不强制），为没有贴图的模型补全贴图，并在后台运行质量检查。之后可下载 GLB、FBX、USDZ、ZIP、Unity 包或 Blender 文件，用于 Blender、Unity、Unreal Engine 或网页。该流程适合 {use}。"
        prep = tip
        faq = [
            (f"可以在线自动绑定 {label} 吗？", f"可以。上传 GLB、FBX 或 OBJ、带贴图的 ZIP 或一张图片。引擎会选择绑定类别（{cat_short}），几秒内生成骨架和蒙皮，并立即重定向动画片段。"),
            (f"{label} 绑定前模型应该怎样准备？", "不需要特别准备。绑定会按模型当前的样子、在任意姿势下拟合。干净的轮廓、分离的四肢和关节周围足够的拓扑会得到最干净的结果，查看器会提示确认骨架，你也可以跳过。"),
            ("结果可以用于 Blender、Unity 和 Unreal Engine 吗？", "可以。从查看器下载 GLB、FBX、USDZ、ZIP、Unity 包或 Blender 文件，并用于常见的 3D 和游戏开发流程。"),
        ]
    elif lang == "hi":
        title = f"{label} AI auto rigging online | AutoRig.online"
        description = f"{label} को online auto rig करें: सेकंडों में रिग, तुरंत क्लिप, ब्लूप्रिंट मोड वाला व्यूअर, Blender, Unity और Unreal के लिए GLB/FBX एक्सपोर्ट।"
        h1 = f"{label} AI auto rigging online"
        lead = f"AutoRig.online {label} मॉडल को एक ही कन्वेयर पर रिग करता है: {shape}। {cat_line} कंकाल और स्किन सेकंडों में बनते हैं, एनिमेशन क्लिप तुरंत रीटारगेट होते हैं, और सब कुछ एक व्यूअर में खुलता है।"
        workflow = f"GLB, FBX, OBJ, टेक्सचर वाली ZIP या एक तस्वीर अपलोड ज़ोन में डालें। तेज़ रिग सेकंडों में कंकाल और स्किन बनाता है, और श्रेणी की लाइब्रेरी के क्लिप तुरंत रीटारगेट होते हैं। व्यूअर कंकाल की पुष्टि का सुझाव देता है (यह कभी अनिवार्य नहीं), बिना टेक्सचर वाले मॉडल को टेक्सचर देता है और बैकग्राउंड में गुणवत्ता जाँच चलाता है। फिर Blender, Unity, Unreal Engine या वेब के लिए GLB, FBX, USDZ, ZIP, Unity पैकेज या Blender फ़ाइल डाउनलोड करें। यह प्रक्रिया {use} के लिए बनी है।"
        prep = tip
        faq = [
            (f"क्या {label} को online auto rig किया जा सकता है?", f"हाँ। GLB, FBX या OBJ, टेक्सचर वाली ZIP या एक तस्वीर अपलोड करें। इंजन रिग श्रेणी चुनता है ({cat_short}), सेकंडों में कंकाल और स्किन बनाता है और एनिमेशन क्लिप तुरंत रीटारगेट करता है।"),
            (f"{label} rigging के लिए model कैसे prepare करें?", "कुछ ख़ास नहीं। रिग मॉडल पर वैसे ही फ़िट होता है जैसा वह है, किसी भी पोज़ में। साफ़ सिल्हूट, अलग अंग और जोड़ों के आसपास पर्याप्त टोपोलॉजी सबसे साफ़ नतीजा देती है, और व्यूअर कंकाल की पुष्टि का सुझाव देता है, जिसे आप छोड़ सकते हैं।"),
            ("क्या result Blender, Unity और Unreal Engine में काम करेगा?", "हाँ। व्यूअर से GLB, FBX, USDZ, ZIP, Unity पैकेज या Blender फ़ाइल डाउनलोड करें और उन्हें सामान्य 3D और गेम डेवलपमेंट पाइपलाइन में इस्तेमाल करें।"),
        ]
    else:
        title = f"{label.title()} AI auto rigging online | AutoRig.online"
        description = f"Auto rig a {label} 3D model online: rig in seconds, clips at once, a viewer with blueprint mode, GLB/FBX exports for Blender, Unity and Unreal."
        h1 = f"{label.title()} AI auto rigging online"
        lead = f"AutoRig.online rigs {label} models on one conveyor: {shape}. {cat_line} The skeleton and the skin are built in seconds, animation clips are retargeted at once, and everything opens in one viewer."
        workflow = f"Drop a GLB, FBX, OBJ, a ZIP with textures or a picture on the upload zone. The fast rig builds the skeleton and the skin in seconds, and clips from the category library are retargeted at once. The viewer offers to confirm the skeleton, which is never required, textures a model that has none, and runs quality checks in the background. Then download GLB, FBX, USDZ, a ZIP, a Unity package or a Blender file for Blender, Unity, Unreal Engine or the web. The workflow is designed for {use}."
        prep = tip
        faq = [
            (f"Can I auto rig a {label} model online?", f"Yes. Upload a GLB, FBX or OBJ, a ZIP with textures or a picture. The engine picks the rig category ({cat_short}), builds the skeleton and the skin in seconds and retargets animation clips at once."),
            (f"What should I prepare before {label} auto rigging?", "Nothing special. The rig is fitted to the model as it is, in any pose. A clean silhouette, separated limbs and enough topology around the joints give the cleanest result, and the viewer offers to confirm the skeleton, which you can skip."),
            ("Can I use the result in Blender, Unity, and Unreal Engine?", "Yes. Download GLB, FBX, USDZ, a ZIP, a Unity package or a Blender file from the viewer and use them in common 3D and game development pipelines."),
        ]
    return {
        "title": title,
        "description": description,
        "h1": h1,
        "lead": lead,
        "workflow": workflow,
        "prep": prep,
        "label": label,
        "shape": shape,
        "use": use,
        "faq": faq,
        "ui": ui,
        "keywords": [
            f"{label} auto rig",
            f"{label} rigging",
            f"{label} 3D model rig",
            "AI auto rigging",
            "animal rigging online",
            "GLB FBX OBJ rigging",
            "Blender rigging",
            "Unity Unreal rigging",
        ],
    }


async def _rig_article_examples(db: AsyncSession, rig_key: str, limit: int = 6) -> List[Task]:
    base_conditions = [
        Task.is_public.is_(True),
        Task.status == "done",
        Task.video_ready == True,
        _gallery_task_has_poster_sql(),
        or_(Task.content_rating.is_(None), Task.content_rating != "adult"),
    ]
    result = await db.execute(
        select(Task)
        .where(*base_conditions)
        .order_by(func.coalesce(Task.updated_at, Task.created_at).desc())
        .limit(700)
    )
    out: List[Task] = []
    for task in result.scalars().all():
        if _gallery_rig_icon_key(task) == rig_key and _rig_article_example_matches(task, rig_key):
            out.append(task)
            if len(out) >= limit:
                break
    return out


def _rig_article_example_matches(task: Task, rig_key: str) -> bool:
    if rig_key == "humanoid":
        return True
    keywords = RIG_ARTICLE_EXAMPLE_KEYWORDS.get(rig_key)
    if not keywords:
        return False
    haystack = _rig_article_example_text(task)
    return any(
        re.search(rf"(?<![a-z0-9]){re.escape(keyword)}(?![a-z0-9])", haystack)
        for keyword in keywords
    )


def _rig_article_example_text(task: Task) -> str:
    parts: List[str] = []
    for attr in ("poster_llm_title", "poster_llm_description"):
        value = str(getattr(task, attr, "") or "").strip()
        if value:
            parts.append(value)
    raw_keywords = getattr(task, "poster_llm_keywords", None)
    if raw_keywords:
        try:
            parsed = json.loads(raw_keywords)
            if isinstance(parsed, list):
                parts.extend(str(item) for item in parsed if item)
            else:
                parts.append(str(raw_keywords))
        except Exception:
            parts.append(str(raw_keywords))
    return " ".join(parts).lower()


def _task_public_title(task: Task, fallback: str) -> str:
    title = str(getattr(task, "poster_llm_title", "") or "").strip()
    return title[:96] if title else fallback


def _rig_article_static_example(rig_key: str) -> Dict[str, str]:
    item = dict(DEFAULT_RIG_ARTICLE_STATIC_EXAMPLE)
    item.update(RIG_ARTICLE_STATIC_EXAMPLES.get(rig_key, {}))
    return item


def _build_rig_article_html(rig_key: str, lang: str, examples: List[Task]) -> str:
    base = (APP_URL or "https://autorig.online").rstrip("/")
    lang = lang if lang in RIG_ARTICLE_LANGS else "en"
    text = _rig_article_text(rig_key, lang)
    ui = text["ui"]
    is_indexed_lang = lang in RIG_ARTICLE_INDEXED_LANGS
    canonical_lang = lang if is_indexed_lang else RIG_ARTICLE_INDEXED_LANGS[0]
    canonical = f"{base}{_rig_article_path(rig_key, canonical_lang)}"
    localized_urls = _rig_article_localized_urls(base, rig_key)
    advertised_localized_urls = {
        hreflang: localized_urls[hreflang]
        for hreflang in RIG_ARTICLE_INDEXED_LANGS
        if hreflang in localized_urls
    }
    static_example = _rig_article_static_example(rig_key)
    static_example_image = f"{base}{static_example['image']}"
    static_example_url = f"{base}{static_example['url']}"
    first_image = f"{base}/thumb/{examples[0].id}" if examples else static_example_image
    robots_content = "index,follow" if is_indexed_lang else "noindex,follow"
    article_json = {
        "@context": "https://schema.org",
        "@type": "TechArticle",
        "headline": text["title"],
        "description": text["description"],
        "inLanguage": ui["html_lang"],
        "url": canonical,
        "mainEntityOfPage": canonical,
        "image": first_image,
        "keywords": ", ".join(text["keywords"]),
        "publisher": {"@type": "Organization", "name": "AutoRig.online", "url": base},
        "about": [
            text["label"],
            "AI auto rigging",
            "animal rigging",
            "GLB FBX OBJ workflow",
            "Blender Unity Unreal export",
        ],
    }
    faq_json = {
        "@context": "https://schema.org",
        "@type": "FAQPage",
        "mainEntity": [
            {
                "@type": "Question",
                "name": q,
                "acceptedAnswer": {"@type": "Answer", "text": a},
            }
            for q, a in text["faq"]
        ],
    }
    breadcrumb_json = {
        "@context": "https://schema.org",
        "@type": "BreadcrumbList",
        "itemListElement": [
            {"@type": "ListItem", "position": 1, "name": "AutoRig.online", "item": base},
            {"@type": "ListItem", "position": 2, "name": ui["guides"], "item": f"{base}/guides"},
            {"@type": "ListItem", "position": 3, "name": text["h1"], "item": canonical},
        ],
    }
    item_list_json = {
        "@context": "https://schema.org",
        "@type": "ItemList",
        "name": f"{text['label']} AutoRig examples",
        "itemListElement": [
            {
                "@type": "ListItem",
                "position": idx + 1,
                "url": f"{base}/task?id={task.id}",
                "name": _task_public_title(task, text["h1"]),
                "image": f"{base}/thumb/{task.id}",
            }
            for idx, task in enumerate(examples)
        ] if examples else [
            {
                "@type": "ListItem",
                "position": 1,
                "url": static_example_url,
                "name": static_example["title"],
                "image": static_example_image,
            }
        ],
    }
    alt_links = "\n".join(
        f'    <link rel="alternate" hreflang="{hreflang}" href="{html.escape(url, quote=True)}">'
        for hreflang, url in advertised_localized_urls.items()
    )
    alt_links += f'\n    <link rel="alternate" hreflang="x-default" href="{html.escape(localized_urls["en"], quote=True)}">'
    examples_html = ""
    if examples:
        cards: List[str] = []
        for task in examples:
            task_title = html.escape(_task_public_title(task, text["h1"]), quote=True)
            cards.append(f"""
                    <a class="rig-article-example" href="/task?id={html.escape(task.id, quote=True)}">
                        <span class="rig-article-example-media">
                            <img src="/thumb/{html.escape(task.id, quote=True)}" alt="{task_title}" loading="lazy" width="360" height="640">
                        </span>
                        <span class="rig-article-example-title">{task_title}</span>
                        <span class="rig-article-example-link">{html.escape(ui["open_example"])}</span>
                    </a>""")
        examples_html = "\n".join(cards)
    else:
        static_title = html.escape(static_example["title"], quote=True)
        examples_html = f"""
                    <a class="rig-article-example" href="{html.escape(static_example["url"], quote=True)}">
                        <span class="rig-article-example-media">
                            <img src="{html.escape(static_example["image"], quote=True)}" alt="{static_title}" loading="lazy" width="640" height="360">
                        </span>
                        <span class="rig-article-example-title">{static_title}</span>
                        <span class="rig-article-example-link">Open animal rig examples</span>
                    </a>"""

    faq_html = "\n".join(
        f"""
                    <article class="rig-article-faq-item">
                        <h3>{html.escape(q)}</h3>
                        <p>{html.escape(a)}</p>
                    </article>"""
        for q, a in text["faq"]
    )

    return f"""<!DOCTYPE html>
<html lang="{html.escape(ui["html_lang"], quote=True)}">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{html.escape(text["title"])}</title>
    <meta name="description" content="{html.escape(text["description"], quote=True)}">
    <meta name="keywords" content="{html.escape(", ".join(text["keywords"]), quote=True)}">
    <meta name="robots" content="{robots_content}">
    <link rel="canonical" href="{html.escape(canonical, quote=True)}">
{alt_links}
    <meta property="og:type" content="article">
    <meta property="og:url" content="{html.escape(canonical, quote=True)}">
    <meta property="og:title" content="{html.escape(text["title"], quote=True)}">
    <meta property="og:description" content="{html.escape(text["description"], quote=True)}">
    <meta property="og:image" content="{html.escape(first_image, quote=True)}">
    <meta property="og:site_name" content="AutoRig.online">
    <meta name="twitter:card" content="summary_large_image">
    <meta name="twitter:title" content="{html.escape(text["title"], quote=True)}">
    <meta name="twitter:description" content="{html.escape(text["description"], quote=True)}">
    <meta name="twitter:image" content="{html.escape(first_image, quote=True)}">
    <script type="application/ld+json">{json.dumps(article_json, ensure_ascii=False)}</script>
    <script type="application/ld+json">{json.dumps(faq_json, ensure_ascii=False)}</script>
    <script type="application/ld+json">{json.dumps(breadcrumb_json, ensure_ascii=False)}</script>
    <script type="application/ld+json">{json.dumps(item_list_json, ensure_ascii=False)}</script>
    <link rel="stylesheet" href="/static/css/styles.css?v=20260516-rig-type-seo">
</head>
<body data-layout-free3d-init="none">
    <div id="site-header"></div>
    <main class="rig-article-page">
        <section class="rig-article-hero">
            <div class="container rig-article-hero-inner">
                <p class="rig-article-kicker">{html.escape(ui["kicker"])}</p>
                <h1>{html.escape(text["h1"])}</h1>
                <p class="rig-article-lead">{html.escape(text["lead"])}</p>
                <div class="rig-article-actions">
                    <a class="btn btn-primary" href="/">{html.escape(ui["cta_upload"])}</a>
                    <a class="btn btn-secondary" href="/gallery?rig_type={html.escape(rig_key, quote=True)}">{html.escape(ui["cta_gallery"])}</a>
                </div>
            </div>
        </section>
        <section class="container rig-article-section">
            <div class="rig-article-content-grid">
                <article class="rig-article-panel">
                    <h2>{html.escape(ui["overview"])}</h2>
                    <p>{html.escape(text["shape"])}</p>
                    <p>{html.escape(text["use"])}</p>
                </article>
                <article class="rig-article-panel">
                    <h2>{html.escape(ui["workflow"])}</h2>
                    <p>{html.escape(text["workflow"])}</p>
                </article>
                <article class="rig-article-panel">
                    <h2>{html.escape(ui["prep"])}</h2>
                    <p>{html.escape(text["prep"])}</p>
                </article>
            </div>
        </section>
        <section class="container rig-article-section">
            <div class="rig-article-section-header">
                <h2>{html.escape(ui["examples"])}</h2>
                <p>{html.escape(ui["examples_intro"])}</p>
            </div>
            <div class="rig-article-examples">
{examples_html}
            </div>
        </section>
        <section class="container rig-article-section">
            <div class="rig-article-section-header">
                <h2>{html.escape(ui["faq"])}</h2>
            </div>
            <div class="rig-article-faq">
{faq_html}
            </div>
        </section>
    </main>
    <div id="site-footer"></div>
    <script src="/static/js/header.js?v=20260516-mobile-nav"></script>
    <script src="/static/js/footer.js?v=20260516-seo-layout"></script>
    <script src="/static/js/site-layout.js?v=20260516-seo-layout"></script>
    <script src="/static/js/i18n.js"></script>
</body>
</html>
"""


async def _rig_article_response(rig_key: str, lang: str, db: AsyncSession) -> HTMLResponse:
    if rig_key not in RIG_ARTICLE_TYPES or lang not in RIG_ARTICLE_LANGS:
        raise HTTPException(status_code=404, detail="Not found")
    examples = await _rig_article_examples(db, rig_key)
    return HTMLResponse(content=_inject_static_layout(_build_rig_article_html(rig_key, lang, examples)))


def _resolve_worker_base_from_task(task) -> Optional[str]:
    """Resolve worker base URL from task metadata without requiring worker_api."""
    from workers import get_worker_base_url

    # 1) Best source: normalized worker_api.
    if getattr(task, "worker_api", None):
        try:
            return get_worker_base_url(task.worker_api)
        except Exception:
            pass

    # 2) Progress page can contain the worker host.
    progress_page = str(getattr(task, "progress_page", "") or "").strip()
    if progress_page:
        try:
            parsed = urlparse(progress_page)
            if parsed.scheme and parsed.netloc:
                return f"{parsed.scheme}://{parsed.netloc}"
        except Exception:
            pass

    # 3) Fallback to any known ready/output URL host.
    for url in (list(getattr(task, "ready_urls", []) or []) + list(getattr(task, "output_urls", []) or [])):
        try:
            parsed = urlparse(str(url).strip())
            if parsed.scheme and parsed.netloc:
                return f"{parsed.scheme}://{parsed.netloc}"
        except Exception:
            continue

    return None


# Skip GZipMiddleware for GLB: browsers send Accept-Encoding: gzip; streaming gzip
# over HTTP/2 has caused ERR_HTTP2_PROTOCOL_ERROR in the wild (same idea as video proxy).
_GLB_FILE_HTTP_HEADERS: Dict[str, str] = {
    "Cache-Control": "public, max-age=86400",
    "Access-Control-Allow-Origin": "*",
    "Content-Encoding": "identity",
}
_ANIMAL_VARIANT_FIRST_BYTE_TIMEOUT_SECONDS = 5.0

_GLB_VIEWER_PROFILES = frozenset({"optimized", "runtime", "original"})
_GLB_FETCH_BACKOFF_UNTIL: Dict[Tuple[str, str], float] = {}
_GLB_FETCH_BACKOFF_MAX_ENTRIES = 512


def _record_glb_fetch_backoff(
    key: Tuple[str, str],
    failure_backoff_seconds: float,
) -> None:
    """Remember a failed optional fetch without growing process state forever."""
    if failure_backoff_seconds <= 0:
        return

    now = time.monotonic()
    for expired_key, expires_at in list(_GLB_FETCH_BACKOFF_UNTIL.items()):
        if expires_at <= now:
            _GLB_FETCH_BACKOFF_UNTIL.pop(expired_key, None)

    max_entries = max(1, int(_GLB_FETCH_BACKOFF_MAX_ENTRIES))
    if key not in _GLB_FETCH_BACKOFF_UNTIL and len(_GLB_FETCH_BACKOFF_UNTIL) >= max_entries:
        remove_count = len(_GLB_FETCH_BACKOFF_UNTIL) - max_entries + 1
        oldest = sorted(
            _GLB_FETCH_BACKOFF_UNTIL.items(),
            key=lambda item: item[1],
        )[:remove_count]
        for oldest_key, _expires_at in oldest:
            _GLB_FETCH_BACKOFF_UNTIL.pop(oldest_key, None)

    _GLB_FETCH_BACKOFF_UNTIL[key] = now + failure_backoff_seconds


def _glb_viewer_headers(profile: str) -> Dict[str, str]:
    normalized = str(profile or "").strip().lower()
    if normalized not in _GLB_VIEWER_PROFILES:
        normalized = "original"
    return {
        **_GLB_FILE_HTTP_HEADERS,
        "Content-Disposition": "inline",
        "X-AutoRig-Viewer-Profile": normalized,
    }


async def _proxy_model_file(
    url: str,
    filename: str,
    *,
    as_attachment: bool = False,
    required_snapshot: Optional[Dict[str, Any]] = None,
) -> StreamingResponse:
    """Proxy a model file from worker with streaming.

    Uses streaming to avoid timeout on slow workers.
    Content-Encoding identity skips app-level gzip on binary streams.
    """
    # Determine content type
    ext = filename.split(".")[-1].lower()
    content_types = {
        "glb": "model/gltf-binary",
        "fbx": "application/octet-stream",
        "blend": "application/x-blender",
        "json": "application/json",
        "mp4": "video/mp4",
        "zip": "application/zip",
    }
    content_type = content_types.get(ext, "application/octet-stream")
    
    # Large ZIP bundles: allow long reads from worker (nginx should use long proxy_read_timeout too).
    allow_redirects = required_snapshot is None
    client = worker_http_client(
        timeout=httpx.Timeout(connect=60.0, read=600.0, write=60.0, pool=60.0),
        follow_redirects=allow_redirects,
    )
    try:
        req = client.build_request("GET", url)
        upstream = await client.send(req, stream=True, follow_redirects=allow_redirects)
    except Exception as e:
        await client.aclose()
        raise HTTPException(status_code=502, detail=f"Model source unavailable: {e}")

    if upstream.status_code != 200:
        status = 503 if required_snapshot is not None else (404 if upstream.status_code == 404 else 502)
        try:
            await upstream.aclose()
        finally:
            await client.aclose()
        if required_snapshot is not None:
            raise _retryable_animal_variant_not_ready(
                f"Variant artifact changed before download (HTTP {upstream.status_code}); retry shortly"
            )
        raise HTTPException(status_code=status, detail=f"Model source returned HTTP {upstream.status_code}")

    resources_closed = False

    async def _close_stream_resources():
        nonlocal resources_closed
        if resources_closed:
            return
        resources_closed = True
        try:
            await upstream.aclose()
        finally:
            await client.aclose()

    disp = "attachment" if as_attachment else "inline"
    headers = {
        "Content-Disposition": f'{disp}; filename="{filename}"',
        "Cache-Control": "private, max-age=0" if as_attachment else "public, max-age=86400",
        "Access-Control-Allow-Origin": "*",
        "X-Content-Type-Options": "nosniff",
        "Content-Encoding": "identity",
    }
    content_length = upstream.headers.get("content-length")
    last_modified = upstream.headers.get("last-modified")
    etag = upstream.headers.get("etag")
    body_iterator = upstream.aiter_bytes(chunk_size=131072)
    if required_snapshot is not None:
        expected_length = required_snapshot.get("content_length")
        expected_etag = str(required_snapshot.get("etag") or "")
        expected_last_modified = str(required_snapshot.get("last_modified") or "")
        actual_length: Optional[int] = None
        if content_length and str(content_length).isdigit():
            actual_length = int(str(content_length))
        metadata_matches = (
            isinstance(expected_length, int)
            and expected_length > 0
            and actual_length == expected_length
            and (not expected_etag or str(etag or "") == expected_etag)
            and (not expected_last_modified or str(last_modified or "") == expected_last_modified)
        )
        if not metadata_matches:
            await _close_stream_resources()
            raise _retryable_animal_variant_not_ready(
                "Variant artifact metadata is empty or changed; retry the same download shortly"
            )

        async def _read_first_nonempty_chunk() -> bytes:
            async for chunk in body_iterator:
                if chunk:
                    return chunk
            return b""

        try:
            first_chunk = await asyncio.wait_for(
                _read_first_nonempty_chunk(),
                timeout=_ANIMAL_VARIANT_FIRST_BYTE_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            await _close_stream_resources()
            raise _retryable_animal_variant_not_ready(
                "Variant artifact did not produce a first byte in time; retry shortly"
            )
        except Exception:
            await _close_stream_resources()
            raise _retryable_animal_variant_not_ready(
                "Variant artifact stream failed before the first byte; retry shortly"
            )
        if not first_chunk:
            await _close_stream_resources()
            raise _retryable_animal_variant_not_ready(
                "Variant artifact returned an empty body; retry the same download shortly"
            )

        async def _verified_body_iterator():
            try:
                yield first_chunk
                async for chunk in body_iterator:
                    if chunk:
                        yield chunk
            finally:
                await _close_stream_resources()

        response_body = _verified_body_iterator()
    else:
        response_body = body_iterator
    if content_length:
        headers["Content-Length"] = content_length
    if last_modified:
        headers["Last-Modified"] = last_modified
    if etag:
        headers["ETag"] = etag

    media_type = upstream.headers.get("content-type") or content_type
    return StreamingResponse(
        response_body,  # 128KB chunks; guarded downloads prefetch one non-empty chunk.
        media_type=media_type,
        headers=headers,
        background=BackgroundTask(_close_stream_resources),
    )


def _validate_glb(data: bytes) -> bool:
    """Validate GLB file is complete and not corrupted.
    
    GLB header format (12 bytes):
    - bytes 0-3: magic "glTF" (0x46546C67)
    - bytes 4-7: version (should be 2)
    - bytes 8-11: total file length (little endian)
    """
    if len(data) < 12:
        return False
    # Check magic header
    if data[:4] != b'glTF':
        return False
    # Check version (should be 1 or 2)
    version = int.from_bytes(data[4:8], 'little')
    if version not in (1, 2):
        return False
    # Check file length matches header
    expected_length = int.from_bytes(data[8:12], 'little')
    if len(data) != expected_length:
        print(f"[GLB Validate] Length mismatch: header says {expected_length}, actual {len(data)}")
        return False
    return True


def _validate_glb_file(path: Path) -> bool:
    """Validate GLB header and declared length without loading the whole file into RAM."""
    try:
        actual_size = path.stat().st_size
        if actual_size < 12:
            return False
        with path.open("rb") as f:
            header = f.read(12)
    except Exception as e:
        print(f"[GLB Validate] Failed to read {path.name}: {e}")
        return False

    if header[:4] != b"glTF":
        return False
    version = int.from_bytes(header[4:8], "little")
    if version not in (1, 2):
        return False
    expected_length = int.from_bytes(header[8:12], "little")
    if actual_size != expected_length:
        print(f"[GLB Validate] Length mismatch for {path.name}: header says {expected_length}, actual {actual_size}")
        return False
    return True


_MAX_VIEWER_GLB_JSON_BYTES = 32 * 1024 * 1024


def _validate_viewer_animation_glb_file(path: Path) -> bool:
    """Require a complete GLB v2 with renderable meshes and playable animation."""
    if not _validate_glb_file(path):
        return False
    try:
        with path.open("rb") as source:
            header = source.read(12)
            if int.from_bytes(header[4:8], "little") != 2:
                return False
            payload = None
            while source.tell() + 8 <= path.stat().st_size:
                chunk_header = source.read(8)
                if len(chunk_header) != 8:
                    return False
                chunk_length = int.from_bytes(chunk_header[:4], "little")
                chunk_type = chunk_header[4:8]
                if chunk_length < 0 or source.tell() + chunk_length > path.stat().st_size:
                    return False
                if chunk_type == b"JSON":
                    if chunk_length <= 0 or chunk_length > _MAX_VIEWER_GLB_JSON_BYTES:
                        return False
                    raw_json = source.read(chunk_length).rstrip(b" \t\r\n\x00")
                    payload = json.loads(raw_json.decode("utf-8"))
                    break
                source.seek(chunk_length, os.SEEK_CUR)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return False

    if not isinstance(payload, dict):
        return False
    meshes = payload.get("meshes")
    animations = payload.get("animations")
    has_mesh = (
        isinstance(meshes, list)
        and any(
            isinstance(mesh, dict)
            and isinstance(mesh.get("primitives"), list)
            and bool(mesh["primitives"])
            for mesh in meshes
        )
    )
    has_animation = (
        isinstance(animations, list)
        and any(
            isinstance(animation, dict)
            and isinstance(animation.get("channels"), list)
            and bool(animation["channels"])
            and isinstance(animation.get("samplers"), list)
            and bool(animation["samplers"])
            for animation in animations
        )
    )
    return bool(has_mesh and has_animation)


async def _stream_httpx_response_to_file(
    response: httpx.Response,
    destination: Path,
    *,
    max_bytes: Optional[int] = None,
) -> int:
    """Stream an upstream response to disk to avoid buffering large files in memory."""
    bytes_written = 0
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        with destination.open("wb") as f:
            async for chunk in response.aiter_bytes(1024 * 1024):
                if not chunk:
                    continue
                f.write(chunk)
                bytes_written += len(chunk)
                if max_bytes is not None and bytes_written > max_bytes:
                    raise ValueError(f"Download exceeds {max_bytes} bytes")
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
            try:
                if hasattr(os, "posix_fadvise") and hasattr(os, "POSIX_FADV_DONTNEED"):
                    os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            except OSError:
                pass
        return bytes_written
    except Exception:
        try:
            destination.unlink()
        except OSError:
            pass
        raise


def _extract_upload_token_from_input_url(input_url: Optional[str]) -> Optional[str]:
    if not input_url:
        return None
    try:
        parsed = urlparse(input_url)
        path_parts = [part for part in (parsed.path or "").split("/") if part]
    except Exception:
        return None
    if len(path_parts) >= 2 and path_parts[0] == "u":
        return path_parts[1]
    return None


def _estimate_path_size(path: Path) -> int:
    try:
        if not path.exists():
            return 0
        if path.is_file():
            return path.stat().st_size
        return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    except Exception:
        return 0


def _upload_path_for_token(upload_token: Optional[str]) -> Optional[Path]:
    if not upload_token or upload_token in (".", "..") or "/" in upload_token or "\\" in upload_token:
        return None
    try:
        base = Path(UPLOAD_DIR).resolve()
        path = (base / upload_token).resolve()
        if path == base or os.path.commonpath([str(base), str(path)]) != str(base):
            return None
        return path
    except Exception:
        return None


def _iter_task_artifact_paths(task: Task) -> List[Path]:
    paths: List[Path] = [
        TASK_CACHE_DIR / task.id,
        Path("/var/autorig/videos") / f"{task.id}.mp4",
    ]
    paths.extend(GLB_CACHE_DIR.glob(f"{task.id}_*"))
    upload_token = _extract_upload_token_from_input_url(getattr(task, "input_url", None))
    upload_path = _upload_path_for_token(upload_token)
    if upload_path:
        paths.append(upload_path)

    unique_paths: List[Path] = []
    seen: set[str] = set()
    for path in paths:
        key = str(path)
        if key in seen:
            continue
        seen.add(key)
        unique_paths.append(path)
    return unique_paths


def _delete_task_artifacts(task: Task) -> tuple[int, int]:
    deleted_items = 0
    freed_bytes = 0
    for path in _iter_task_artifact_paths(task):
        if not path.exists():
            continue
        item_size = _estimate_path_size(path)
        try:
            if path.is_dir():
                shutil.rmtree(path)
            else:
                path.unlink()
            deleted_items += 1
            freed_bytes += item_size
        except Exception as e:
            print(f"[Disk Cleanup] Failed to delete task artifact {path}: {e}")
    return deleted_items, freed_bytes


async def _delete_task_record_and_related(db: AsyncSession, task_id: str) -> None:
    await db.execute(delete(TaskLike).where(TaskLike.task_id == task_id))
    await db.execute(delete(TaskFilePurchase).where(TaskFilePurchase.task_id == task_id))
    await db.execute(delete(TaskAnimationPurchase).where(TaskAnimationPurchase.task_id == task_id))
    await db.execute(delete(TaskAnimationBundlePurchase).where(TaskAnimationBundlePurchase.task_id == task_id))
    await db.execute(delete(Task).where(Task.id == task_id))
    await db.commit()


async def admin_delete_task_full(db: AsyncSession, task_id: str) -> bool:
    """Remove task files on disk and DB row + related rows. Returns True if the task existed."""
    task = await get_task_by_id(db, task_id)
    if not task:
        return False
    _delete_task_artifacts(task)
    await _delete_task_record_and_related(db, task_id)
    return True


async def process_stuck_hour_tasks(db: AsyncSession) -> int:
    """
    processing + 0 ready, no real progress for >= STUCK_HOUR_MINUTES:
    requeue (admin-style) up to STUCK_HOUR_MAX_REQUEUES times. Collection
    members then use the bounded restart policy and are never deleted here;
    legacy standalone tasks retain the existing cleanup behavior.
    """
    now = datetime.utcnow()
    r = await db.execute(
        select(Task).where(
            Task.status == "processing",
            Task.pipeline_kind != "v3",
            # a picture task (pipeline_kind generate) waits for renderfin CharGen, which owns its retries and deadline;
            # the legacy requeue wiped its job and after 3 rounds deleted the customer task (owner tasks 50d0b9b4,
            # 3aa044dc, 591c0b79, 2026-10-17)
            Task.pipeline_kind != "generate",
            Task.preemption_state.notin_(("requested", "stopping")),
        )
    )
    processing = list(r.scalars().all())
    to_requeue: List[Task] = []
    collection_recovery: List[Task] = []
    to_delete_ids: List[str] = []
    for task in processing:
        if (task.ready_count or 0) != 0:
            continue
        if get_task_no_progress_minutes(task, now=now) < STUCK_HOUR_MINUTES:
            continue
        cnt = task.stuck_hour_requeue_count or 0
        if cnt >= STUCK_HOUR_MAX_REQUEUES:
            if str(task.collection_guid or "").strip():
                collection_recovery.append(task)
            else:
                to_delete_ids.append(task.id)
        else:
            to_requeue.append(task)
    actions = 0
    for task in to_requeue:
        try:
            if not await admin_requeue_task_to_created(db, task):
                continue
            task.stuck_hour_requeue_count = (task.stuck_hour_requeue_count or 0) + 1
            actions += 1
            print(
                f"[StuckHour] Requeued {task.id} (stuck_hour_requeue_count={task.stuck_hour_requeue_count})"
            )
        except Exception as e:
            print(f"[StuckHour] Requeue failed {task.id}: {e}")
    if to_requeue:
        await db.commit()
    for task in collection_recovery:
        try:
            reset = await reset_stale_task(db, task)
            actions += 1
            if reset:
                print(
                    f"[StuckHour] Preserved and requeued collection task {task.id} "
                    f"(restart_count={task.restart_count})"
                )
            else:
                print(
                    f"[StuckHour] Preserved exhausted collection task {task.id} as error"
                )
        except Exception as e:
            print(f"[StuckHour] Collection recovery failed {task.id}: {e}")
    # customer sources and outputs are never deleted (AGENTS.md): an exhausted task is closed as failed_stuck with its
    # row and files kept (it used to be deleted here). The status stays the terminal "error" that every reader, refund
    # and the task page already understand; the error_string failed_stuck names the cause.
    from tasks import _schedule_task_error_notification, release_task_workload_lease

    for tid in to_delete_ids:
        try:
            t = await get_task_by_id(db, tid)
            if not t:
                continue
            await release_task_workload_lease(db, t, outcome="released", clear_for_retry=False)
            t.status = "error"
            t.error_message = (
                f"failed_stuck: no progress after {t.stuck_hour_requeue_count or 0} automatic requeues "
                f"({STUCK_HOUR_MINUTES} min each); files kept"
            )
            t.updated_at = datetime.utcnow()
            await db.commit()
            _schedule_task_error_notification(t.id)
            actions += 1
            print(f"[StuckHour] failed_stuck {tid} (stuck_hour requeues exhausted; row and files kept)")
        except Exception as e:
            print(f"[StuckHour] failed_stuck close failed {tid}: {e}")
            await db.rollback()
    return actions


def purge_task_cache_bundle_zips(
    record_items: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[int, int]:
    """
    Remove regenerable **/*.zip under TASK_CACHE_DIR (full-task download bundles).
    If record_items is a list, append the same entries cleanup_disk_space uses for admin summaries.
    Returns (deleted_file_count, freed_bytes).
    """
    deleted = 0
    freed = 0
    if not TASK_CACHE_DIR.exists():
        return deleted, freed
    for zp in TASK_CACHE_DIR.rglob("*.zip"):
        if not zp.is_file():
            continue
        try:
            relative_parts = zp.relative_to(TASK_CACHE_DIR).parts
            task_dir = TASK_CACHE_DIR / relative_parts[0] if relative_parts else None
        except ValueError:
            task_dir = None
        if task_dir is not None and _task_cache_dir_is_preserved(task_dir):
            continue
        try:
            sz = zp.stat().st_size
            zp.unlink()
            deleted += 1
            freed += sz
            print(f"[Disk] Removed bundle zip {zp} ({sz / (1024**2):.1f} MB)")
            if record_items is not None:
                try:
                    rel = str(zp.relative_to(TASK_CACHE_DIR))
                except ValueError:
                    rel = zp.name
                record_items.append(
                    {"path": rel, "type": "bundle_zip", "size_mb": sz / (1024**2)}
                )
        except Exception as e:
            print(f"[Disk] Failed to remove zip {zp}: {e}")
    return deleted, freed


async def purge_terminal_upload_dirs(
    db: AsyncSession,
    *,
    target_free_bytes: Optional[int] = None,
    min_age_hours: float = UPLOAD_PRESSURE_CLEANUP_MIN_AGE_HOURS,
    record_items: Optional[List[Dict[str, Any]]] = None,
) -> Tuple[int, int]:
    """
    Under disk pressure, remove original upload folders for completed/failed tasks.

    This preserves public gallery rows, cached task downloads, GLB cache, videos, and
    poster assets. Upload folders for created/processing tasks are always protected.
    """
    upload_base = Path(UPLOAD_DIR)
    if not upload_base.exists():
        return 0, 0

    cutoff_ts = time.time() - max(0.0, float(min_age_hours)) * 3600
    protected_tokens: set[str] = set()
    candidate_paths: Dict[str, Path] = {}

    rows = (
        await db.execute(
            select(Task.id, Task.status, Task.input_url)
            .where(Task.input_url.isnot(None))
        )
    ).all()

    for _task_id, status, input_url in rows:
        token = _extract_upload_token_from_input_url(input_url)
        if not token:
            continue
        path = _upload_path_for_token(token)
        if path is None or not path.is_dir():
            continue
        if status not in ("done", "error"):
            protected_tokens.add(token)
            candidate_paths.pop(token, None)
            continue
        if token not in protected_tokens:
            candidate_paths[token] = path

    cleanable: List[Tuple[float, Path]] = []
    for token, path in candidate_paths.items():
        if token in protected_tokens:
            continue
        try:
            mtime = path.stat().st_mtime
        except OSError:
            continue
        if mtime < cutoff_ts:
            cleanable.append((mtime, path))

    cleanable.sort(key=lambda x: x[0])
    deleted = 0
    freed = 0

    for _mtime, path in cleanable:
        if target_free_bytes is not None and shutil.disk_usage("/").free >= target_free_bytes:
            break
        if not path.is_dir():
            continue
        size = _estimate_path_size(path)
        try:
            shutil.rmtree(path)
            deleted += 1
            freed += size
            print(f"[Disk] Removed terminal upload {path.name} ({size / (1024**2):.1f} MB)")
            if record_items is not None:
                record_items.append(
                    {
                        "path": path.name,
                        "type": "terminal_upload",
                        "size_mb": size / (1024**2),
                    }
                )
        except Exception as e:
            print(f"[Disk] Failed to remove terminal upload {path}: {e}")

    return deleted, freed


async def ensure_disk_headroom_for_new_task(
    db: AsyncSession,
    *,
    delete_task_rows: bool = AUTOMATIC_TASK_DB_DELETION,
) -> dict:
    """
    Run when creating a new task: if free space on / is below NEW_TASK_MIN_FREE_GB,
    first delete bundle ZIPs, then old terminal-task upload originals; if still low,
    delete oldest done/error tasks (DB + artifacts) until free space target is met or
    NEW_TASK_PURGE_TASKS_MAX_FREED_GB of data was removed in that final phase.
    """
    target_bytes = NEW_TASK_MIN_FREE_GB * 1024 * 1024 * 1024
    max_task_phase_bytes = NEW_TASK_PURGE_TASKS_MAX_FREED_GB * 1024 * 1024 * 1024

    free_bytes = shutil.disk_usage("/").free
    summary: Dict[str, Any] = {
        "initial_free_gb": free_bytes / (1024**3),
        "zips_deleted": 0,
        "zip_freed_bytes": 0,
        "terminal_uploads_deleted": 0,
        "terminal_upload_freed_bytes": 0,
        "tasks_purged": 0,
        "task_phase_freed_bytes": 0,
        "final_free_gb": free_bytes / (1024**3),
    }

    if free_bytes >= target_bytes:
        return summary

    zd, zb = purge_task_cache_bundle_zips()
    summary["zips_deleted"] = zd
    summary["zip_freed_bytes"] = zb

    free_bytes = shutil.disk_usage("/").free
    summary["final_free_gb"] = free_bytes / (1024**3)
    if free_bytes >= target_bytes:
        if zd:
            print(
                f"[NewTask Disk] ZIP purge: removed {zd} file(s), "
                f"{free_bytes / (1024**3):.2f} GB free (target {NEW_TASK_MIN_FREE_GB} GB)"
            )
        return summary

    ud, ub = await purge_terminal_upload_dirs(db, target_free_bytes=target_bytes)
    summary["terminal_uploads_deleted"] = ud
    summary["terminal_upload_freed_bytes"] = ub

    free_bytes = shutil.disk_usage("/").free
    summary["final_free_gb"] = free_bytes / (1024**3)
    if free_bytes >= target_bytes:
        if ud:
            print(
                f"[NewTask Disk] Upload purge: removed {ud} folder(s), "
                f"{free_bytes / (1024**3):.2f} GB free (target {NEW_TASK_MIN_FREE_GB} GB)"
            )
        return summary

    if not delete_task_rows:
        print(
            f"[NewTask Disk] Still low after non-DB cleanup: "
            f"{free_bytes / (1024**3):.2f} GB free (target {NEW_TASK_MIN_FREE_GB} GB); "
            "skipping task DB row purge"
        )
        try:
            from telegram_bot import broadcast_disk_space_low

            await broadcast_disk_space_low(
                free_gb=summary["final_free_gb"],
                target_gb=NEW_TASK_MIN_FREE_GB,
                zips_deleted=summary["zips_deleted"],
                tasks_purged=0,
            )
        except Exception as e:
            print(f"[NewTask Disk] Telegram disk-low notify failed: {e}")
        return summary

    task_phase_freed = 0
    res = await db.execute(
        select(Task)
        .where(Task.status.in_(["done", "error"]))
        .order_by(Task.created_at.asc().nulls_last())
    )
    candidates: List[Task] = list(res.scalars().all())

    for task in candidates:
        free_bytes = shutil.disk_usage("/").free
        if free_bytes >= target_bytes:
            break
        if task_phase_freed >= max_task_phase_bytes:
            print(
                f"[NewTask Disk] Task purge cap reached "
                f"({task_phase_freed / (1024**3):.2f} / {NEW_TASK_PURGE_TASKS_MAX_FREED_GB} GB); "
                f"free {free_bytes / (1024**3):.2f} GB"
            )
            break

        _del_n, f_bytes = _delete_task_artifacts(task)
        try:
            await _delete_task_record_and_related(db, task.id)
            summary["tasks_purged"] += 1
            task_phase_freed += f_bytes
            summary["task_phase_freed_bytes"] = task_phase_freed
            print(
                f"[NewTask Disk] Purged oldest terminal task {task.id} ({task.status}), "
                f"~{f_bytes / (1024**2):.1f} MB artifacts"
            )
        except Exception as e:
            await db.rollback()
            print(f"[NewTask Disk] Failed to purge task {task.id}: {e}")

    free_bytes = shutil.disk_usage("/").free
    summary["final_free_gb"] = free_bytes / (1024**3)
    if summary["zips_deleted"] or summary["terminal_uploads_deleted"] or summary["tasks_purged"]:
        print(
            f"[NewTask Disk] Headroom pass done: zips={summary['zips_deleted']}, "
            f"uploads={summary['terminal_uploads_deleted']}, "
            f"tasks={summary['tasks_purged']}, free now {summary['final_free_gb']:.2f} GB "
            f"(target {NEW_TASK_MIN_FREE_GB} GB)"
        )
    if free_bytes < target_bytes:
        try:
            from telegram_bot import broadcast_disk_space_low

            await broadcast_disk_space_low(
                free_gb=summary["final_free_gb"],
                target_gb=NEW_TASK_MIN_FREE_GB,
                zips_deleted=summary["zips_deleted"],
                tasks_purged=summary["tasks_purged"],
            )
        except Exception as e:
            print(f"[NewTask Disk] Telegram disk-low notify failed: {e}")
    return summary


# Downloads · V3 (owner bug 2026-10-12: from 19:24 to 05:55 UTC every upload got 503 and nobody knew): one DEV
# alert when the disk guard starts refusing new work, one when it lets work in again. The episode lives in a file so
# a restart neither repeats nor loses it.
NEW_WORK_PAUSE_STATE = Path(os.getenv("AUTORIG_NEW_WORK_PAUSE_STATE", "/srv/autorig/data/var/funnel/new-work-pause.json"))


def _dev_alert_text(text: str) -> None:
    import urllib.request

    boundary = "pause" + os.urandom(8).hex()
    parts = []
    for name, value in (("agent", "AutoRig · Server"), ("project", "AutoRig Online"), ("kind", "text"), ("caption", text)):
        parts.append((f"--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n"
                      f"Content-Type: text/plain; charset=utf-8\r\n\r\n").encode("utf-8") + value.encode("utf-8") + b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode("utf-8"))
    req = urllib.request.Request(os.getenv("AUTORIG_DEV_SEND", "https://autorig.online/dev/api/send"),
                                 data=b"".join(parts), method="POST",
                                 headers={"Content-Type": f"multipart/form-data; boundary={boundary}",
                                          "User-Agent": "autorig-storage/1"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            print(f"[Request Disk] DEV alert sent ({resp.status})")
    except Exception as exc:
        print(f"[Request Disk] DEV alert failed: {exc}")


def _new_work_pause_event(paused: bool, reason: str = "") -> None:
    """Called on every guarded request: alerts only when the paused/open state changes."""
    try:
        exists = NEW_WORK_PAUSE_STATE.is_file()
        if paused and not exists:
            NEW_WORK_PAUSE_STATE.parent.mkdir(parents=True, exist_ok=True)
            tmp = NEW_WORK_PAUSE_STATE.with_suffix(".tmp")
            tmp.write_text(json.dumps({"since": datetime.utcnow().isoformat() + "Z", "reason": reason[:300]}))
            os.replace(tmp, NEW_WORK_PAUSE_STATE)
            text = (f"🛑 AutoRig: new tasks are PAUSED by the disk guard — every upload gets 503 until it clears. "
                    f"{reason[:240]}")
        elif not paused and exists:
            try:
                since = json.loads(NEW_WORK_PAUSE_STATE.read_text()).get("since", "?")
            except (OSError, ValueError):
                since = "?"
            NEW_WORK_PAUSE_STATE.unlink(missing_ok=True)
            text = f"✅ AutoRig: new tasks accepted again (paused since {since})."
        else:
            return
        import threading

        threading.Thread(target=_dev_alert_text, args=(text,), daemon=True).start()
    except Exception as exc:  # an alert never breaks the request path
        print(f"[Request Disk] pause alert bookkeeping failed: {exc}")


async def ensure_request_disk_headroom(db: AsyncSession, *, context: str) -> Dict[str, Any]:
    """
    Request-path disk guard. It may remove regenerable bundle ZIPs, stale terminal
    upload originals, and orphan cache files, but it never deletes task DB rows.
    """
    cache_block = artifact_creation_block_reason()
    if cache_block:
        await asyncio.to_thread(run_artifact_cache_retention)
        cache_block = artifact_creation_block_reason()
    if cache_block:
        # The storage numbers are for the log; the visitor gets a sentence in their language
        # (Localization V3: a Persian customer once saw this raw string in an alert).
        print(f"[Request Disk] new work paused before {context}: {cache_block}")
        _new_work_pause_event(True, f"artifact cache: {cache_block}")
        from user_language import user_error_detail

        raise HTTPException(
            status_code=503,
            detail=user_error_detail("storage_paused", retry_after_seconds=600),
            headers={"Retry-After": "600"},
        )
    try:
        await enforce_task_cache_max_size(db)
        result = await cleanup_disk_space(
            min_free_gb=NEW_TASK_MIN_FREE_GB,
            db=db,
            delete_task_rows=False,
        )
    except HTTPException:
        raise
    except Exception as exc:
        print(f"[Request Disk] Cleanup failed before {context}: {exc}")
        result = {}

    free_gb = shutil.disk_usage("/").free / (1024**3)
    if free_gb < NEW_TASK_MIN_FREE_GB:
        print(
            f"[Request Disk] new work paused before {context}: {free_gb:.2f}GB free, "
            f"target is {NEW_TASK_MIN_FREE_GB:.2f}GB"
        )
        _new_work_pause_event(True, f"free {free_gb:.1f} GB < {NEW_TASK_MIN_FREE_GB:.0f} GB")
        from user_language import user_error_detail

        raise HTTPException(
            status_code=503,
            detail=user_error_detail("storage_paused", retry_after_seconds=600),
            headers={"Retry-After": "600"},
        )
    _new_work_pause_event(False)
    return result


def _parse_uuid_dirname(name: str) -> Optional[uuid.UUID]:
    try:
        return uuid.UUID(name)
    except ValueError:
        return None


async def get_effective_task_cache_max_gb(db: AsyncSession) -> float:
    row = await get_or_create_admin_overlay_counters(db)
    v = getattr(row, "task_cache_max_gb", None)
    if v is None or (isinstance(v, (int, float)) and float(v) <= 0):
        return float(TASK_CACHE_MAX_GB)
    return float(v)


async def _task_cache_eviction_candidates(
    db: AsyncSession,
) -> List[Tuple[float, str]]:
    """
    Directories under TASK_CACHE_DIR that may be removed for cache cap enforcement.
    Skips created/processing. Oldest-first sort key (unix timestamp).
    """
    if not TASK_CACHE_DIR.exists():
        return []
    subs = [p for p in TASK_CACHE_DIR.iterdir() if p.is_dir()]
    uuid_names: List[str] = []
    for p in subs:
        u = _parse_uuid_dirname(p.name)
        if u is not None:
            uuid_names.append(p.name)
    task_map: Dict[str, Task] = {}
    if uuid_names:
        res = await db.execute(select(Task).where(Task.id.in_(uuid_names)))
        for t in res.scalars().all():
            task_map[t.id] = t

    out: List[Tuple[float, str]] = []
    for p in subs:
        if _task_cache_dir_is_preserved(p):
            continue
        u = _parse_uuid_dirname(p.name)
        if u is None:
            try:
                out.append((p.stat().st_mtime, p.name))
            except OSError:
                pass
            continue
        tid = p.name
        task = task_map.get(tid)
        if task is None:
            try:
                out.append((p.stat().st_mtime, p.name))
            except OSError:
                pass
            continue
        if task.status in ("created", "processing"):
            continue
        tdt = task.updated_at or task.created_at
        if tdt is None:
            try:
                out.append((p.stat().st_mtime, p.name))
            except OSError:
                pass
        else:
            ca = tdt
            if ca.tzinfo is not None:
                ca = ca.astimezone(timezone.utc).replace(tzinfo=None)
            out.append((ca.timestamp(), p.name))
    out.sort(key=lambda x: x[0])
    return out


TASK_CACHE_PRESERVE_MARKER = ".preserve-download-cache"

# Probing the worker costs a round trip per task, so a pressure run may not
# spend an unbounded amount of time deciding what it is allowed to delete.
TASK_CACHE_PRESSURE_MAX_PROBES = int(
    os.getenv("TASK_CACHE_PRESSURE_MAX_PROBES", "40")
)


async def _task_cache_dir_is_last_copy(db: AsyncSession, task_id: str) -> bool:
    """True when the worker no longer serves this task's files.

    Workers drop their output directory as soon as they need the space, so a
    cached download is regularly the only copy that still exists. Deleting it
    under disk pressure is what turns a finished task into a permanent 404,
    and that is the one failure the user has no way to work around.
    """
    try:
        task = await get_task_by_id(db, task_id)
    except Exception:
        return True
    if task is None:
        return False
    urls = _task_primary_download_urls(task)
    if not urls:
        return False
    try:
        async with worker_http_client(timeout=8.0, follow_redirects=True) as client:
            return not await _probe_http_asset_reachable(client, urls[0])
    except Exception:
        # Undecidable. A file kept by mistake costs disk space; a file deleted
        # by mistake costs the user the model they came for.
        return True


def _task_cache_dir_is_preserved(path: Path) -> bool:
    """Keep manually recovered, non-regenerable downloads out of pressure eviction."""
    return path.is_dir() and (path / TASK_CACHE_PRESERVE_MARKER).is_file()


async def enforce_task_cache_max_size(db: AsyncSession) -> Dict[str, Any]:
    """
    Before a new task: if static/tasks total exceeds the configured cap, remove whole
    task directories oldest-first. Never deletes cache for tasks in created/processing.
    If still over cap after dirs, strips regenerable bundle zips (same as headroom pass).
    """
    max_gb = await get_effective_task_cache_max_gb(db)
    if max_gb <= 0:
        return {"skipped": True, "reason": "cap_disabled"}
    cap_bytes = int(max_gb * 1024 * 1024 * 1024)
    total = _dir_size_bytes(TASK_CACHE_DIR)
    summary: Dict[str, Any] = {
        "cap_gb": round(max_gb, 4),
        "initial_bytes": total,
        "dirs_removed": 0,
        "bytes_freed_dirs": 0,
        "zips_deleted": 0,
        "zip_freed_bytes": 0,
        "final_bytes": total,
    }
    if total <= cap_bytes:
        return summary

    safety = 0
    while _dir_size_bytes(TASK_CACHE_DIR) > cap_bytes:
        safety += 1
        if safety > 50000:
            print("[TaskCacheCap] Safety stop: too many iterations")
            break
        candidates = await _task_cache_eviction_candidates(db)
        if not candidates:
            break
        _ts, dirname = candidates[0]
        target = TASK_CACHE_DIR / dirname
        if not target.is_dir():
            continue
        try:
            before = _dir_size_bytes(target)
            shutil.rmtree(target)
            summary["dirs_removed"] += 1
            summary["bytes_freed_dirs"] += before
            print(
                f"[TaskCacheCap] Removed {dirname} (~{before / (1024**2):.1f} MB), "
                f"task_cache now ~{_dir_size_bytes(TASK_CACHE_DIR) / (1024**3):.2f} GB (cap {max_gb} GB)"
            )
        except OSError as e:
            print(f"[TaskCacheCap] Failed to remove {target}: {e}")
            break

    total = _dir_size_bytes(TASK_CACHE_DIR)
    summary["final_bytes"] = total
    if total > cap_bytes:
        zd, zb = purge_task_cache_bundle_zips()
        summary["zips_deleted"] = zd
        summary["zip_freed_bytes"] = zb
        summary["final_bytes"] = _dir_size_bytes(TASK_CACHE_DIR)
    return summary


async def evict_task_cache_until_free_space(
    db: AsyncSession,
    *,
    min_free_gb: float,
    record_items: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """
    Pressure-only task cache eviction.

    This removes oldest static/tasks/<task_id> directories until root free space
    reaches min_free_gb. It does not delete task DB rows and skips active tasks.
    """
    target_bytes = int(float(min_free_gb) * 1024 * 1024 * 1024)
    free_bytes = shutil.disk_usage("/").free
    summary: Dict[str, Any] = {
        "target_free_gb": float(min_free_gb),
        "initial_free_gb": free_bytes / (1024**3),
        "initial_task_cache_gb": _dir_size_bytes(TASK_CACHE_DIR) / (1024**3),
        "dirs_removed": 0,
        "bytes_freed": 0,
        "final_free_gb": free_bytes / (1024**3),
        "final_task_cache_gb": _dir_size_bytes(TASK_CACHE_DIR) / (1024**3),
    }
    if free_bytes >= target_bytes:
        return summary

    safety = 0
    probes = 0
    kept_last_copy: set = set()
    while shutil.disk_usage("/").free < target_bytes:
        safety += 1
        if safety > 50000:
            print("[TaskCachePressure] Safety stop: too many iterations")
            break

        candidates = [
            item
            for item in await _task_cache_eviction_candidates(db)
            if item[1] not in kept_last_copy
        ]
        if not candidates:
            break

        _ts, dirname = candidates[0]
        target = TASK_CACHE_DIR / dirname
        if not target.is_dir():
            kept_last_copy.add(dirname)
            continue

        if probes >= TASK_CACHE_PRESSURE_MAX_PROBES:
            print(
                "[TaskCachePressure] Probe budget reached; stopping rather than "
                "deleting downloads that may be the last copy"
            )
            break
        probes += 1
        if await _task_cache_dir_is_last_copy(db, dirname):
            kept_last_copy.add(dirname)
            print(
                f"[TaskCachePressure] Kept {dirname}: the worker no longer serves "
                "these files, so this cache is the last copy"
            )
            continue

        try:
            before = _dir_size_bytes(target)
            shutil.rmtree(target)
            summary["dirs_removed"] += 1
            summary["bytes_freed"] += before
            if record_items is not None:
                record_items.append(
                    {
                        "path": dirname,
                        "type": "task_cache_pressure",
                        "size_mb": before / (1024**2),
                    }
                )
            print(
                f"[TaskCachePressure] Removed {dirname} (~{before / (1024**2):.1f} MB), "
                f"free now {shutil.disk_usage('/').free / (1024**3):.2f} GB "
                f"(target {min_free_gb} GB)"
            )
        except OSError as e:
            print(f"[TaskCachePressure] Failed to remove {target}: {e}")
            break

    final_free = shutil.disk_usage("/").free
    summary["final_free_gb"] = final_free / (1024**3)
    summary["final_task_cache_gb"] = _dir_size_bytes(TASK_CACHE_DIR) / (1024**3)
    summary["kept_last_copy"] = len(kept_last_copy)
    if summary["dirs_removed"] > 0:
        print(
            f"[TaskCachePressure] Complete: removed {summary['dirs_removed']} dir(s), "
            f"freed {summary['bytes_freed'] / (1024**3):.2f} GB, "
            f"free now {summary['final_free_gb']:.2f} GB"
        )
    if kept_last_copy and final_free < target_bytes:
        # Saying nothing here would read as "pressure handled" when in fact the
        # disk is still full and every remaining candidate is irreplaceable.
        print(
            f"[TaskCachePressure] Still under target with nothing safe to delete: "
            f"{len(kept_last_copy)} cached task(s) are the only surviving copy"
        )
    return summary


async def purge_tasks_without_poster_and_video(db: AsyncSession) -> dict:
    """
    Delete terminal tasks (done/error) with no poster-like URL in ready_urls/output_urls.
    Covers: no video + no poster; and video_ready=true in DB but thumb paths missing (broken gallery).

    Keeps task when a poster path exists but video_ready is false (may still have file downloads).
    """
    result = await db.execute(select(Task).where(Task.status.in_(["done", "error"])))
    rows = list(result.scalars().all())
    deleted = 0
    for task in rows:
        if _task_has_poster(task):
            continue
        _delete_task_artifacts(task)
        try:
            await _delete_task_record_and_related(db, task.id)
            deleted += 1
        except Exception as e:
            await db.rollback()
            print(f"[Purge no-assets tasks] Failed {task.id}: {e}")
    return {"deleted": deleted, "scanned": len(rows)}


async def _probe_http_asset_reachable(client, url: str) -> bool:
    """True if worker still serves this URL (HEAD or tiny ranged GET)."""
    if not url or not str(url).strip():
        return False
    url = str(url).strip()
    try:
        r = await client.head(url, timeout=15.0, follow_redirects=True)
        if r.status_code == 200:
            return True
        if r.status_code in (404, 410):
            return False
    except Exception:
        pass
    try:
        r = await client.get(
            url,
            timeout=15.0,
            follow_redirects=True,
            headers={"Range": "bytes=0-0"},
        )
        return r.status_code in (200, 206)
    except Exception:
        return False


async def purge_gallery_upstream_dead_tasks(
    db: AsyncSession, batch: Optional[int] = None, offset: int = 0
) -> dict:
    """
    Remove done+video_ready tasks that still match gallery SQL but poster or video 404 on worker.
    Workers delete files over time; DB strings become stale — this aligns DB with reality.

    Use ``offset`` to skip a block of rows that already passed HEAD checks (no deletes in prior batch).
    """
    import httpx

    limit = batch if batch is not None else GALLERY_UPSTREAM_PURGE_BATCH
    result = await db.execute(
        select(Task)
        .where(
            Task.status == "done",
            Task.video_ready.is_(True),
            _gallery_task_has_poster_sql(),
        )
        .order_by(Task.created_at.asc())
        .offset(max(0, offset))
        .limit(limit)
    )
    rows = list(result.scalars().all())
    if not rows:
        return {"deleted": 0, "scanned": 0, "upstream": True, "offset": offset}

    deleted = 0
    async with worker_http_client() as client:
        for task in rows:
            poster_url = resolve_poster_url_for_task(task)
            if not poster_url:
                _delete_task_artifacts(task)
                try:
                    await _delete_task_record_and_related(db, task.id)
                    deleted += 1
                except Exception as e:
                    await db.rollback()
                    print(f"[Gallery upstream purge] Failed {task.id} (no poster url): {e}")
                continue
            if not await _probe_http_asset_reachable(client, poster_url):
                _delete_task_artifacts(task)
                try:
                    await _delete_task_record_and_related(db, task.id)
                    deleted += 1
                except Exception as e:
                    await db.rollback()
                    print(f"[Gallery upstream purge] Failed {task.id} (dead poster): {e}")
                continue
            video_url = await _resolve_task_video_source_url(task)
            if video_url and not await _probe_http_asset_reachable(client, video_url):
                _delete_task_artifacts(task)
                try:
                    await _delete_task_record_and_related(db, task.id)
                    deleted += 1
                except Exception as e:
                    await db.rollback()
                    print(f"[Gallery upstream purge] Failed {task.id} (dead video): {e}")
    return {
        "deleted": deleted,
        "scanned": len(rows),
        "upstream": True,
        "offset": offset,
    }


async def _get_cached_glb(
    task_id: str,
    url: str,
    cache_name: str,
    *,
    profile: str = "original",
    timeout_seconds: float = 120.0,
    failure_backoff_seconds: float = 0.0,
    validator: Optional[Callable[[Path], bool]] = None,
) -> Optional[Response]:
    """
    Get GLB file from local cache, or download and cache it.
    Returns an nginx internal-redirect response for a cached file, or None if
    the download failed.
    Validates GLB integrity before caching and when serving.
    """
    cache_path = GLB_CACHE_DIR / f"{task_id}_{cache_name}.glb"
    validate_file = validator or _validate_glb_file

    durable_glb = lookup_cached_artifact(task_id, source_url=url)
    if durable_glb:
        return _x_accel_artifact_response(
            durable_glb,
            filename=f"{task_id}_{cache_name}.glb",
            media_type="model/gltf-binary",
            as_attachment=False,
        )
    
    # Check if already cached
    if cache_path.exists():
        # Validate cached file is not corrupted
        try:
            if not validate_file(cache_path):
                print(f"[GLB Cache] Cached file corrupted, deleting: {cache_path.name}")
                cache_path.unlink()
            else:
                return _x_accel_glb_cache_response(
                    cache_path,
                    filename=f"{task_id}_{cache_name}.glb",
                    headers=_glb_viewer_headers(profile),
                )
        except Exception as e:
            print(f"[GLB Cache] Error validating cached file: {e}")
            try:
                cache_path.unlink()
            except:
                pass
    
    # Download and cache. Optimized preview URLs use a short timeout and a
    # process-local negative backoff so a bad optional artifact cannot delay
    # the valid legacy fallback on every viewer request.
    backoff_key = (cache_name, str(url or "").strip())
    backoff_until = _GLB_FETCH_BACKOFF_UNTIL.get(backoff_key, 0.0)
    if backoff_until > time.monotonic():
        return None
    if backoff_until:
        _GLB_FETCH_BACKOFF_UNTIL.pop(backoff_key, None)
    temp_path = cache_path.with_suffix(".tmp")
    try:
        # httpx timeouts are per network operation and reset after each chunk.
        # Bound the complete optional-artifact transfer so a slow trickle cannot
        # block the valid original GLB fallback indefinitely.
        async with asyncio.timeout(timeout_seconds):
            async with worker_http_client() as client:
                async with client.stream(
                    "GET",
                    url,
                    timeout=timeout_seconds,
                    follow_redirects=True,
                ) as response:
                    if response.status_code != 200:
                        _record_glb_fetch_backoff(backoff_key, failure_backoff_seconds)
                        return None
                    size_bytes = await _stream_httpx_response_to_file(response, temp_path)

                if not validate_file(temp_path):
                    print(f"[GLB Cache] Downloaded file is invalid/incomplete for {task_id}_{cache_name}")
                    try:
                        temp_path.unlink()
                    except OSError:
                        pass
                    _record_glb_fetch_backoff(backoff_key, failure_backoff_seconds)
                    return None

                temp_path.replace(cache_path)
                _GLB_FETCH_BACKOFF_UNTIL.pop(backoff_key, None)
                print(f"[GLB Cache] Cached valid GLB: {cache_path.name} ({size_bytes} bytes)")

                return _x_accel_glb_cache_response(
                    cache_path,
                    filename=f"{task_id}_{cache_name}.glb",
                    headers=_glb_viewer_headers(profile),
                )
    except Exception as e:
        _record_glb_fetch_backoff(backoff_key, failure_backoff_seconds)
        try:
            temp_path.unlink(missing_ok=True)
        except Exception:
            pass
        print(f"[GLB Cache] Failed to cache {cache_name} for {task_id}: {e}")
        return None


@app.get("/api/task/{task_id}/model.glb")
async def api_proxy_model_glb(
    task_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Proxy the main model GLB file from worker"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    if not task.guid or not task.worker_api:
        raise HTTPException(status_code=404, detail="Model not available yet")
    
    from workers import get_worker_base_url
    worker_base = get_worker_base_url(task.worker_api)
    model_url = f"{worker_base}/converter/glb/{task.guid}/{task.guid}.glb"

    durable_model = (
        lookup_cached_artifact(task_id, source_url=model_url)
        or lookup_cached_artifact(task_id, basename=f"{task.guid}.glb")
    )
    if durable_model:
        return _x_accel_artifact_response(
            durable_model,
            filename=f"{task_id}_model.glb",
            media_type="model/gltf-binary",
            as_attachment=False,
        )
    
    return await _proxy_model_file(model_url, f"{task_id}_model.glb")


async def _resolve_task_matrix_animation_artifact(
    task: Task,
    db: AsyncSession,
    *,
    rig_type: Optional[str],
    orientation: str,
):
    if not _is_animal_task(task):
        raise HTTPException(status_code=404, detail="Animal animation manifest is available for animal tasks only")
    selected_rig = str(rig_type or _task_animal_type_from_settings(task) or "").strip().lower()
    selected_orientation = str(orientation or "front").strip().lower()
    try:
        assignment = await activation_for_task(
            db,
            rig_type=selected_rig,
            task_created_at=task.created_at,
        )
    except AnimationLibraryError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
    if not assignment:
        raise HTTPException(status_code=404, detail="No animation library was assigned when this task was created")

    matrix = await _fetch_animal_variant_matrix(task, {})
    row = matrix.get(f"{selected_rig}:{selected_orientation}")
    try:
        artifact = parse_matrix_animation_artifact(
            row,
            rig_type=selected_rig,
            orientation=selected_orientation,
            expected_revision=assignment[1].revision,
        )
    except AnimationLibraryError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
    return artifact, assignment[1]


def _animation_artifact_etag(sha256_hex: str) -> str:
    return f'"sha256:{sha256_hex}"'


def _request_etag_matches(request: Request, etag: str) -> bool:
    values = [value.strip() for value in str(request.headers.get("if-none-match") or "").split(",")]
    return "*" in values or etag in values


def _file_sha256_hex(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _strict_animation_headers(artifact) -> Dict[str, str]:
    return {
        "Cache-Control": "public, max-age=0, must-revalidate",
        "Access-Control-Allow-Origin": "*",
        "Content-Encoding": "identity",
        "ETag": _animation_artifact_etag(artifact.animation_glb_sha256),
        "X-Animation-Library-Revision": artifact.library_revision,
        "X-Animation-Artifact-SHA256": artifact.animation_glb_sha256,
        "X-Animation-Clip-Count": str(artifact.animation_clip_count),
        "X-AutoRig-Viewer-Profile": "runtime",
    }


MAX_STRICT_ANIMATION_GLB_BYTES = 512 * 1024 * 1024


async def _fetch_strict_animation_manifest(artifact, version) -> Tuple[dict, str]:
    try:
        async with worker_http_client(timeout=8.0, follow_redirects=True) as client:
            upstream = await client.get(artifact.animation_manifest_url)
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Animation manifest source unavailable: {exc}") from exc
    if upstream.status_code == 404:
        raise HTTPException(status_code=404, detail="Animation manifest is absent from the selected variant")
    if upstream.status_code != 200:
        raise HTTPException(status_code=502, detail=f"Animation manifest source returned HTTP {upstream.status_code}")
    if len(upstream.content) > 2 * 1024 * 1024:
        raise HTTPException(status_code=502, detail="Animation manifest is too large")
    try:
        payload = upstream.json()
        payload = validate_animation_manifest(
            payload,
            expected_revision=artifact.library_revision,
            expected_rig_type=artifact.rig_type,
            expected_orientation=artifact.orientation,
            expected_artifact_sha256=artifact.animation_glb_sha256,
            expected_template_skeleton_sha256=version.template_skeleton_sha256,
        )
    except AnimationLibraryError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail="Animation manifest is not valid JSON") from exc
    digest = calculate_animation_manifest_sha256(payload)
    if artifact.animation_manifest_sha256 and digest != artifact.animation_manifest_sha256:
        raise HTTPException(status_code=502, detail="Animation manifest SHA-256 does not match variant matrix")
    return payload, digest


async def _strict_animation_glb_response(task_id: str, artifact, manifest: dict, request: Request):
    revision_key = re.sub(r"[^a-zA-Z0-9_.-]+", "_", artifact.library_revision).strip("_")
    cache_path = GLB_CACHE_DIR / (
        f"{task_id}_animations_{artifact.rig_type}_{artifact.orientation}_"
        f"{revision_key}_{artifact.animation_glb_sha256[:16]}.glb"
    )
    headers = _strict_animation_headers(artifact)
    etag = headers["ETag"]

    if cache_path.exists():
        valid = False
        try:
            valid = _validate_glb_file(cache_path) and _file_sha256_hex(cache_path) == artifact.animation_glb_sha256
            if valid:
                validate_glb_animation_contract(cache_path, manifest)
        except (OSError, AnimationLibraryError):
            valid = False
        if valid:
            if _request_etag_matches(request, etag):
                return Response(status_code=304, headers=headers)
            return FileResponse(
                path=str(cache_path),
                media_type="model/gltf-binary",
                filename=f"{task_id}_{artifact.rig_type}_{artifact.orientation}_animations.glb",
                headers=headers,
            )
        try:
            cache_path.unlink()
        except OSError:
            pass

    temp_path = cache_path.with_name(f"{cache_path.name}.{uuid.uuid4().hex}.tmp")
    try:
        async with worker_http_client(follow_redirects=True) as client:
            async with client.stream(
                "GET",
                artifact.animation_glb_url,
                timeout=30.0,
                headers={"Accept-Encoding": "identity"},
            ) as upstream:
                if upstream.status_code == 404:
                    raise HTTPException(status_code=404, detail="Animations GLB is absent from the selected manifest")
                if upstream.status_code != 200:
                    raise HTTPException(status_code=502, detail=f"Animation source returned HTTP {upstream.status_code}")
                content_length = upstream.headers.get("content-length")
                if content_length:
                    try:
                        if int(content_length) > MAX_STRICT_ANIMATION_GLB_BYTES:
                            raise HTTPException(status_code=502, detail="Animation source GLB is too large")
                    except ValueError:
                        pass
                downloaded_bytes = await _stream_httpx_response_to_file(
                    upstream,
                    temp_path,
                    max_bytes=MAX_STRICT_ANIMATION_GLB_BYTES,
                )
                if downloaded_bytes > MAX_STRICT_ANIMATION_GLB_BYTES:
                    raise HTTPException(status_code=502, detail="Animation source GLB is too large")
        if not _validate_glb_file(temp_path):
            raise HTTPException(status_code=502, detail="Animation source returned an invalid GLB")
        if _file_sha256_hex(temp_path) != artifact.animation_glb_sha256:
            raise HTTPException(status_code=502, detail="Animation source SHA-256 does not match variant matrix")
        try:
            validate_glb_animation_contract(temp_path, manifest)
        except AnimationLibraryError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        temp_path.replace(cache_path)
    except HTTPException:
        temp_path.unlink(missing_ok=True)
        raise
    except Exception as exc:
        temp_path.unlink(missing_ok=True)
        raise HTTPException(status_code=502, detail=f"Animation source unavailable: {exc}") from exc

    if _request_etag_matches(request, etag):
        return Response(status_code=304, headers=headers)
    return FileResponse(
        path=str(cache_path),
        media_type="model/gltf-binary",
        filename=f"{task_id}_{artifact.rig_type}_{artifact.orientation}_animations.glb",
        headers=headers,
    )


@app.get("/api/task/{task_id}/animation-manifest")
async def api_task_animation_manifest(
    task_id: str,
    request: Request,
    rig_type: Optional[str] = None,
    orientation: str = "front",
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    artifact, version = await _resolve_task_matrix_animation_artifact(
        task,
        db,
        rig_type=rig_type,
        orientation=orientation,
    )
    payload, digest = await _fetch_strict_animation_manifest(artifact, version)
    etag = _animation_artifact_etag(digest)
    headers = {
        "Cache-Control": "public, max-age=0, must-revalidate",
        "Access-Control-Allow-Origin": "*",
        "ETag": etag,
        "X-Animation-Library-Revision": artifact.library_revision,
        "X-Animation-Manifest-SHA256": digest,
        "X-Animation-Clip-Count": str(artifact.animation_clip_count),
    }
    if _request_etag_matches(request, etag):
        return Response(status_code=304, headers=headers)
    return JSONResponse(content=payload, headers=headers)


@app.get("/api/task/{task_id}/animations.glb")
async def api_proxy_animations_glb(
    task_id: str,
    request: Request,
    rig_type: Optional[str] = None,
    orientation: str = "front",
    db: AsyncSession = Depends(get_db)
):
    """Get a revisioned manifest artifact, with an exact legacy fallback."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # A task-level optimized artifact represents the default task variant.
    # Explicit matrix selections retain their revisioned library semantics.
    default_variant = rig_type is None and str(orientation or "front").lower() == "front"
    if default_variant:
        optimized_cache_path = GLB_CACHE_DIR / f"{task_id}_animations_viewer.glb"
        if optimized_cache_path.exists() and _validate_viewer_animation_glb_file(optimized_cache_path):
            return _x_accel_glb_cache_response(
                optimized_cache_path,
                filename=f"{task_id}_animations.glb",
                headers=_glb_viewer_headers("optimized"),
            )
        if optimized_cache_path.exists():
            try:
                optimized_cache_path.unlink()
            except OSError:
                pass
        optimized_url = str(getattr(task, "viewer_animations_glb_url", None) or "").strip()
        if optimized_url:
            result = await _get_cached_glb(
                task_id,
                optimized_url,
                "animations_viewer",
                profile="optimized",
                timeout_seconds=6.0,
                failure_backoff_seconds=30.0,
                validator=_validate_viewer_animation_glb_file,
            )
            if result:
                return result

    if not task.guid:
        raise HTTPException(status_code=404, detail="Model not available yet")
    
    if _is_animal_task(task):
        selected_rig = str(rig_type or _task_animal_type_from_settings(task) or "").strip().lower()
        try:
            assignment = await activation_for_task(db, rig_type=selected_rig, task_created_at=task.created_at)
        except AnimationLibraryError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc
        if assignment:
            artifact, version = await _resolve_task_matrix_animation_artifact(
                task,
                db,
                rig_type=selected_rig,
                orientation=orientation,
            )
            manifest, _manifest_digest = await _fetch_strict_animation_manifest(artifact, version)
            return await _strict_animation_glb_response(task.id, artifact, manifest, request)
        # Pre-library animal tasks remain readable, but only through their
        # exact ready URL; they are never silently assigned a later revision.
        if rig_type is not None or str(orientation or "front").lower() != "front":
            raise HTTPException(status_code=404, detail="Legacy task has no revisioned animation variant")

    # Legacy cache for pre-library animal tasks and humanoid/T-pose tasks.
    cache_path = GLB_CACHE_DIR / f"{task_id}_animations.glb"
    if cache_path.exists() and _validate_viewer_animation_glb_file(cache_path):
        return _x_accel_glb_cache_response(
            cache_path,
            filename=f"{task_id}_animations.glb",
            headers=_glb_viewer_headers("runtime"),
        )
    if cache_path.exists():
        try:
            cache_path.unlink()
        except OSError:
            pass
    
    # Try to find animations GLB in ready_urls (must end with .glb, not .blend).
    animations_url = _find_file_in_ready_urls(task.ready_urls or [], "_all_animations", ".glb")
    declared_url = canonical_worker_artifact_url(animations_url) if animations_url else None
    if declared_url:
        result = await _get_cached_glb(
            task_id,
            declared_url,
            "animations",
            profile="runtime",
            validator=_validate_viewer_animation_glb_file,
        )
        if result:
            return result

    # Older workers generated the exact GLB but intentionally omitted it from
    # the public download inventory. Read it only from the persisted trusted
    # worker assignment and keep it behind this viewer endpoint/cache.
    direct_url = _derive_legacy_animations_glb_url(task)
    if direct_url and direct_url != declared_url:
        result = await _get_cached_glb(
            task_id,
            direct_url,
            "animations",
            profile="runtime",
            failure_backoff_seconds=30.0,
            validator=_validate_viewer_animation_glb_file,
        )
        if result:
            return result

    raise HTTPException(status_code=404, detail="Animations GLB is not available for this task")


@app.head("/api/task/{task_id}/animations.fbx")
async def api_head_animations_fbx(
    task_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Check whether the package-level FBX animation file is available."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    animations_url, filename = _resolve_all_animations_fbx_url(task)
    if not animations_url or not filename:
        raise HTTPException(status_code=404, detail="Animations FBX not available yet")
    if not await _worker_file_available(animations_url):
        raise HTTPException(status_code=404, detail="Animations FBX not available yet")

    return Response(
        status_code=200,
        headers={
            "Content-Disposition": f'inline; filename="{filename}"',
            "Cache-Control": "public, max-age=86400",
            "Access-Control-Allow-Origin": "*",
            "X-Content-Type-Options": "nosniff",
        },
    )


@app.get("/api/task/{task_id}/animations.fbx")
async def api_proxy_animations_fbx(
    task_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    """Proxy animations FBX file from worker (searches ready_urls)"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    animations_url, filename = _resolve_all_animations_fbx_url(task)
    if not animations_url or not filename:
        raise HTTPException(status_code=404, detail="Animations FBX not available yet")
    cache_path = GLB_CACHE_DIR / f"{task_id}_{Path(filename).name}"
    range_header = str(request.headers.get("range") or "").strip()
    response_headers = {
        "Content-Disposition": f'inline; filename="{Path(filename).name}"',
        "Cache-Control": "public, max-age=86400",
        "Access-Control-Allow-Origin": "*",
        "X-Content-Type-Options": "nosniff",
        "Content-Encoding": "identity",
        "Accept-Ranges": "bytes",
    }
    if range_header:
        if cache_path.exists() and cache_path.stat().st_size > 0:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", range_header, re.IGNORECASE)
            if not match:
                raise HTTPException(status_code=416, detail="Invalid Range")
            file_size = cache_path.stat().st_size
            start = int(match.group(1))
            end = int(match.group(2)) if match.group(2) else file_size - 1
            if start >= file_size or end < start:
                raise HTTPException(status_code=416, detail="Range not satisfiable")
            end = min(end, file_size - 1)
            with cache_path.open("rb") as source:
                source.seek(start)
                content = source.read(end - start + 1)
            return Response(
                content=content,
                status_code=206,
                media_type="application/octet-stream",
                headers={
                    **response_headers,
                    "Content-Range": f"bytes {start}-{end}/{file_size}",
                    "Content-Length": str(len(content)),
                },
            )

        async with worker_http_client(follow_redirects=True) as client:
            upstream = await client.get(
                animations_url,
                headers={"Range": range_header, "Accept-Encoding": "identity"},
                timeout=30.0,
            )
        if upstream.status_code != 206:
            raise HTTPException(
                status_code=502,
                detail=f"Animations FBX source did not honor Range (HTTP {upstream.status_code})",
            )
        passthrough_headers = dict(response_headers)
        for header_name in ("content-range", "content-length", "etag", "last-modified"):
            header_value = upstream.headers.get(header_name)
            if header_value:
                passthrough_headers[header_name.title()] = header_value
        return Response(
            content=upstream.content,
            status_code=206,
            media_type="application/octet-stream",
            headers=passthrough_headers,
        )

    if cache_path.exists() and cache_path.stat().st_size > 0:
        return FileResponse(
            path=str(cache_path),
            media_type="application/octet-stream",
            filename=Path(filename).name,
            headers=response_headers,
        )

    async def _cache_in_background() -> None:
        try:
            await _cache_worker_file_by_ranges(animations_url, cache_path)
        except Exception as error:
            print(
                f"[Animations FBX] Background cache skipped for {task_id}: "
                f"{type(error).__name__}: {error}"
            )

    asyncio.create_task(_cache_in_background())
    return await _proxy_model_file(animations_url, Path(filename).name, as_attachment=False)


@app.get("/api/task/{task_id}/prepared.glb")
async def api_proxy_prepared_glb(
    task_id: str,
    db: AsyncSession = Depends(get_db)
):
    """Get prepared GLB file with server-side caching for fast loading"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    from workers import get_worker_base_url
    
    # Optimized preview cache/URL always wins over the full prepared download.
    optimized_cache_path = GLB_CACHE_DIR / f"{task_id}_prepared_viewer.glb"
    if optimized_cache_path.exists() and _validate_glb_file(optimized_cache_path):
        return _x_accel_glb_cache_response(
            optimized_cache_path,
            filename=f"{task_id}_prepared.glb",
            headers=_glb_viewer_headers("optimized"),
        )
    optimized_url = str(getattr(task, "viewer_prepared_glb_url", None) or "").strip()
    if optimized_url:
        result = await _get_cached_glb(
            task_id,
            optimized_url,
            "prepared_viewer",
            profile="optimized",
            timeout_seconds=6.0,
            failure_backoff_seconds=30.0,
        )
        if result:
            return result

    # Check cache first (fastest path)
    cache_path = GLB_CACHE_DIR / f"{task_id}_prepared.glb"
    if cache_path.exists() and _validate_glb_file(cache_path):
        return _x_accel_glb_cache_response(
            cache_path,
            filename=f"{task_id}_prepared.glb",
            headers=_glb_viewer_headers("original"),
        )
    
    # 1. Try to find _model_prepared.glb in ready_urls (best option for preview)
    prepared_url = _find_file_in_ready_urls(task.ready_urls or [], "_model_prepared.glb")
    if prepared_url:
        result = await _get_cached_glb(
            task_id,
            prepared_url,
            "prepared",
            profile="original",
        )
        if result:
            return result
    
    # 2. Fallback: try direct URL to _model_prepared.glb on worker
    if task.guid and task.worker_api:
        worker_base = get_worker_base_url(task.worker_api)
        direct_prepared_url = f"{worker_base}/converter/glb/{task.guid}/{task.guid}_model_prepared.glb"
        result = await _get_cached_glb(
            task_id,
            direct_prepared_url,
            "prepared",
            profile="original",
        )
        if result:
            return result
    
    # 3. For FBX tasks, use fbx_glb_output_url
    if task.fbx_glb_output_url and task.fbx_glb_ready:
        result = await _get_cached_glb(
            task_id,
            task.fbx_glb_output_url,
            "prepared",
            profile="original",
        )
        if result:
            return result
    
    # 4. Prepared model not available yet - return 404
    # NOTE: Don't fall back to original model ({guid}.glb) as it's not "prepared" 
    # and would cause viewer to set preparedLoaded=true, skipping the actual prepared version
    raise HTTPException(status_code=404, detail="Prepared model not available yet")


async def _blueprint_file_response(
    task_id: str,
    suffix: str,
    public_filename: str,
    media_type: str,
    db: AsyncSession,
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    if str(task.input_type or "").strip().lower() != "animal":
        raise HTTPException(status_code=404, detail="Blueprint files are available for animal rig tasks only")

    cached = _find_cached_blueprint_file(task_id, task.guid, suffix)
    if cached:
        cache_control = "no-store" if suffix == BLUEPRINT_SKELETON_SUFFIX else "public, max-age=86400"
        return FileResponse(
            path=str(cached),
            media_type=media_type,
            filename=public_filename,
            headers={
                "Cache-Control": cache_control,
                "Access-Control-Allow-Origin": "*",
                "Content-Encoding": "identity",
            },
        )

    source_url = await _resolve_task_worker_file_url(task, suffix)
    if not source_url:
        raise HTTPException(status_code=404, detail="Blueprint file not available yet")
    durable_blueprint = lookup_cached_artifact(task_id, source_url=source_url)
    if durable_blueprint:
        return _x_accel_artifact_response(
            durable_blueprint,
            filename=public_filename,
            media_type=media_type,
            as_attachment=False,
        )
    response = await _proxy_model_file(source_url, public_filename, as_attachment=False)
    if suffix == BLUEPRINT_SKELETON_SUFFIX:
        response.headers["Cache-Control"] = "no-store"
    return response


@app.head("/api/task/{task_id}/blueprint/skeleton.json")
@app.get("/api/task/{task_id}/blueprint/skeleton.json")
async def api_proxy_blueprint_skeleton(
    task_id: str,
    db: AsyncSession = Depends(get_db),
):
    return await _blueprint_file_response(
        task_id,
        BLUEPRINT_SKELETON_SUFFIX,
        "skeleton.json",
        "application/json",
        db,
    )


@app.head("/api/task/{task_id}/blueprint/rig-preview.mp4")
@app.get("/api/task/{task_id}/blueprint/rig-preview.mp4")
async def api_proxy_blueprint_rig_preview(
    task_id: str,
    db: AsyncSession = Depends(get_db),
):
    return await _blueprint_file_response(
        task_id,
        BLUEPRINT_RIG_PREVIEW_SUFFIX,
        "rig_preview.mp4",
        "video/mp4",
        db,
    )


@app.head("/api/task/{task_id}/blueprint/model.glb")
@app.get("/api/task/{task_id}/blueprint/model.glb")
async def api_proxy_blueprint_model_glb(
    task_id: str,
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    if not _is_animal_task(task):
        raise HTTPException(status_code=404, detail="Blueprint model is available for animal rig tasks only")

    cache_path = GLB_CACHE_DIR / f"{task_id}_blueprint.glb"
    if cache_path.exists() and _validate_glb_file(cache_path):
        return FileResponse(
            path=str(cache_path),
            media_type="model/gltf-binary",
            filename=f"{task_id}_blueprint.glb",
            headers=dict(_GLB_FILE_HTTP_HEADERS),
        )

    source_url = await _resolve_task_blueprint_model_url(task)
    if not source_url:
        raise HTTPException(status_code=404, detail="Blueprint model not available yet")
    result = await _get_cached_glb(task_id, source_url, "blueprint")
    if result:
        return result
    raise HTTPException(status_code=404, detail="Blueprint model not available yet")


# Gallery · V3 (2026-10-11): one V3 capture per public task, made by autorig-gallery-poster
# (deploy/gallery-poster/gallery_poster.py). /thumb/<task> serves it first, so the homepage gallery, /gallery, the
# author pages, the chat cards and og:image all show the same viewer-style picture; a task without one keeps its
# old poster. The URL of a capture carries ?v=<mtime> so a new capture is never hidden by a browser cache.
V3_POSTER_DIR = Path(os.getenv("AUTORIG_V3_POSTER_DIR", "/srv/autorig/data/static/posters-v3"))
_V3_POSTER_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def v3_poster_path(task_id: str) -> Optional[Path]:
    if not _V3_POSTER_ID.match(str(task_id or "")):
        return None
    path = V3_POSTER_DIR / f"{task_id}.jpg"
    try:
        return path if path.stat().st_size > 8000 else None
    except OSError:
        return None


SMALL_POSTER_DIR = Path(os.getenv("AUTORIG_SMALL_POSTER_DIR", "/srv/autorig/data/static/posters-s"))


def thumb_url_for(task_id: str) -> str:
    # Gallery perf (2026-10-15): cards get the small static WebP poster (nginx /pw/, immutable, ?v=<mtime>)
    # made by autorig-gallery-small-poster; /thumb stays the full-size picture (og:image, task page).
    if _V3_POSTER_ID.match(str(task_id or "")):
        try:
            small = SMALL_POSTER_DIR / f"{task_id}.webp"
            st = small.stat()
            if st.st_size > 500:
                return f"/pw/{task_id}.webp?v={int(st.st_mtime):x}"
        except OSError:
            pass
    path = v3_poster_path(task_id)
    if path is None:
        return f"/thumb/{task_id}"
    try:
        return f"/thumb/{task_id}?v={int(path.stat().st_mtime):x}"
    except OSError:
        return f"/thumb/{task_id}"


@app.head("/thumb/{task_id}")
@app.get("/thumb/{task_id}")
@app.head("/api/thumb/{task_id}")
@app.get("/api/thumb/{task_id}")
async def api_proxy_thumb(
    task_id: str,
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    """Proxy video poster/thumbnail image from worker"""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    v3_poster = v3_poster_path(task_id)
    # Private models (2026-10-17): PrivacyMiddleware has already refused everyone but the owner and admins, so the
    # owner's My models card gets the poster of a private task too (served no-store by the middleware).
    if v3_poster is not None and getattr(task, "content_rating", None) != "adult":
        return FileResponse(
            v3_poster,
            media_type="image/jpeg",
            headers={"Cache-Control": "public, max-age=604800, immutable" if request.query_params.get("v")
                     else "public, max-age=300, must-revalidate",
                     "Access-Control-Allow-Origin": "*"},
        )

    poster_url = resolve_poster_url_for_task(task)
    if not poster_url:
        raise HTTPException(status_code=404, detail="Thumbnail not available")

    durable_poster = lookup_cached_artifact(task_id, source_url=poster_url)
    if durable_poster:
        suffix = Path(urlsplit(poster_url).path).suffix.lower()
        media_type = "image/png" if suffix == ".png" else "image/webp" if suffix == ".webp" else "image/jpeg"
        return _x_accel_artifact_response(
            durable_poster,
            filename=Path(urlsplit(poster_url).path).name or f"{task_id}_poster.jpg",
            media_type=media_type,
            as_attachment=False,
        )
    
    # Download and return the image (not streaming - more compatible with HTTP/2)
    try:
        async with worker_http_client() as client:
            response = await client.get(poster_url, timeout=30.0, follow_redirects=True)
            if response.status_code != 200:
                raise HTTPException(status_code=404, detail="Thumbnail not available")
            
            return Response(
                content=response.content,
                media_type="image/jpeg",
                headers={
                    "Cache-Control": "public, max-age=0, must-revalidate",
                    "Access-Control-Allow-Origin": "*"
                }
            )
    except httpx.TimeoutException as error:
        raise HTTPException(status_code=504, detail="Thumbnail upstream timed out") from error
    except httpx.RequestError as error:
        raise HTTPException(status_code=502, detail=f"Thumbnail upstream request failed: {error}") from error


# =============================================================================
# Free3D Model Search Proxy
# =============================================================================

FREE3D_BASE_URL = "https://free3d.online"


def _normalize_free3d_item(item: dict) -> Optional[dict]:
    """Normalize Free3D API item into stable frontend shape."""
    if not isinstance(item, dict):
        return None

    guid = (item.get("guid") or "").strip()
    if not guid:
        return None

    title = (item.get("title") or item.get("name") or "Untitled").strip() or "Untitled"
    model_page_url = item.get("modelPageUrl") or f"/models/{guid}"

    preview_small = item.get("previewSmallUrl")
    preview_medium = item.get("previewMediumUrl")
    if not preview_small and preview_medium:
        preview_small = preview_medium
    if not preview_medium and preview_small:
        preview_medium = preview_small

    def _to_abs(url: Optional[str]) -> Optional[str]:
        if not url:
            return None
        if url.startswith("http://") or url.startswith("https://"):
            return url
        return f"{FREE3D_BASE_URL}{url}"

    viewer_asset_base = f"{FREE3D_BASE_URL}/viewer-asset/{guid}"
    return {
        "guid": guid,
        "title": title,
        "type": item.get("type"),
        "typeLabel": item.get("typeLabel"),
        "category": item.get("category"),
        "modelPageUrl": _to_abs(model_page_url),
        "previewSmallUrl": preview_small,
        "previewMediumUrl": preview_medium,
        "previewSmallAbsUrl": _to_abs(preview_small),
        "previewMediumAbsUrl": _to_abs(preview_medium),
        # Stable public asset URLs (no auth required)
        "glb_url": f"{viewer_asset_base}/glb100k",
        "glb1k_url": f"{viewer_asset_base}/glb1k",
        "glb10k_url": f"{viewer_asset_base}/glb10k",
        "glb100k_url": f"{viewer_asset_base}/glb100k",
        "glb_base_url": f"{viewer_asset_base}/glb",
        "animations_url": f"{viewer_asset_base}/animations100k",
    }

@app.get("/api/free3d/search")
async def api_free3d_search(
    q: str = "",
    query: str = "",
    topK: int = 20,
    offset: int = 0,
    sort: str = "relevance",
    type: Optional[int] = None,
    category: Optional[str] = None,
    categories: Optional[str] = None,
    mode: str = "semantic",
):
    """Proxy search requests to Free3D API with normalized fail-safe response."""
    search_query = q or query
    safe_topk = max(1, min(topK, 100))
    safe_offset = max(0, offset)
    normalized_mode = (mode or "semantic").strip().lower()
    use_browse = normalized_mode == "browse" or not search_query

    params: Dict[str, Any] = {
        "topK": safe_topk,
        "offset": safe_offset,
        "sort": sort or ("popular" if use_browse else "relevance"),
    }
    if not use_browse and search_query:
        params["q"] = search_query
    if type is not None:
        params["type"] = type
    # Free3D semantic endpoint can return empty results when legacy clients
    # pass category filters (e.g. category=characters). Keep category filters
    # only for browse mode and ignore them for semantic search.
    if use_browse and category:
        params["category"] = category
    if use_browse and categories:
        params["categories"] = categories

    endpoint = "/api-embeddings/browse" if use_browse else "/api-embeddings/"

    last_error: Optional[str] = None
    for attempt in range(3):
        timeout = 8.0 if attempt == 0 else 12.0
        try:
            async with worker_http_client(timeout=timeout) as client:
                resp = await client.get(f"{FREE3D_BASE_URL}{endpoint}", params=params)
                resp.raise_for_status()
                payload = resp.json()

            raw_results = []
            if isinstance(payload, dict):
                raw_results = payload.get("results") or payload.get("items") or []
            normalized_results = []
            for item in raw_results:
                normalized = _normalize_free3d_item(item)
                if normalized:
                    normalized_results.append(normalized)

            return {
                "ok": True,
                "degraded": False,
                "source": "browse" if use_browse else "semantic",
                "query": search_query,
                "total": payload.get("total", len(normalized_results)) if isinstance(payload, dict) else len(normalized_results),
                "hasMore": bool(payload.get("hasMore")) if isinstance(payload, dict) else False,
                "offset": safe_offset,
                "results": normalized_results,
            }
        except Exception as e:
            last_error = str(e)
            if attempt < 2:
                await asyncio.sleep(0.3 * (attempt + 1))
                continue

            print(f"[Free3D] Search error ({endpoint}): {e}")
            return {
                "ok": False,
                "degraded": True,
                "source": "browse" if use_browse else "semantic",
                "query": search_query,
                "total": 0,
                "hasMore": False,
                "offset": safe_offset,
                "results": [],
                "error": last_error or "free3d_upstream_unavailable",
            }

    try:
        # Defensive fallback; loop above should always return.
        return {
            "ok": False,
            "degraded": True,
            "source": "browse" if use_browse else "semantic",
            "query": search_query,
            "total": 0,
            "hasMore": False,
            "offset": safe_offset,
            "results": [],
            "error": last_error or "free3d_unknown_error",
        }
    except Exception:
        return {"ok": False, "degraded": True, "results": []}


@app.get("/api/free3d/image/{guid}/{filename}")
async def api_free3d_image(guid: str, filename: str):
    """Proxy image files from free3d.online"""
    url = f"{FREE3D_BASE_URL}/data/{guid}/{filename}"
    
    try:
        async with worker_http_client(timeout=30.0) as client:
            resp = await client.get(url)
            resp.raise_for_status()
            
            content_type = resp.headers.get("content-type", "image/jpeg")
            return Response(
                content=resp.content,
                media_type=content_type,
                headers={
                    "Cache-Control": "public, max-age=86400",
                    "Access-Control-Allow-Origin": "*"
                }
            )
    except Exception as e:
        print(f"[Free3D] Image proxy error: {e}")
        raise HTTPException(status_code=404, detail="Image not found")


@app.get("/api/free3d/glb/{guid}/{filename}")
async def api_free3d_glb(guid: str, filename: str):
    """Proxy GLB model files from free3d.online"""
    url = f"{FREE3D_BASE_URL}/data/{guid}/{filename}"
    
    async def stream_file():
        async with worker_http_client(timeout=120.0) as client:
            async with client.stream("GET", url) as resp:
                if resp.status_code != 200:
                    return
                async for chunk in resp.aiter_bytes(chunk_size=65536):
                    yield chunk
    
    return StreamingResponse(
        stream_file(),
        media_type="model/gltf-binary",
        headers={
            "Content-Disposition": f'attachment; filename="{filename}"',
            "Cache-Control": "public, max-age=86400",
            "Access-Control-Allow-Origin": "*",
            "Content-Encoding": "identity",
        }
    )


# =============================================================================
# Telegram Web App
# =============================================================================
def validate_telegram_init_data(init_data: str) -> Optional[dict]:
    """Validate Telegram Web App init data and return user info if valid"""
    if not TELEGRAM_BOT_TOKEN:
        return None
    
    from urllib.parse import parse_qs, unquote
    import json
    
    try:
        # Parse init_data
        parsed = dict(parse_qs(init_data, keep_blank_values=True))
        parsed = {k: v[0] if len(v) == 1 else v for k, v in parsed.items()}
        
        # Get hash from data
        received_hash = parsed.pop('hash', None)
        if not received_hash:
            return None
        
        # Create data check string (sorted alphabetically)
        data_check_string = '\n'.join(
            f"{k}={v}" for k, v in sorted(parsed.items())
        )
        
        # Create secret key
        secret_key = hmac.new(
            b"WebAppData",
            TELEGRAM_BOT_TOKEN.encode(),
            hashlib.sha256
        ).digest()
        
        # Calculate hash
        calculated_hash = hmac.new(
            secret_key,
            data_check_string.encode(),
            hashlib.sha256
        ).hexdigest()
        
        # Validate
        if calculated_hash != received_hash:
            return None
        
        # Parse user data
        user_data = parsed.get('user')
        if user_data:
            return json.loads(unquote(user_data))
        
        return parsed
    except Exception as e:
        print(f"[Telegram] Validation error: {e}")
        return None


@app.post("/api/notify/credits-click")
async def notify_credits_click(
    request: Request,
    user: Optional[User] = Depends(get_current_user),
):
    """Notify Telegram about a purchase button click."""
    try:
        body = await request.json()
        package = str(body.get('package') or 'unknown')[:120]
        price = str(body.get('price') or 'unknown')[:80]
        product_kind = str(body.get('product_kind') or 'credits')[:40]
        permalink = str(body.get('permalink') or '')[:120]
        source = str(body.get('source') or '')[:80]
        page_url = str(body.get('page_url') or '')[:500]
        
        user_email = user.email if user else None
        anon_id = None if user_email else _effective_anon_id(request)
        
        # Fire-and-forget notification
        from telegram_bot import broadcast_credits_purchase_click
        asyncio.create_task(broadcast_credits_purchase_click(
            package=package,
            price=price,
            user_email=user_email,
            anon_id=anon_id,
            product_kind=product_kind,
            permalink=permalink,
            source=source,
            page_url=page_url,
        ))
        
        return {"ok": True}
    except Exception as e:
        print(f"[Notify] Credits click error: {e}")
        return {"ok": False, "error": str(e)}


@app.post("/api/telegram/auth")
async def telegram_auth(
    request: Request,
    db: AsyncSession = Depends(get_db)
):
    """Authenticate user via Telegram Web App"""
    try:
        body = await request.json()
        init_data = body.get('initData', '')
        
        user_data = validate_telegram_init_data(init_data)
        if not user_data:
            return JSONResponse(
                status_code=401,
                content={"error": "Invalid Telegram data"}
            )
        
        telegram_id = user_data.get('id')
        first_name = user_data.get('first_name', '')
        last_name = user_data.get('last_name', '')
        username = user_data.get('username', '')
        
        return {
            "success": True,
            "telegram_id": telegram_id,
            "first_name": first_name,
            "last_name": last_name,
            "username": username,
            "full_name": f"{first_name} {last_name}".strip()
        }
    except Exception as e:
        return JSONResponse(
            status_code=400,
            content={"error": str(e)}
        )


@app.get("/api/telegram/config")
async def telegram_config():
    """Get Telegram bot configuration for frontend"""
    return {
        "bot_username": TELEGRAM_BOT_USERNAME,
        "webapp_url": APP_URL
    }


# =============================================================================
VIEWER_BACKDROP_SUFFIXES = frozenset({".jpg", ".jpeg"})
VIEWER_THEME_JSON_VERSION = 1
VIEWER_THEME_ROOT_DIR = Path(__file__).resolve().parent.parent / "static" / "env" / "backdrops"
VIEWER_THEME_SOURCE_DIR = VIEWER_THEME_ROOT_DIR / "source"
VIEWER_THEME_VIEWER_DIR = VIEWER_THEME_ROOT_DIR / "viewer"
VIEWER_THEME_THUMB_DIR = VIEWER_THEME_ROOT_DIR / "thumbs"
VIEWER_THEME_ASSET_VERSION = "20260516-16x9"





def _slugify_viewer_theme(value: str) -> str:

    s = re.sub(r"[^a-zA-Z0-9]+", "_", str(value or "").strip().lower())

    s = re.sub(r"_+", "_", s).strip("_")

    return s or "viewer_theme"





def _viewer_theme_json_path_for_image(image_path: Path) -> Path:
    return VIEWER_THEME_ROOT_DIR / f"{_slugify_viewer_theme(image_path.stem)}.json"

def _load_viewer_theme_json(image_path: Path) -> Dict[str, Any]:
    theme_id = _slugify_viewer_theme(image_path.stem)
    json_path = _viewer_theme_json_path_for_image(image_path)
    if not json_path.is_file():
        raise RuntimeError(f"Viewer theme JSON missing for {theme_id}: {json_path}")
    data = _read_json_file(str(json_path))
    if not isinstance(data, dict):
        raise RuntimeError(f"Viewer theme JSON is invalid for {theme_id}: {json_path}")
    try:
        validate_viewer_theme_lighting(data)
    except ValueError as exc:
        raise RuntimeError(f"Viewer theme lighting is invalid for {theme_id}: {exc}") from exc
    theme_id = _slugify_viewer_theme(str(data.get("theme_id") or theme_id))
    viewer_path = VIEWER_THEME_VIEWER_DIR / f"{theme_id}.jpg"
    thumb_path = VIEWER_THEME_THUMB_DIR / f"{theme_id}.jpg"
    if not viewer_path.is_file():
        raise RuntimeError(f"Viewer theme derivative missing for {theme_id}: {viewer_path}")
    if not thumb_path.is_file():
        raise RuntimeError(f"Viewer theme thumbnail missing for {theme_id}: {thumb_path}")
    merged = dict(data)
    merged["theme_id"] = theme_id
    merged["id"] = theme_id
    merged["image_filename"] = image_path.name
    merged["source_src"] = f"/static/env/backdrops/source/{quote(image_path.name)}"
    merged["src"] = f"/static/env/backdrops/viewer/{quote(theme_id)}.jpg?v={VIEWER_THEME_ASSET_VERSION}"
    merged["thumb_src"] = f"/static/env/backdrops/thumbs/{quote(theme_id)}.jpg?v={VIEWER_THEME_ASSET_VERSION}"
    return merged

def _viewer_theme_source_images() -> List[Path]:
    if not VIEWER_THEME_SOURCE_DIR.is_dir():
        raise RuntimeError(f"Viewer theme source directory missing: {VIEWER_THEME_SOURCE_DIR}")
    return sorted(
        [p for p in VIEWER_THEME_SOURCE_DIR.iterdir() if p.is_file() and p.suffix.lower() in VIEWER_BACKDROP_SUFFIXES],
        key=lambda p: p.name.lower(),
    )


def _ensure_viewer_theme_json_files() -> None:
    missing = []
    for p in _viewer_theme_source_images():
        if not _viewer_theme_json_path_for_image(p).is_file():
            missing.append(_slugify_viewer_theme(p.stem))
    if missing:
        raise RuntimeError(f"Viewer theme JSON missing for: {', '.join(missing)}")

async def _sync_viewer_backdrop_themes_async() -> None:
    await asyncio.to_thread(_ensure_viewer_theme_json_files)

def _list_viewer_theme_items() -> List[Dict[str, Any]]:
    """Theme manifest for the 3D viewer: optimized viewer JPG plus tiny JPG strip thumbnail."""
    _ensure_viewer_theme_json_files()
    files = _viewer_theme_source_images()
    seen = set()
    out: List[Dict[str, Any]] = []
    for p in files:
        item = _load_viewer_theme_json(p)
        tid = _slugify_viewer_theme(str(item.get("theme_id") or p.stem))
        if tid in seen:
            continue
        seen.add(tid)
        item["id"] = tid
        item["theme_id"] = tid
        out.append(item)
    return out

@app.get("/api/viewer-themes")

async def api_viewer_themes():

    """Auto-discovered 3D viewer themes (image + companion JSON settings, name order)."""

    return _list_viewer_theme_items()





@app.get("/api/viewer-backdrops")

async def api_viewer_backdrops():

    """Backward-compatible alias for theme-aware viewer backgrounds."""

    return _list_viewer_theme_items()





@app.put("/api/admin/viewer-themes/{theme_id}")

async def api_admin_save_viewer_theme(

    theme_id: str,

    request: Request,

    admin: User = Depends(require_admin),

):

    body = await request.body()

    try:

        payload = json.loads(body.decode("utf-8"))

    except Exception:

        raise HTTPException(status_code=400, detail="Invalid JSON")

    if not isinstance(payload, dict):

        raise HTTPException(status_code=400, detail="Expected JSON object")

    themes = _list_viewer_theme_items()

    theme = next((x for x in themes if str(x.get("theme_id")) == str(theme_id)), None)

    if not theme:

        raise HTTPException(status_code=404, detail="Theme not found")

    image_filename = str(theme.get("image_filename") or "")

    image_path = VIEWER_THEME_SOURCE_DIR / image_filename

    if not image_path.is_file():

        raise HTTPException(status_code=404, detail="Theme image not found")

    existing = _load_viewer_theme_json(image_path)

    allowed = {

        "theme_name",

        "theme_short_description",

        "semantic_tags",

        "camera_transform",

        "plane_color",

        "shadow_settings",

        "environment_settings",

        "sun_settings",

    }

    clean = {k: payload[k] for k in allowed if k in payload}

    clean["schema_version"] = VIEWER_THEME_JSON_VERSION

    clean["theme_id"] = str(theme_id)

    clean["image_filename"] = image_filename

    clean["admin_edited_bool"] = True

    merged = {**existing, **clean}

    try:
        validate_viewer_theme_lighting(merged)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    _atomic_write_json_file(str(_viewer_theme_json_path_for_image(image_path)), merged)

    return {"ok": True, "theme": _load_viewer_theme_json(image_path)}





def _viewer_theme_score_text(theme: Dict[str, Any], text: str) -> float:

    hay = f" {text.lower()} "

    score = 0.0

    tid = str(theme.get("theme_id") or theme.get("id") or "").lower()

    alias_tags: Dict[str, List[str]] = {

        "dog_park_yard": ["cat", "cats", "kitten", "kitty", "feline", "dog", "puppy", "pet", "pets"],

        "ranch_farmyard": ["horse", "cow", "bull", "pony", "deer", "goat", "sheep", "pig", "piglet", "hog", "boar", "swine"],

        "alien_planet": ["astronaut", "space", "alien", "planet", "ufo"],

        "sci_fi_hangar": ["robot", "mech", "android", "cyborg", "spaceship", "vehicle"],

        "jungle_temple_ruins": ["dinosaur", "dinosaurs", "dino", "reptile", "prehistoric", "lizard", "turtle"],

        "studio_white_softbox": ["product", "toy", "neutral", "studio"],

    }

    for alias in alias_tags.get(tid, []):

        if f" {alias} " in hay:

            score += 3.0

    for tag in theme.get("semantic_tags") or []:

        tag_s = str(tag).strip().lower()

        if not tag_s:

            continue

        if tag_s in hay:

            score += 2.5

        for part in re.split(r"[^a-z0-9]+", tag_s):

            if len(part) >= 4 and f" {part} " in hay:

                score += 1.0

    name = str(theme.get("theme_name") or "").lower()

    if name and any(part and part in hay for part in re.split(r"[^a-z0-9]+", name) if len(part) >= 4):

        score += 0.75

    return score





def _viewer_theme_text_has_any(text: str, terms: List[str]) -> bool:

    tokens = set(re.findall(r"[a-z0-9]+", str(text or "").lower()))

    return any(str(term or "").lower() in tokens for term in terms)





def _viewer_theme_rule_based_selection(

    themes: List[Dict[str, Any]],

    text: str,

    *,

    provider_string: str,

) -> Optional[Dict[str, Any]]:

    rules = [

        (

            ["pig", "piglet", "hog", "boar", "swine", "cow", "bull", "horse", "pony", "goat", "sheep"],

            "ranch_farmyard",

            "farm/livestock animal keyword match",

        ),

        (

            ["dinosaur", "dinosaurs", "dino", "prehistoric", "reptile"],

            "jungle_temple_ruins",

            "dinosaur/reptile keyword match",

        ),

        (

            ["dragon", "wyvern"],

            "crystal_cavern",

            "dragon/fantasy creature keyword match",

        ),

    ]

    for terms, theme_id, reason in rules:

        if not _viewer_theme_text_has_any(text, terms):

            continue

        if not any(str(t.get("theme_id")) == theme_id for t in themes):

            continue

        return {

            "theme_id": theme_id,

            "confidence_float": 0.95,

            "reason_string": reason,

            "provider_string": provider_string,

        }

    return None





def _select_viewer_theme_from_metadata(

    *,

    input_url: Optional[str],

    input_type: Optional[str],

    rig_v2_detection_meta: Optional[Dict[str, Any]],

) -> Optional[Dict[str, Any]]:

    try:

        themes = _list_viewer_theme_items()

    except Exception as e:

        print(f"[ViewerThemes] metadata select failed to list themes: {e}")

        return None

    if not themes:

        return None

    pieces: List[str] = [str(input_type or "")]

    if input_url:

        try:

            pieces.append(Path(urlparse(input_url).path or "").name)

        except Exception:

            pieces.append(str(input_url))

    if isinstance(rig_v2_detection_meta, dict):

        pieces.extend(str(v) for v in rig_v2_detection_meta.values() if isinstance(v, (str, int, float)))

        first = rig_v2_detection_meta.get("first_result")

        if isinstance(first, dict):

            pieces.extend(str(v) for v in first.values() if isinstance(v, (str, int, float)))

    text = " ".join(pieces)

    rule_selected = _viewer_theme_rule_based_selection(themes, text, provider_string="heuristic:create-rule")

    if rule_selected:

        return rule_selected

    scored = sorted(((t, _viewer_theme_score_text(t, text)) for t in themes), key=lambda x: x[1], reverse=True)

    best, score = scored[0]

    if score <= 0:

        return None

    return {

        "theme_id": str(best.get("theme_id")),

        "confidence_float": min(1.0, max(0.2, score / 8.0)),

        "reason_string": "create metadata match",

        "provider_string": "heuristic:create",

    }





async def _viewer_theme_select_with_openai(image_data_url: str, themes: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:

    if not image_data_url:

        return None

    try:

        cfg = _rig_v2_load_vision_config()

    except Exception:

        return None

    api_key = str(cfg.get("open_AI_api_key") or cfg.get("open_ai_api_key") or "").strip()

    api_url = str(cfg.get("open_ai_api_url_string") or "https://api.openai.com/v1/chat/completions").strip()

    if not api_key or not api_url:

        return None

    compact = [

        {

            "theme_id": str(t.get("theme_id") or t.get("id") or ""),

            "theme_name": str(t.get("theme_name") or ""),

            "description": str(t.get("theme_short_description") or ""),

            "tags": t.get("semantic_tags") or [],

        }

        for t in themes

    ]

    prompt = (

        "Analyze the rendered 3D model image and choose the most semantically appropriate viewer theme for the model subject. "

        "Ignore the current background/backdrop in the screenshot; it may be a wrong temporary default. "

        "Return only JSON: {\"theme_id\":\"<one theme_id>\",\"confidence_float\":0.0,\"reason_string\":\"short\"}. "

        "Prefer exact concepts: cat/kitten/dog/pet -> pet park; astronaut/alien/planet -> space; robot/mech -> sci-fi hangar; horse/cow/deer -> ranch/stable; "

        "wild animal -> forest/savanna; fantasy creature -> crystal/ruins/jungle; neutral product -> studio.\n\n"

        f"Available themes JSON:\n{json.dumps(compact, ensure_ascii=False)}"

    )

    model = str(cfg.get("open_ai_vision_model_string") or "gpt-4o-mini").strip()

    payload: Dict[str, Any] = {

        "model": model,

        "response_format": {"type": "json_object"},

        "messages": [

            {

                "role": "user",

                "content": [

                    {"type": "text", "text": prompt},

                    {"type": "image_url", "image_url": {"url": image_data_url, "detail": "low"}},

                ],

            }

        ],

    }

    if model.startswith(("gpt-5", "o3", "o4")):

        payload["max_completion_tokens"] = 900

    else:

        payload["temperature"] = 0.0

        payload["max_tokens"] = 900

    try:

        async with worker_http_client(timeout=45.0, follow_redirects=True) as client:

            resp = await client.post(api_url, headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"}, json=payload)

        if resp.status_code != 200:

            print(f"[ViewerThemes] OpenAI auto-select HTTP {resp.status_code}: {resp.text[:240]}")

            return None

        data = resp.json()

        content = (data.get("choices", [{}])[0].get("message", {}) or {}).get("content", "")

        parsed = json.loads(str(content))

        if not isinstance(parsed, dict):

            return None

        tid = str(parsed.get("theme_id") or "").strip()

        if not tid:

            return None

        match = next((t for t in themes if str(t.get("theme_id")) == tid), None)

        if not match:

            return None

        return {

            "theme_id": tid,

            "confidence_float": max(0.0, min(1.0, float(parsed.get("confidence_float") or 0.5))),

            "reason_string": str(parsed.get("reason_string") or "vision selected theme")[:240],

            "provider_string": f"openai:{model}",

        }

    except Exception as e:

        print(f"[ViewerThemes] OpenAI auto-select failed: {e}")

        return None





@app.post("/api/task/{task_id}/viewer-theme/auto-select")

async def api_task_viewer_theme_auto_select(

    task_id: str,

    request: Request,

    response: Response,

    user: Optional[User] = Depends(get_current_user),

    db: AsyncSession = Depends(get_db),

):

    task = await get_task_by_id(db, task_id)

    if not task:

        raise HTTPException(status_code=404, detail="Task not found")

    try:

        body = await request.json()

        if not isinstance(body, dict):

            body = {}

    except Exception:

        body = {}

    themes = _list_viewer_theme_items()

    if not themes:

        return {"ok": False, "detail": "No viewer themes"}

    anon_session = None

    try:

        anon_session = await get_anon_session(request, response, db)

    except Exception:

        anon_session = None

    can_persist = _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session)

    image_data = str(body.get("image_data_url_string") or "").strip()

    hint_pieces: List[str] = [

        str(getattr(task, "input_type", "") or ""),

        str(getattr(task, "poster_llm_title", "") or ""),

        str(getattr(task, "poster_llm_description", "") or ""),

    ]

    input_url_text = str(getattr(task, "input_url", "") or "")

    if input_url_text:

        hint_pieces.append(input_url_text)

        try:

            hint_pieces.append(Path(urlparse(input_url_text).path or "").name)

        except Exception:

            pass

    try:

        kws = json.loads(getattr(task, "poster_llm_keywords", "") or "[]")

        if isinstance(kws, list):

            hint_pieces.extend(str(x) for x in kws)

    except Exception:

        pass

    try:

        settings = json.loads(task.viewer_settings or "{}")

        det = settings.get("rig_v2_animal_detection") if isinstance(settings, dict) else None

        if isinstance(det, dict):

            hint_pieces.extend(str(v) for v in det.values() if isinstance(v, (str, int, float)))

            for result in det.get("results") or []:

                if isinstance(result, dict):

                    hint_pieces.extend(str(v) for v in result.values() if isinstance(v, (str, int, float)))

    except Exception:

        pass

    hint_pieces.append(str(body.get("model_hint_string") or ""))

    hint_text = " ".join(hint_pieces)

    selected = _viewer_theme_rule_based_selection(themes, hint_text, provider_string="heuristic:auto-rule")

    if not selected and can_persist:

        selected = await _viewer_theme_select_with_openai(image_data, themes)

    provider = selected.get("provider_string") if selected else "heuristic"

    if not selected:

        scored = sorted(((t, _viewer_theme_score_text(t, hint_text)) for t in themes), key=lambda x: x[1], reverse=True)

        best, score = scored[0]

        if score <= 0:

            return {"ok": False, "detail": "No matching viewer theme"}

        selected = {

            "theme_id": str(best.get("theme_id")),

            "confidence_float": min(1.0, max(0.2, score / 8.0)),

            "reason_string": "keyword match",

            "provider_string": provider,

        }

    if can_persist:

        try:

            existing = json.loads(task.viewer_settings or "{}")

            if not isinstance(existing, dict):

                existing = {}

        except Exception:

            existing = {}

        existing["viewer_theme_selection"] = selected

        task.viewer_settings = json.dumps(existing, ensure_ascii=False)

        await db.commit()

    theme = next((t for t in themes if str(t.get("theme_id")) == selected["theme_id"]), None)

    return {"ok": True, "selection": selected, "theme": theme, "persisted": bool(can_persist)}


# Viewer Settings (per-task + global defaults)
# =============================================================================
@app.get("/api/viewer-default-settings")
async def api_get_viewer_default_settings():
    """Public: get global default viewer settings JSON."""
    data = _read_json_file(VIEWER_DEFAULT_SETTINGS_PATH)
    if not data:
        data = DEFAULT_VIEWER_SETTINGS
    def _no_admin_email(obj):
        # the admin's e-mail (`saved_by`, also nested) is not public (2026-10-11)
        if isinstance(obj, dict):
            return {k: _no_admin_email(v) for k, v in obj.items() if k != "saved_by"}
        if isinstance(obj, list):
            return [_no_admin_email(v) for v in obj]
        return obj

    return _no_admin_email(data)


@app.post("/api/admin/viewer-default-settings")
async def api_set_viewer_default_settings(
    request: Request,
    admin: User = Depends(require_admin),
):
    """Admin-only: overwrite global default viewer settings JSON file."""
    body = await request.body()
    settings = _validate_viewer_settings_payload(body)
    try:
        _atomic_write_json_file(VIEWER_DEFAULT_SETTINGS_PATH, settings)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to save default settings: {e}")
    return {"ok": True}


@app.post("/api/admin/viewer-default-camera")
async def api_set_viewer_default_camera(
    request: Request,
    admin: User = Depends(require_admin),
):
    """Admin-only: merge the live 3D viewer camera into global default settings."""
    body = await request.body()
    camera_settings = _validate_viewer_default_camera_payload(
        body,
        saved_by=str(getattr(admin, "email", "") or ""),
    )
    try:
        existing = _read_json_file(VIEWER_DEFAULT_SETTINGS_PATH)
        if not existing:
            existing = json.loads(json.dumps(DEFAULT_VIEWER_SETTINGS))
        existing["camera"] = camera_settings
        _atomic_write_json_file(VIEWER_DEFAULT_SETTINGS_PATH, existing)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to save default camera: {e}")
    return {"ok": True, "camera": camera_settings}


def _task_animation_correction_payload(
    state: Optional[TaskAnimationCorrection],
    *,
    can_edit: bool,
) -> Dict[str, Any]:
    published = load_animation_correction_json(getattr(state, "published_json", None))
    draft = load_animation_correction_json(getattr(state, "draft_json", None)) if can_edit else None
    active = draft if can_edit and draft is not None else published
    revision = int(getattr(state, "published_revision", 0) or 0)
    published_at = getattr(state, "published_at", None)
    return {
        "schemaVersion": 1,
        "canEdit": bool(can_edit),
        "draft": draft,
        "published": published,
        "active": active,
        "publishedRevision": revision,
        "publishedAt": published_at.isoformat() if published_at else None,
        "publishedSha256": animation_correction_sha256(published) if published else None,
        "export": {
            "status": str(getattr(state, "export_status", None) or "idle"),
            "error": getattr(state, "export_error", None),
            "sourceSha256": load_animation_correction_json(
                getattr(state, "source_sha256_json", None)
            ),
            "correctedGlbUrl": getattr(state, "corrected_glb_url", None),
            "correctedFbxZipUrl": getattr(state, "corrected_fbx_zip_url", None),
        },
    }


async def _read_animation_correction_request(request: Request) -> Dict[str, Any]:
    body = await request.body()
    if len(body) > ANIMATION_CORRECTION_MAX_PAYLOAD_BYTES:
        raise HTTPException(status_code=413, detail="Animation corrections payload too large")
    try:
        raw = json.loads(body.decode("utf-8"))
        return validate_animation_corrections(raw)
    except AnimationCorrectionValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=400, detail="Invalid animation corrections JSON") from exc


async def _task_animation_correction_state(
    db: AsyncSession,
    task_id: str,
) -> Optional[TaskAnimationCorrection]:
    return (
        await db.execute(
            select(TaskAnimationCorrection).where(TaskAnimationCorrection.task_id == task_id)
        )
    ).scalar_one_or_none()


@app.get("/api/task/{task_id}/animation-corrections")
async def api_get_task_animation_corrections(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Public published corrections; owner/admin additionally receives its draft."""
    _require_feature_enabled(BONE_CORRECTION_ENABLED, "Bone correction")
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    anon_session = None
    try:
        anon_session = await get_anon_session(request, response, db)
    except Exception:
        anon_session = None
    can_edit = _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session)
    state = await _task_animation_correction_state(db, task_id)
    response.headers["Cache-Control"] = "no-store"
    return _task_animation_correction_payload(state, can_edit=can_edit)


@app.put("/api/task/{task_id}/animation-corrections")
async def api_put_task_animation_corrections(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Owner/admin: replace the private draft without changing public preview."""
    _require_feature_enabled(BONE_CORRECTION_ENABLED, "Bone correction")
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    anon_session = None
    try:
        anon_session = await get_anon_session(request, response, db)
    except Exception:
        anon_session = None
    if not _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session):
        raise HTTPException(status_code=403, detail="Not authorized to edit animation corrections")

    corrections = await _read_animation_correction_request(request)
    state = await _task_animation_correction_state(db, task_id)
    if state is None:
        state = TaskAnimationCorrection(task_id=task_id)
        db.add(state)
    state.draft_json = canonical_animation_correction_json(corrections)
    await db.commit()
    await db.refresh(state)
    response.headers["Cache-Control"] = "no-store"
    return _task_animation_correction_payload(state, can_edit=True)


@app.post("/api/task/{task_id}/animation-corrections/publish")
async def api_publish_task_animation_corrections(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Owner/admin: atomically publish the draft and enqueue revisioned exports."""
    _require_feature_enabled(BONE_CORRECTION_ENABLED, "Bone correction")
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    anon_session = None
    try:
        anon_session = await get_anon_session(request, response, db)
    except Exception:
        anon_session = None
    if not _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session):
        raise HTTPException(status_code=403, detail="Not authorized to publish animation corrections")

    state = await _task_animation_correction_state(db, task_id)
    draft = load_animation_correction_json(getattr(state, "draft_json", None))
    if state is None or draft is None:
        raise HTTPException(status_code=409, detail="Save an animation correction draft before publishing")
    try:
        published = validate_animation_corrections(draft)
    except AnimationCorrectionValidationError as exc:
        raise HTTPException(status_code=409, detail=f"Saved draft is invalid: {exc}") from exc

    state.published_json = canonical_animation_correction_json(published)
    state.published_revision = int(state.published_revision or 0) + 1
    state.published_at = datetime.utcnow()
    state.export_status = "queued"
    state.export_error = None
    state.source_sha256_json = None
    state.corrected_glb_url = None
    state.corrected_fbx_zip_url = None
    revision = int(state.published_revision)
    await db.commit()
    await db.refresh(state)
    payload = _task_animation_correction_payload(state, can_edit=True)
    return JSONResponse(
        payload,
        headers={"Cache-Control": "no-store"},
        background=BackgroundTask(dispatch_animation_correction_export, task_id, revision),
    )


@app.post("/api/task/{task_id}/animation-corrections/export/retry")
async def api_retry_task_animation_correction_export(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    _require_feature_enabled(BONE_CORRECTION_ENABLED, "Bone correction")
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    anon_session = None
    try:
        anon_session = await get_anon_session(request, response, db)
    except Exception:
        anon_session = None
    if not _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session):
        raise HTTPException(status_code=403, detail="Not authorized to retry correction export")
    state = await _task_animation_correction_state(db, task_id)
    if not state or not state.published_json or int(state.published_revision or 0) <= 0:
        raise HTTPException(status_code=409, detail="No published correction revision")
    state.export_status = "queued"
    state.export_error = None
    revision = int(state.published_revision)
    await db.commit()
    payload = _task_animation_correction_payload(state, can_edit=True)
    return JSONResponse(
        payload,
        headers={"Cache-Control": "no-store"},
        background=BackgroundTask(dispatch_animation_correction_export, task_id, revision),
    )


@app.post("/api/internal/task/{task_id}/animation-corrections/export/{revision}")
async def api_apply_task_animation_correction_export_result(
    task_id: str,
    revision: int,
    request: Request,
):
    _require_feature_enabled(BONE_CORRECTION_ENABLED, "Bone correction")
    expected = ANIMATION_CORRECTION_EXPORT_TOKEN
    provided = request.headers.get("authorization", "")
    if not expected:
        raise HTTPException(status_code=503, detail="Animation correction export callback is not configured")
    if not provided.startswith("Bearer ") or not hmac.compare_digest(provided[7:], expected):
        raise HTTPException(status_code=401, detail="Invalid export callback token")
    body = await request.body()
    if len(body) > 64 * 1024:
        raise HTTPException(status_code=413, detail="Export result payload too large")
    try:
        payload = json.loads(body.decode("utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid export result JSON") from exc
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="Export result must be an object")
    status = str(payload.get("status") or "").strip().lower()
    if status not in {"queued", "processing", "ready", "failed"}:
        raise HTTPException(status_code=400, detail="Invalid export status")

    def _optional_http_url(value: Any, field: str) -> Optional[str]:
        raw = str(value or "").strip()
        if not raw:
            return None
        parsed = urlparse(raw)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise HTTPException(status_code=400, detail=f"{field} must be an absolute HTTP URL")
        return raw

    try:
        source_sha256 = normalize_animation_correction_source_sha256(
            payload.get("sourceSha256"),
            required=status == "ready",
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    applied = await apply_animation_correction_export_result(
        task_id=task_id,
        revision=revision,
        status=status,
        corrected_glb_url=_optional_http_url(payload.get("correctedGlbUrl"), "correctedGlbUrl"),
        corrected_fbx_zip_url=_optional_http_url(payload.get("correctedFbxZipUrl"), "correctedFbxZipUrl"),
        source_sha256=source_sha256,
        error=str(payload.get("error") or "").strip() or None,
    )
    if not applied:
        raise HTTPException(status_code=409, detail="Correction revision is no longer current")
    return {"ok": True, "taskId": task_id, "revision": revision, "status": status}


def _public_viewer_settings(obj):
    """Viewer settings as visitors may see them: the admin's e-mail (`saved_by`, also nested) is dropped (2026-10-11)."""
    if isinstance(obj, dict):
        return {k: _public_viewer_settings(v) for k, v in obj.items() if k != "saved_by"}
    if isinstance(obj, list):
        return [_public_viewer_settings(v) for v in obj]
    return obj


@app.get("/api/task/{task_id}/viewer-settings")
async def api_get_task_viewer_settings(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """
    Get viewer settings for a task.

    - If requester is owner/admin: return per-task settings if present, otherwise global defaults.
    - If requester is not owner/admin: return ONLY global defaults (do not leak per-task settings).
    """
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    anon_session = None
    try:
        anon_session = await get_anon_session(request, response, db)
    except Exception:
        anon_session = None

    is_owner_or_admin = _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session)
    if is_owner_or_admin and getattr(task, "viewer_settings", None):
        try:
            data = json.loads(task.viewer_settings)
            if isinstance(data, dict):
                global_camera = _read_global_viewer_camera_preset()
                if global_camera:
                    data = {**data, "camera": global_camera}
                return _public_viewer_settings(data)
        except Exception:
            # Corrupt JSON in DB: ignore and fallback to defaults.
            pass

    data = _read_json_file(VIEWER_DEFAULT_SETTINGS_PATH)
    if not data:
        data = DEFAULT_VIEWER_SETTINGS
    return _public_viewer_settings(data)


@app.post("/api/task/{task_id}/viewer-settings")
async def api_set_task_viewer_settings(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    """Owner/admin: save per-task viewer settings JSON."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    anon_session = None
    try:
        anon_session = await get_anon_session(request, response, db)
    except Exception:
        anon_session = None

    if not _is_task_owner_or_admin(task=task, user=user, anon_session=anon_session):
        raise HTTPException(status_code=403, detail="Not authorized to update viewer settings")

    body = await request.body()
    settings = _validate_viewer_settings_payload(body)
    try:
        existing = json.loads(task.viewer_settings or "{}")
        if not isinstance(existing, dict):
            existing = {}
    except Exception:
        existing = {}
    for key in ("rig_v2_animal_detection", "viewer_theme_selection"):
        if isinstance(existing.get(key), dict) and key not in settings:
            settings[key] = existing[key]
    task.viewer_settings = json.dumps(settings, ensure_ascii=False)
    await db.commit()
    return {"ok": True}


@app.get("/api/task/{task_id}/face-rig/analysis")
async def api_get_face_rig_analysis(
    task_id: str,
    db: AsyncSession = Depends(get_db),
):
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    analysis = _load_face_rig_analysis(task)
    return {
        "ready": bool(analysis),
        "analysis": analysis,
        "updated_at": task.face_rig_analysis_updated_at.isoformat() if getattr(task, "face_rig_analysis_updated_at", None) else None,
    }


@app.post("/api/task/{task_id}/face-rig/analyze-head")
async def api_proxy_face_rig_analyze_head(
    task_id: str,
    metadata: str = Form(...),
    force: str = Form("0"),
    front_rgb_pbr: UploadFile = File(...),
    front_depth: UploadFile = File(...),
    front_alpha: UploadFile = File(...),
    front_albedo: Optional[UploadFile] = File(None),
    front_normal: Optional[UploadFile] = File(None),
    left_3q_rgb_pbr: Optional[UploadFile] = File(None),
    right_3q_rgb_pbr: Optional[UploadFile] = File(None),
    db: AsyncSession = Depends(get_db),
):
    """Proxy face-rig head analysis requests to the external HTTPS worker."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    force_refresh = str(force).strip().lower() in {"1", "true", "yes", "on"}

    if not force_refresh:
        cached = _load_face_rig_analysis(task)
        if cached:
            return JSONResponse(content=cached, headers={"Cache-Control": "no-store", "X-Face-Rig-Cache": "hit"})

    uploads = {
        "front_rgb_pbr": front_rgb_pbr,
        "front_depth": front_depth,
        "front_alpha": front_alpha,
        "front_albedo": front_albedo,
        "front_normal": front_normal,
        "left_3q_rgb_pbr": left_3q_rgb_pbr,
        "right_3q_rgb_pbr": right_3q_rgb_pbr,
    }

    multipart_files = []
    lock = _get_face_rig_analysis_lock(task_id)
    async with lock:
        await db.refresh(task)
        if not force_refresh:
            cached = _load_face_rig_analysis(task)
            if cached:
                for upload in uploads.values():
                    if upload:
                        await upload.close()
                return JSONResponse(content=cached, headers={"Cache-Control": "no-store", "X-Face-Rig-Cache": "hit"})

        try:
            for field_name, upload in uploads.items():
                if not upload:
                    continue
                content = await upload.read()
                multipart_files.append((
                    field_name,
                    (
                        upload.filename or f"{field_name}.png",
                        content,
                        upload.content_type or "application/octet-stream",
                    ),
                ))

            timeout = httpx.Timeout(connect=20.0, read=240.0, write=240.0, pool=20.0)
            async with worker_http_client(timeout=timeout, follow_redirects=True) as client:
                upstream = await client.post(
                    FACE_RIG_ANALYZE_HEAD_PROXY_URL,
                    data={"metadata": metadata},
                    files=multipart_files,
                )
        except httpx.RequestError as error:
            raise HTTPException(status_code=502, detail=f"Face rig worker request failed: {error}") from error
        finally:
            for upload in uploads.values():
                if upload:
                    await upload.close()

        content_type = upstream.headers.get("content-type", "application/json")
        if upstream.status_code == 200 and "application/json" in content_type:
            try:
                cached_payload = upstream.json()
                task.face_rig_analysis = json.dumps(cached_payload, ensure_ascii=False)
                task.face_rig_analysis_updated_at = datetime.utcnow()
                await db.commit()
                return JSONResponse(
                    content=cached_payload,
                    headers={"Cache-Control": "no-store", "X-Face-Rig-Cache": "miss"},
                )
            except Exception as error:
                print(f"[FaceRig] Failed to cache analysis for task {task_id}: {error}")

        return Response(
            content=upstream.content,
            status_code=upstream.status_code,
            headers={
                "Content-Type": content_type,
                "Cache-Control": "no-store",
                "X-Face-Rig-Cache": "bypass" if force_refresh else "miss",
            },
        )


# =============================================================================
# Static Files & Pages
# =============================================================================
# Get the directory containing this file
import pathlib
BASE_DIR = pathlib.Path(__file__).parent.parent
STATIC_DIR = BASE_DIR / "static"
TASK_CACHE_DIR = STATIC_DIR / "tasks"  # Cached task files for download
GLB_CACHE_DIR = STATIC_DIR / "glb_cache"  # Cached GLB files for fast loading

# Ensure cache directories exist
TASK_CACHE_DIR.mkdir(parents=True, exist_ok=True)
GLB_CACHE_DIR.mkdir(parents=True, exist_ok=True)


def _artifact_cache_relative_path(task: Task, url: str, *, rel_path: Optional[str] = None) -> str:
    """Preserve worker-relative paths while keeping unrelated assets collision-free."""
    if rel_path:
        return f"files/model-files/{str(rel_path).replace(chr(92), '/').lstrip('/')}"
    parsed = urlsplit(str(url or ""))
    decoded_path = unquote(parsed.path or "")
    guid = str(task.guid or "").strip()
    marker = f"/{guid}/" if guid else ""
    if marker and marker in decoded_path:
        tail = decoded_path.split(marker, 1)[1].lstrip("/")
        return f"files/model-files/{tail}"
    basename = Path(decoded_path).name or "artifact.bin"
    digest = hashlib.sha256(str(url).encode("utf-8")).hexdigest()[:16]
    return f"files/extras/{digest}-{basename}"


def _artifact_cache_role(url: str, *, explicit: Optional[str] = None) -> str:
    if explicit:
        return explicit
    name = unquote(urlsplit(str(url or "")).path).lower()
    if name.endswith((".mp4", ".mov", ".m4v")):
        return "preview_video"
    if name.endswith((".jpg", ".jpeg", ".png", ".webp", ".gif")):
        return "poster" if "poster" in name or "icon" in name or "render_1" in name else "preview_image"
    if name.endswith(".fbx"):
        return "primary_fbx"
    if name.endswith(".glb"):
        return "viewer_glb" if "viewer" in name or "prepared" in name else "primary_glb"
    if name.endswith(".zip"):
        return "deliverable_zip"
    if name.endswith((".html", ".json", ".txt", ".log", ".mview")):
        return "diagnostic"
    return "artifact"


def _artifact_worker_assignment(task: Task, source_url: str) -> str:
    for value in (task.worker_api, task.progress_page):
        if value and artifact_worker_identity(str(value)):
            return str(value)
    # Generation-only tasks have no converter assignment; their model is
    # served by this same AutoRig origin. Exact-host pinning still blocks an
    # unexpected redirect to a third party.
    app_host = (urlsplit(APP_URL).hostname or "").lower()
    source_host = (urlsplit(str(source_url or "")).hostname or "").lower()
    if app_host and source_host == app_host:
        return APP_URL
    return str(task.worker_api or task.progress_page or source_url)


def _is_worker_ui_artifact(name: str) -> bool:
    lower = str(name or "").lower()
    if lower.endswith((".mp4", ".mov", ".jpg", ".jpeg", ".png", ".webp", ".gif", ".html", ".mview")):
        return True
    if lower.endswith(".json") and any(key in lower for key in ("skeleton", "manifest", "blueprint")):
        return True
    if lower.endswith(".glb") and any(key in lower for key in ("prepared", "viewer", "animation")):
        return True
    return False


async def _discover_task_artifact_sources(task: Task) -> List[ArtifactSource]:
    """Build the verified cache contract from task URLs and model-files."""
    candidates: List[ArtifactSource] = []

    bundle_url = resolve_worker_full_bundle_zip_url(task)
    if bundle_url:
        safe_guid = str(task.guid or task.id)
        candidates.append(
            ArtifactSource(
                url=bundle_url,
                relative_path=f"deliverables/{safe_guid}.zip",
                role="full_bundle",
                assigned_worker=_artifact_worker_assignment(task, bundle_url),
                required=True,
                long_lived=True,
            )
        )

    declared_urls = list(dict.fromkeys(
        [
            *(task.ready_urls or []),
            *(task.output_urls or []),
            str(task.viewer_prepared_glb_url or ""),
            str(task.viewer_animations_glb_url or ""),
            str(task.video_url or ""),
        ]
    ))
    poster_url = resolve_poster_url_for_task(task)
    if poster_url:
        declared_urls.append(poster_url)

    for url in declared_urls:
        value = str(url or "").strip()
        if not value:
            continue
        role = _artifact_cache_role(value)
        if value in (task.viewer_prepared_glb_url, task.viewer_animations_glb_url):
            role = "viewer_glb"
        if poster_url and value == poster_url:
            role = "poster"
        candidates.append(
            ArtifactSource(
                url=value,
                relative_path=_artifact_cache_relative_path(task, value),
                role=role,
                assigned_worker=_artifact_worker_assignment(task, value),
                required=True,
            )
        )

    ok, model_files, _raw, _error = await _fetch_worker_model_files(task)
    if ok:
        for item in model_files:
            if not _is_worker_ui_artifact(str(item.get("name") or "")):
                continue
            value = str(item.get("url") or "").strip()
            if not value:
                continue
            expected_size = item.get("size")
            try:
                expected_size = int(expected_size) if expected_size is not None else None
            except (TypeError, ValueError):
                expected_size = None
            candidates.append(
                ArtifactSource(
                    url=value,
                    relative_path=_artifact_cache_relative_path(
                        task,
                        value,
                        rel_path=str(item.get("rel_path") or ""),
                    ),
                    role=_artifact_cache_role(value),
                    assigned_worker=_artifact_worker_assignment(task, value),
                    expected_size=expected_size,
                    required=True,
                )
            )
    return candidates

STATIC_PAGE_CANONICAL_PATHS: Dict[str, str] = {
    "index.html": "/",
    "gallery.html": "/gallery",
    "guides.html": "/guides",
    "buy-credits.html": "/buy-credits",
    "blender-plugin.html": "/blender-plugin",
    "animal-rig.html": "/animal-rig",
    "developers.html": "/developers",
    "payment-success.html": "/payment/success",
    "glb-auto-rig.html": "/glb-auto-rig",
    "fbx-auto-rig.html": "/fbx-auto-rig",
    "obj-auto-rig.html": "/obj-auto-rig",
    "how-it-works.html": "/how-it-works",
    "faq.html": "/faq",
    "terms-of-use.html": "/terms",
    "user-agreement.html": "/user-agreement",
    "t-pose-rig.html": "/t-pose-rig",
    "mixamo-alternative.html": "/mixamo-alternative",
    "mixamo-alternative-ru.html": "/mixamo-alternative-ru",
    "mixamo-alternative-zh.html": "/mixamo-alternative-zh",
    "mixamo-alternative-hi.html": "/mixamo-alternative-hi",
    "rig-glb-unity.html": "/rig-glb-unity",
    "rig-glb-unity-ru.html": "/rig-glb-unity-ru",
    "rig-glb-unity-zh.html": "/rig-glb-unity-zh",
    "rig-glb-unity-hi.html": "/rig-glb-unity-hi",
    "rig-fbx-unreal.html": "/rig-fbx-unreal",
    "rig-fbx-unreal-ru.html": "/rig-fbx-unreal-ru",
    "rig-fbx-unreal-zh.html": "/rig-fbx-unreal-zh",
    "rig-fbx-unreal-hi.html": "/rig-fbx-unreal-hi",
    "glb-vs-fbx.html": "/glb-vs-fbx",
    "glb-vs-fbx-ru.html": "/glb-vs-fbx-ru",
    "glb-vs-fbx-zh.html": "/glb-vs-fbx-zh",
    "glb-vs-fbx-hi.html": "/glb-vs-fbx-hi",
    "t-pose-vs-a-pose.html": "/t-pose-vs-a-pose",
    "t-pose-vs-a-pose-ru.html": "/t-pose-vs-a-pose-ru",
    "t-pose-vs-a-pose-zh.html": "/t-pose-vs-a-pose-zh",
    "t-pose-vs-a-pose-hi.html": "/t-pose-vs-a-pose-hi",
    "animation-retargeting.html": "/animation-retargeting",
    "animation-retargeting-ru.html": "/animation-retargeting-ru",
    "animation-retargeting-zh.html": "/animation-retargeting-zh",
    "animation-retargeting-hi.html": "/animation-retargeting-hi",
    "face-rig-animation.html": "/face-rig-animation",
    "face-rig-animation-ru.html": "/face-rig-animation-ru",
    "face-rig-animation-zh.html": "/face-rig-animation-zh",
    "face-rig-animation-hi.html": "/face-rig-animation-hi",
    "auto-rig-obj.html": "/auto-rig-obj",
    "auto-rig-obj-ru.html": "/auto-rig-obj-ru",
    "auto-rig-obj-zh.html": "/auto-rig-obj-zh",
    "auto-rig-obj-hi.html": "/auto-rig-obj-hi",
    "image-to-rigged-3d-character.html": "/image-to-rigged-3d-character",
    "image-to-rigged-3d-character-ru.html": "/image-to-rigged-3d-character-ru",
    "image-to-rigged-3d-character-zh.html": "/image-to-rigged-3d-character-zh",
    "image-to-rigged-3d-character-hi.html": "/image-to-rigged-3d-character-hi",
    # Deliberately absent from every sitemap: a saved composition is whatever
    # its author wired up, and the library is for people who have the link.
    "workflows.html": "/workflows",
    # The support matrix names the farm's computers and what each one
    # cost today: operational detail for whoever is running work on it,
    # of no use in a search result.
    "models.html": "/models",
    # The farm's LoRA manager: operational, like /models, so it is left out
    # of the sitemaps too.
    "lora.html": "/lora",
}

PUBLIC_QUERY_NOINDEX_PATHS = {"/", "/gallery"}


def _response_without_body(response: Response) -> Response:
    headers = dict(response.headers)
    headers.pop("content-length", None)
    return Response(
        content=b"",
        status_code=response.status_code,
        headers=headers,
        media_type=getattr(response, "media_type", None),
    )


def _should_fallback_head_to_get(path: str) -> bool:
    if path in {"/", "/task", "/dashboard", "/admin", "/admin/workers"}:
        return True
    return path in set(STATIC_PAGE_CANONICAL_PATHS.values())


@app.middleware("http")
async def seo_http_headers_and_head_fallback(request: Request, call_next):
    original_method = request.scope.get("method", "").upper()
    is_head_fallback = original_method == "HEAD" and _should_fallback_head_to_get(request.url.path)

    if is_head_fallback:
        request.scope["method"] = "GET"

    response = await call_next(request)

    path = request.url.path
    if path == "/dashboard":
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
    elif path.startswith("/m/"):
        response.headers["X-Robots-Tag"] = "noindex, nofollow"
    elif path in PUBLIC_QUERY_NOINDEX_PATHS and request.url.query:
        response.headers["X-Robots-Tag"] = "noindex, follow"

    if is_head_fallback:
        request.scope["method"] = original_method
        return _response_without_body(response)

    return response


def _read_static_partial(name: str) -> str:
    path = STATIC_DIR / "partials" / name
    if not path.is_file():
        return ""
    return path.read_text(encoding="utf-8")


def _inject_static_layout(html_content: str, canonical_path: Optional[str] = None) -> str:
    body_match = re.search(r"<body\b[^>]*>", html_content, flags=re.IGNORECASE)
    body_tag = body_match.group(0) if body_match else ""
    show_search = (
        'data-layout-free3d-ribbon="1"' in body_tag
        or "data-layout-free3d-ribbon='1'" in body_tag
        or 'data-layout-free3d-ribbon="true"' in body_tag
        or "data-layout-free3d-ribbon='true'" in body_tag
    )

    if '<div id="site-header"></div>' in html_content:
        header_markup = _read_static_partial("site-header.html")
        if show_search:
            header_markup = f"{header_markup}\n{_read_static_partial('site-free3d-search.html')}"
        html_content = html_content.replace(
            '<div id="site-header"></div>',
            f'<div id="site-header" data-server-rendered="1">\n{header_markup}\n</div>',
            1,
        )

    if '<div id="site-footer"></div>' in html_content:
        footer_markup = _read_static_partial("site-footer.html")
        html_content = html_content.replace(
            '<div id="site-footer"></div>',
            f'<div id="site-footer" data-server-rendered="1">\n{footer_markup}\n</div>',
            1,
        )

    if canonical_path and not re.search(r"<link\b[^>]+rel=[\"']canonical[\"']", html_content, flags=re.IGNORECASE):
        base_url = (APP_URL or "https://autorig.online").rstrip("/")
        canonical_url = f"{base_url}{canonical_path}"
        canonical_tag = f'    <link rel="canonical" href="{html.escape(canonical_url, quote=True)}">\n'
        html_content = re.sub(
            r"</head\s*>",
            f"{canonical_tag}</head>",
            html_content,
            count=1,
            flags=re.IGNORECASE,
        )

    # Localization V3: lang/dir, data-i18n text, hreflang and canonical for the request's language.
    try:
        from user_language import localize_page

        html_content = localize_page(html_content, canonical_path)
    except Exception as exc:
        print(f"[i18n] localize_page: {type(exc).__name__}: {exc}")

    # SEO · social (2026-10-11): fill the Open Graph / Twitter tags a page left out (seo_social.py).
    try:
        import seo_social

        html_content = seo_social.complete_social_head(html_content)
    except Exception as exc:
        print(f"[seo] complete_social_head: {type(exc).__name__}: {exc}")

    return html_content


def _static_html_response(filename: str) -> HTMLResponse:
    # Follow the same immutable release switch as nginx. A static-only release
    # must not require restarting active API connections to refresh its HTML.
    live_static = Path("/srv/autorig/current/autorig-online/static")
    path = (live_static if live_static.is_dir() else STATIC_DIR) / filename
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Not found")
    content = _inject_static_layout(
        path.read_text(encoding="utf-8"),
        canonical_path=STATIC_PAGE_CANONICAL_PATHS.get(filename),
    )
    try:
        # Gallery perf (2026-10-15): a live JS/CSS edit must reach home/gallery at once, so every /static
        # reference carries its current content stamp (as on /task) instead of a stale ?v= from the file.
        import task_page_live as _tpl
        content = _tpl.stamp_static_assets(content)
    except Exception as exc:
        print(f"[static] stamp: {type(exc).__name__}: {exc}")
    return HTMLResponse(content=content)


def _task_cache_dir_size_bytes(task_id: str) -> Optional[int]:
    """Sum of file sizes under static/tasks/{task_id}/ when cache exists."""
    d = TASK_CACHE_DIR / task_id
    if not d.is_dir():
        return None
    total = 0
    try:
        for p in d.rglob("*"):
            if p.is_file():
                total += p.stat().st_size
    except OSError:
        return None
    return total if total > 0 else None


def _task_age_seconds(created_at: Optional[datetime]) -> int:
    """Elapsed whole seconds from task creation to current UTC time (server clock)."""
    if created_at is None:
        return 0
    try:
        now = datetime.now(timezone.utc)
        ca = created_at
        if ca.tzinfo is None:
            ca = ca.replace(tzinfo=timezone.utc)
        else:
            ca = ca.astimezone(timezone.utc)
        return max(0, int((now - ca).total_seconds()))
    except Exception:
        return 0


# =============================================================================
# Task File Caching (replaces ZIP downloads)
# =============================================================================
import re as _re_module

def _clean_filename_for_cache(url: str, guid: str = None) -> str:
    """
    Extract and clean filename from URL for caching.
    Removes GUID prefix from filename for cleaner downloads.
    """
    # Get filename from URL path
    from urllib.parse import urlparse, unquote
    path = urlparse(url).path
    filename = unquote(path.split('/')[-1])
    
    # Remove GUID prefix if present (e.g., "abc123-def456_model.glb" -> "model.glb")
    if guid:
        # Pattern: {guid}_ at the start of filename
        guid_pattern = _re_module.compile(rf'^{_re_module.escape(guid)}_', _re_module.IGNORECASE)
        filename = guid_pattern.sub('', filename)
    
    # Also remove any UUID-like prefix
    uuid_pattern = _re_module.compile(r'^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}_', _re_module.IGNORECASE)
    filename = uuid_pattern.sub('', filename)
    
    return filename


async def _download_worker_file_by_ranges(
    client: httpx.AsyncClient,
    url: str,
    destination: Path,
    *,
    chunk_bytes: int = 8 * 1024 * 1024,
) -> int:
    offset = 0
    total_size: Optional[int] = None
    with destination.open("wb") as output:
        while total_size is None or offset < total_size:
            range_end = offset + max(1, int(chunk_bytes)) - 1
            async with client.stream(
                "GET",
                url,
                follow_redirects=True,
                headers={"Range": f"bytes={offset}-{range_end}"},
            ) as response:
                if response.status_code != 206:
                    raise RuntimeError(f"range request returned HTTP {response.status_code}")
                content_range = str(response.headers.get("Content-Range") or "")
                match = re.fullmatch(r"bytes\s+(\d+)-(\d+)/(\d+)", content_range, flags=re.IGNORECASE)
                if not match:
                    raise RuntimeError("range response is missing a valid Content-Range")
                start, declared_end, declared_total = (int(value) for value in match.groups())
                if start != offset or declared_end < start or declared_total <= declared_end:
                    raise RuntimeError(f"invalid Content-Range: {content_range}")
                written = 0
                async for chunk in response.aiter_bytes(1024 * 1024):
                    output.write(chunk)
                    written += len(chunk)
                expected = declared_end - start + 1
                if written != expected:
                    raise RuntimeError(
                        f"incomplete range response: expected {expected} bytes, received {written}"
                    )
                offset += written
                total_size = declared_total
    if total_size is None or offset != total_size:
        raise RuntimeError("ranged download did not reach the declared file size")
    return offset


async def cache_task_files(task_id: str, ready_urls: list, guid: str = None) -> dict:
    """
    Download ready files from worker and cache them in static directory.
    Returns dict with cached file info.
    
    Args:
        task_id: Task ID for cache directory
        ready_urls: List of URLs to download
        guid: Optional GUID to strip from filenames
    
    Returns:
        {"cached": True/False, "files": [...], "errors": [...]}
    """
    cache_dir = TASK_CACHE_DIR / task_id
    cache_dir.mkdir(parents=True, exist_ok=True)
    
    cached_files = []
    errors = []
    
    from urllib.parse import quote
    async with worker_http_client(timeout=120.0) as client:
        for url in ready_urls:
            try:
                filename = _clean_filename_for_cache(url, guid)
                filepath = cache_dir / filename
                
                # Skip if already cached
                if filepath.exists():
                    cached_files.append({
                        "name": filename,
                        "size": filepath.stat().st_size,
                        "url": f"/api/file/{task_id}/download/{quote(filename)}"
                    })
                    continue
                
                # Download file
                async with client.stream("GET", url, follow_redirects=True) as response:
                    if response.status_code == 200:
                        # Write to temp file first, then rename (atomic)
                        temp_path = filepath.with_name(f".{filename}.{uuid.uuid4().hex}.tmp")
                        size_bytes = await _stream_httpx_response_to_file(response, temp_path)
                        os.replace(temp_path, filepath)
                        
                        cached_files.append({
                            "name": filename,
                            "size": size_bytes,
                            "url": f"/api/file/{task_id}/download/{quote(filename)}"
                        })
                        print(f"[Cache] Cached {filename} for task {task_id} ({size_bytes} bytes)")
                    elif response.status_code in (413, 500, 502):
                        temp_path = filepath.with_name(f".{filename}.{uuid.uuid4().hex}.tmp")
                        try:
                            size_bytes = await _download_worker_file_by_ranges(
                                client,
                                url,
                                temp_path,
                            )
                            os.replace(temp_path, filepath)
                            cached_files.append({
                                "name": filename,
                                "size": size_bytes,
                                "url": f"/api/file/{task_id}/download/{quote(filename)}"
                            })
                            print(
                                f"[Cache] Cached {filename} for task {task_id} "
                                f"with ranged worker download ({size_bytes} bytes)"
                            )
                        except Exception:
                            temp_path.unlink(missing_ok=True)
                            raise
                    else:
                        errors.append(f"HTTP {response.status_code} for {filename}")
                    
            except Exception as e:
                errors.append(f"Error caching {url}: {str(e)}")
                print(f"[Cache] Error caching file for task {task_id}: {e}")
    
    return {
        "cached": len(cached_files) > 0,
        "files": cached_files,
        "errors": errors
    }


async def cleanup_old_cached_files(max_age_days: int = 30):
    """
    Remove cached task files older than max_age_days.
    Called periodically by background worker.
    """
    from datetime import timedelta
    
    if not TASK_CACHE_DIR.exists():
        return 0
    
    cutoff = datetime.utcnow() - timedelta(days=max_age_days)
    cutoff_timestamp = cutoff.timestamp()
    removed_count = 0
    
    for task_dir in TASK_CACHE_DIR.iterdir():
        if not task_dir.is_dir():
            continue
        
        try:
            # Check directory modification time
            if task_dir.stat().st_mtime < cutoff_timestamp:
                shutil.rmtree(task_dir)
                removed_count += 1
                print(f"[Cache Cleanup] Removed old cache for task {task_dir.name}")
        except Exception as e:
            print(f"[Cache Cleanup] Error removing {task_dir}: {e}")
    
    return removed_count


async def cleanup_disk_space(
    min_free_gb: int = 10,
    db: Optional[AsyncSession] = None,
    *,
    delete_task_rows: Optional[bool] = None,
) -> dict:
    """
    Clean up old files when disk space is low.

    Priority:
    1. Remove regenerable bundle ZIPs.
    2. Remove old upload originals for terminal tasks, preserving gallery/cache/video/poster data.
    3. Remove the oldest completed/error tasks physically and delete their DB rows (only if delete_task_rows).
    4. Remove orphaned cache/upload/video files not referenced by any remaining task.
    """
    if delete_task_rows is None:
        delete_task_rows = AUTOMATIC_TASK_DB_DELETION
    from datetime import timedelta
    import shutil

    min_free_bytes = min_free_gb * 1024 * 1024 * 1024
    min_age_hours = CLEANUP_MIN_AGE_HOURS

    disk_usage = shutil.disk_usage("/")
    free_bytes = disk_usage.free

    result = {
        "deleted_count": 0,
        "deleted_task_rows": 0,
        "freed_bytes": 0,
        "freed_gb": 0.0,
        "initial_free_gb": free_bytes / (1024**3),
        "target_free_gb": min_free_gb,
        "deleted_items": []
    }

    if free_bytes >= min_free_bytes:
        return result

    print(f"[Disk Cleanup] Free space {free_bytes / (1024**3):.2f} GB < {min_free_gb} GB target. Starting cleanup...")

    # Step 0: "Download all" bundle ZIPs under task cache are regenerable and can accumulate
    # to many GB; remove them before orphan/task DB cleanup.
    zd, zb = purge_task_cache_bundle_zips(record_items=result["deleted_items"])
    result["deleted_count"] += zd
    result["freed_bytes"] += zb

    disk_usage = shutil.disk_usage("/")
    free_bytes = disk_usage.free
    if free_bytes >= min_free_bytes:
        result["freed_gb"] = result["freed_bytes"] / (1024**3)
        result["final_free_gb"] = free_bytes / (1024**3)
        if result["deleted_count"] > 0:
            print(
                f"[Disk Cleanup] Target reached after bundle ZIP purge: "
                f"freed {result['freed_gb']:.2f} GB, {result['final_free_gb']:.2f} GB free now"
            )
        return result

    age_cutoff = datetime.utcnow() - timedelta(hours=min_age_hours)
    age_cutoff_timestamp = age_cutoff.timestamp()
    cleanable_items = []

    cleanup_db: Optional[AsyncSession] = db
    owns_db_session = cleanup_db is None
    if owns_db_session:
        cleanup_db = AsyncSessionLocal()

    existing_task_ids: set[str] = set()
    upload_tokens_in_use: set[str] = set()

    try:
        if cleanup_db is not None:
            task_rows = (
                await cleanup_db.execute(
                    select(Task).order_by(Task.created_at)
                )
            ).scalars().all()

            task_cleanup_candidates: List[Task] = []
            for task in task_rows:
                existing_task_ids.add(task.id)
                upload_token = _extract_upload_token_from_input_url(task.input_url)
                if upload_token:
                    upload_tokens_in_use.add(upload_token)
                if (
                    task.status in ("done", "error")
                    and task.created_at
                    and task.created_at < age_cutoff
                ):
                    task_cleanup_candidates.append(task)

            # Cached output is given up before the original upload. A cached
            # file the worker still serves costs nothing to lose, while the
            # upload is the only thing a finished task can be rebuilt from -
            # deleting it is what turns "I can re-run that for you" into
            # "please upload it again".
            cd = await evict_task_cache_until_free_space(
                cleanup_db,
                min_free_gb=min_free_gb,
                record_items=result["deleted_items"],
            )
            result["deleted_count"] += int(cd.get("dirs_removed") or 0)
            result["freed_bytes"] += int(cd.get("bytes_freed") or 0)

            disk_usage = shutil.disk_usage("/")
            free_bytes = disk_usage.free
            if free_bytes >= min_free_bytes:
                result["freed_gb"] = result["freed_bytes"] / (1024**3)
                result["final_free_gb"] = free_bytes / (1024**3)
                if cd.get("dirs_removed"):
                    print(
                        f"[Disk Cleanup] Target reached after task cache pressure eviction: "
                        f"freed {result['freed_gb']:.2f} GB, {result['final_free_gb']:.2f} GB free now"
                    )
                return result

            ud, ub = await purge_terminal_upload_dirs(
                cleanup_db,
                target_free_bytes=min_free_bytes,
                record_items=result["deleted_items"],
            )
            result["deleted_count"] += ud
            result["freed_bytes"] += ub

            disk_usage = shutil.disk_usage("/")
            free_bytes = disk_usage.free
            if ud > 0:
                print(
                    f"[Disk Cleanup] Gave up {ud} original upload(s) to reach the "
                    f"target; those tasks can no longer be re-run without a new upload"
                )
            if free_bytes >= min_free_bytes:
                result["freed_gb"] = result["freed_bytes"] / (1024**3)
                result["final_free_gb"] = free_bytes / (1024**3)
                return result

            if delete_task_rows:
                for task in task_cleanup_candidates:
                    disk_usage = shutil.disk_usage("/")
                    free_bytes = disk_usage.free
                    if free_bytes >= min_free_bytes:
                        break

                    deleted_items, freed_bytes = _delete_task_artifacts(task)
                    if deleted_items <= 0 and freed_bytes <= 0:
                        continue

                    try:
                        await _delete_task_record_and_related(cleanup_db, task.id)
                    except Exception as e:
                        await cleanup_db.rollback()
                        print(f"[Disk Cleanup] Failed to delete task {task.id} from DB: {e}")
                        continue

                    result["deleted_count"] += deleted_items
                    result["deleted_task_rows"] += 1
                    result["freed_bytes"] += freed_bytes
                    result["deleted_items"].append({
                        "path": task.id,
                        "type": "task",
                        "size_mb": freed_bytes / (1024**2)
                    })
                    existing_task_ids.discard(task.id)

                    upload_token = _extract_upload_token_from_input_url(task.input_url)
                    if upload_token:
                        upload_tokens_in_use.discard(upload_token)

                    print(f"[Disk Cleanup] Deleted task {task.id} with {deleted_items} local item(s), freed {freed_bytes / (1024**2):.1f} MB")

        if TASK_CACHE_DIR.exists():
            for item in TASK_CACHE_DIR.iterdir():
                if not item.is_dir() or item.name in existing_task_ids:
                    continue
                try:
                    mtime = item.stat().st_mtime
                    if mtime < age_cutoff_timestamp:
                        cleanable_items.append({
                            "path": item,
                            "mtime": mtime,
                            "size": _estimate_path_size(item),
                            "type": "task_cache"
                        })
                except Exception as e:
                    print(f"[Disk Cleanup] Error scanning {item}: {e}")

        if GLB_CACHE_DIR.exists():
            for item in GLB_CACHE_DIR.iterdir():
                task_prefix = item.name[:36]
                if task_prefix in existing_task_ids:
                    continue
                try:
                    mtime = item.stat().st_mtime
                    if mtime < age_cutoff_timestamp:
                        cleanable_items.append({
                            "path": item,
                            "mtime": mtime,
                            "size": _estimate_path_size(item),
                            "type": "glb_cache"
                        })
                except Exception as e:
                    print(f"[Disk Cleanup] Error scanning {item}: {e}")

        upload_dir = pathlib.Path(UPLOAD_DIR)
        if upload_dir.exists():
            for item in upload_dir.iterdir():
                if not item.is_dir() or item.name in upload_tokens_in_use:
                    continue
                try:
                    mtime = item.stat().st_mtime
                    if mtime < age_cutoff_timestamp:
                        cleanable_items.append({
                            "path": item,
                            "mtime": mtime,
                            "size": _estimate_path_size(item),
                            "type": "upload"
                        })
                except Exception as e:
                    print(f"[Disk Cleanup] Error scanning {item}: {e}")

        videos_dir = pathlib.Path("/var/autorig/videos")
        if videos_dir.exists():
            for item in videos_dir.iterdir():
                if not item.is_file() or item.stem in existing_task_ids:
                    continue
                try:
                    mtime = item.stat().st_mtime
                    if mtime < age_cutoff_timestamp:
                        cleanable_items.append({
                            "path": item,
                            "mtime": mtime,
                            "size": item.stat().st_size,
                            "type": "video"
                        })
                except Exception as e:
                    print(f"[Disk Cleanup] Error scanning {item}: {e}")

        cleanable_items.sort(key=lambda x: x["mtime"])
        print(f"[Disk Cleanup] Found {len(cleanable_items)} orphan cleanable items")

        for item in cleanable_items:
            disk_usage = shutil.disk_usage("/")
            free_bytes = disk_usage.free

            if free_bytes >= min_free_bytes:
                print(f"[Disk Cleanup] Target reached: {free_bytes / (1024**3):.2f} GB free")
                break

            try:
                item_path = item["path"]
                item_size = item["size"]
                item_type = item["type"]

                if item_path.is_dir():
                    shutil.rmtree(item_path)
                else:
                    item_path.unlink()

                result["deleted_count"] += 1
                result["freed_bytes"] += item_size
                result["deleted_items"].append({
                    "path": str(item_path.name),
                    "type": item_type,
                    "size_mb": item_size / (1024**2)
                })

                print(f"[Disk Cleanup] Deleted {item_type}: {item_path.name} ({item_size / (1024**2):.1f} MB)")

            except Exception as e:
                print(f"[Disk Cleanup] Error deleting {item['path']}: {e}")
    finally:
        if owns_db_session and cleanup_db is not None:
            await cleanup_db.close()

    result["freed_gb"] = result["freed_bytes"] / (1024**3)

    disk_usage = shutil.disk_usage("/")
    result["final_free_gb"] = disk_usage.free / (1024**3)

    if result["deleted_count"] > 0 or result["deleted_task_rows"] > 0:
        print(
            f"[Disk Cleanup] Complete: deleted {result['deleted_count']} item(s), "
            f"deleted {result['deleted_task_rows']} task row(s), freed {result['freed_gb']:.2f} GB"
        )
        print(f"[Disk Cleanup] Free space now: {result['final_free_gb']:.2f} GB")

    return result


@app.get("/skill.md")
async def serve_skill_md():
    for p in _skill_md_candidate_paths():
        if p.is_file():
            return FileResponse(p, media_type="text/markdown; charset=utf-8")
    raise HTTPException(status_code=404, detail="skill.md not found")


@app.get("/llm.txt")
async def serve_llm_txt():
    """Root llm.txt for crawlers and LLM tooling (plain-text site summary + links)."""
    path = STATIC_DIR / "llm.txt"
    if path.is_file():
        return FileResponse(str(path), media_type="text/plain; charset=utf-8")
    raise HTTPException(status_code=404, detail="llm.txt not found")


@app.get("/llms.txt")
async def serve_llms_txt():
    """De-facto LLM discovery file; keep /llm.txt as backward-compatible alias."""
    path = STATIC_DIR / "llms.txt"
    if path.is_file():
        return FileResponse(str(path), media_type="text/plain; charset=utf-8")
    fallback = STATIC_DIR / "llm.txt"
    if fallback.is_file():
        return FileResponse(str(fallback), media_type="text/plain; charset=utf-8")
    raise HTTPException(status_code=404, detail="llms.txt not found")


# Experimental V3 pipeline viewer.  The implementation lives in a separate
# module so this hook stays reviewable in the heavily shared main.py.
from v3_viewer_routes import build_v3_viewer_router

app.include_router(
    build_v3_viewer_router(
        get_db=get_db,
        get_current_user=get_current_user,
        task_model=Task,
        is_admin_email=is_admin_email,
        static_dir=STATIC_DIR,
    )
)

# V3 conveyor read API for the task page: /api/task/{id}/v3-shell and /api/task/{id}/v3.
from v3_runtime_mount import build_v3_read_router

app.include_router(
    build_v3_read_router(
        get_db=get_db,
        get_current_user=get_current_user,
        task_model=Task,
        is_admin_email=is_admin_email,
    )
)

# Task page V3 (Task page · V3 agent, 2026-10-10): the live task page, its
# state API and the feed that opens a task's own models in the Unity viewer.
import task_page_live
from task_page_v3_routes import build_task_page_v3_router

app.include_router(
    build_task_page_v3_router(
        get_db=get_db,
        get_current_user=get_current_user,
        task_model=Task,
        is_admin_email=is_admin_email,
        glb_cache_dir=GLB_CACHE_DIR,
    )
)

# Build 3D model by Parts (2026-10-20, MT docs/parts-build-spec-20261020.md §3): a part's child task and the
# parent / children navigation (parts_build_routes.py; the MT service autorig-parts calls POST .../parts/child).
from parts_build_routes import build_parts_build_router

app.include_router(
    build_parts_build_router(
        get_db=get_db,
        get_current_user=get_current_user,
        task_model=Task,
        is_admin_email=is_admin_email,
    )
)

# Downloads · V3 (2026-10-10): the task page's download mode. V3 files only, exported on request
# (FBX by the Blender export workers), every download and export behind the unlimited subscription.
from task_downloads_v3 import build_task_downloads_v3_router

# Conversion funnel (2026-10-12): page events and the per-day funnel report for admins.
from funnel import build_funnel_router

app.include_router(build_funnel_router(get_db=get_db, get_current_user=get_current_user, is_admin_email=is_admin_email))

app.include_router(
    build_task_downloads_v3_router(
        get_db=get_db,
        get_current_user=get_current_user,
        task_model=Task,
        is_admin_email=is_admin_email,
        glb_cache_dir=GLB_CACHE_DIR,
        effective_anon_id=_effective_anon_id,
        has_task_purchase=_has_full_task_download_purchase,   # a task pack unlock (owner 2026-10-16)
        unlock_task=_ensure_full_task_unlock,
    )
)

# Texturing · V3 (2026-10-11, «Every Model Gets Textures»): the texture status of a V3 task and the upload of the
# missing texture / material files (or a ZIP) into the same task, which then runs a new attempt with them.
from v3_textures import build_v3_textures_router

app.include_router(
    build_v3_textures_router(
        get_db=get_db,
        get_current_user=get_current_user,
        task_model=Task,
        is_admin_email=is_admin_email,
        effective_anon_id=_effective_anon_id,
    )
)

# Mount static files
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

FAVICON_SVG = STATIC_DIR / "images" / "logo" / "favicon.svg"


@app.get("/favicon.ico")
async def favicon_ico():
    """Browsers request /favicon.ico by default; serve existing SVG (no separate .ico asset)."""
    if not FAVICON_SVG.is_file():
        raise HTTPException(status_code=404, detail="Not found")
    return FileResponse(str(FAVICON_SVG), media_type="image/svg+xml")


# Gallery · V3 (2026-10-11): the homepage's «Recent Rigged Models» cards are in the first HTML the server sends
# (SEO-critical: crawlers see the links, the thumbnails and their alt text without running app.js). The same cards
# as TaskCard.render() draws, newest first, cached for a minute; app.js replaces them with the live ones.
_HOME_GALLERY_CACHE: Dict[str, Any] = {"at": 0.0, "cards": ""}


async def _home_gallery_cards(request: Request, db: AsyncSession) -> str:
    if _HOME_GALLERY_CACHE["cards"] and time.time() - float(_HOME_GALLERY_CACHE["at"]) < 60:
        return str(_HOME_GALLERY_CACHE["cards"])
    from database import Task
    data = await api_get_gallery(request=request, page=1, per_page=12, sort="date", rig_type="all", author=None,
                                 user=None, db=db)
    ids = [item.task_id for item in data.items]
    titles = {}
    if ids:
        rows = await db.execute(select(Task.id, Task.poster_llm_title).where(Task.id.in_(ids)))
        titles = {row[0]: str(row[1] or "").strip()[:120] for row in rows.all()}
    cards = []
    for item in data.items:
        title = titles.get(item.task_id) or "Rigged 3D character"
        src = html.escape(item.thumbnail_url or f"/thumb/{item.task_id}", quote=True)
        cards.append(
            f'<a href="/task?id={item.task_id}" class="tc-card" data-task-id="{item.task_id}"><div class="tc-media">'
            f'<img class="tc-thumb loaded" src="{src}" alt="{html.escape(title, quote=True)}" width="360" height="640" '
            f'loading="lazy" decoding="async" '
            "onerror=\"this.onerror=null;this.src='/static/images/poster-missing.svg'\"></div></a>")
    out = "".join(cards)
    if out:
        _HOME_GALLERY_CACHE.update(at=time.time(), cards=out)
    return out


@app.get("/")
async def index(request: Request, db: AsyncSession = Depends(get_db)):
    """Serve main page"""
    page = _static_html_response("index.html")
    try:
        cards = await _home_gallery_cards(request, db)
        if cards:
            body = page.body.decode("utf-8")
            body, n = re.subn(r'(id="gallery-preview-grid"[^>]*>\s*)<div class="card"[^>]*>[^<]*</div>',
                              lambda m: m.group(1) + cards, body, count=1)
            if n:
                return HTMLResponse(content=body)
    except Exception as exc:  # noqa: BLE001 - the page never depends on the gallery query
        print(f"[home] gallery cards skipped: {type(exc).__name__}: {exc}")
    return page


def _task_html_response(html_content: str, request: Optional[Request] = None) -> HTMLResponse:
    # Task page V3 (2026-10-10): the layout partials and every /static JS/CSS
    # reference are resolved per request from the live static roots (overlay,
    # then the current release) and content-stamped, so an agent's atomic live
    # edit reaches the next task page load without a restart (task_page_live.py).
    response = HTMLResponse(
        content=task_page_live.render_task_html(html_content),
        headers={
            "Cache-Control": "no-store, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
        },
    )
    return task_page_live.apply_switch_cookie(response, request)


@app.get("/task")
async def task_page(
    request: Request,
    id: Optional[str] = None,
    db: AsyncSession = Depends(get_db),
    user: Optional[User] = Depends(get_current_user),
):
    """Serve task page with dynamic OG meta tags for Telegram/social sharing"""

    # Read base template: the classic page or the V3 Unity-viewer shell, chosen
    # per request (live rollout file + ?v3= switch), from the live static roots.
    html_content = await task_page_live.task_template(
        request, id, user, db, is_admin_email=is_admin_email,
    )
    
    # If no task_id, return default page (non-indexable)
    if not id:
        html_content = html_content.replace(
            "<!-- TASK_SEO_PLACEHOLDER -->",
            f'<link rel="canonical" href="{(APP_URL or "https://autorig.online").rstrip("/")}/task">',
        )
        return _task_html_response(html_content)
    
    task_id = id.strip()
    if not task_id:
        html_content = html_content.replace(
            "<!-- TASK_SEO_PLACEHOLDER -->",
            f'<link rel="canonical" href="{(APP_URL or "https://autorig.online").rstrip("/")}/task">',
        )
        return _task_html_response(html_content)

    base_url = (APP_URL or "https://autorig.online").rstrip("/")
    task_url = f"{base_url}/task?id={task_id}"
    
    # SEO · social (2026-10-11): one head builder for the task page (seo_social.task_head).
    # Indexable only when done, public, not adult on this host and titled; failed, unfinished and untitled
    # tasks are noindex and never carry a status emoji; og:image is a 1200x630 card of the V3 capture.
    task = None
    try:
        from database import Task
        result = await db.execute(select(Task).where(Task.id == task_id))
        task = result.scalar_one_or_none()
    except Exception as e:
        print(f"[Task Page] Error getting task info: {e}")

    if not task:
        html_content = html_content.replace(
            "<!-- TASK_SEO_PLACEHOLDER -->",
            f'<link rel="canonical" href="{base_url}/task">',
        )
        # An unknown id is a real 404 (old ids from the previous server were soft 404s for crawlers).
        return HTMLResponse(
            content=task_page_live.render_task_html(html_content),
            status_code=404,
            headers={"X-Robots-Tag": "noindex, nofollow", "Cache-Control": "no-store, max-age=0"},
        )

    import seo_social
    import site_mode as _seo_site_mode

    hidden = _seo_site_mode.hides(request, task)
    video_path = Path(f"/var/autorig/videos/{task_id}.mp4")
    has_video = bool(getattr(task, "video_ready", False)) or (video_path.exists() and video_path.stat().st_size > 0)
    has_poster = bool(task.ready_urls) or seo_social.poster_signature(task_id) is not None
    video_dims = None
    if has_video and not hidden and task.status == "done":
        try:
            dims_source = video_path if video_path.exists() else None
            if dims_source is None:
                source_video_url = await _resolve_task_video_source_url(task)
                durable_video = lookup_cached_artifact(task_id, source_url=source_video_url) if source_video_url else None
                dims_source = Path(durable_video["path"]) if durable_video and durable_video.get("path") else None
            video_dims = seo_social.video_dimensions_cached(task_id, dims_source)
        except Exception as exc:
            print(f"[seo] video dimensions for {task_id}: {type(exc).__name__}: {exc}")
    seo_head = seo_social.task_head(
        task, hidden=hidden, has_video=has_video, has_poster=has_poster,
        poster_sig=seo_social.poster_signature(task_id), video_dims=video_dims, base_url=base_url,
    )
    html_content = html_content.replace(
        '<meta name="robots" content="noindex, nofollow">',
        f'<meta name="robots" content="{seo_head["robots"]}">',
    )
    html_content = html_content.replace("<!-- TASK_SEO_PLACEHOLDER -->", seo_head["head_html"])
    html_content = html_content.replace(
        '<title>Task Progress | AutoRig.online</title>',
        f'<title>{html.escape(seo_head["title"])}</title>'
    )
    html_content = html_content.replace(
        '<h2 data-i18n="task_title" class="task-status-header-title">AutoRig task</h2>',
        f'<h1 class="task-status-header-title" id="task-seo-heading">{html.escape(seo_head["h1"])}</h1>',
    )

    return _task_html_response(html_content, request)


import seo_social as _seo_social  # noqa: E402  SEO · social cards: /og/site.jpg, /og/task/<id>.jpg

_seo_social.install(app, get_db=get_db, resolve_poster_url_for_task=resolve_poster_url_for_task, static_dir=STATIC_DIR)


@app.post("/api/task/{task_id}/purchase-intent")
async def api_purchase_intent(
    task_id: str,
    request: Request,
    response: Response,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Notify when user clicks download-to-purchase."""
    task = await get_task_by_id(db, task_id)
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")

    anon_session = await get_anon_session(request, response, db)
    payload = {}
    try:
        payload = await request.json()
    except Exception:
        payload = {}

    source = None
    animation_id = None
    animation_name = None
    if isinstance(payload, dict):
        source_raw = payload.get("source")
        source = str(source_raw).strip() if source_raw is not None else None

        anim_id_raw = payload.get("animation_id")
        anim_id_normalized = _normalize_animation_key(str(anim_id_raw or ""))
        animation_id = anim_id_normalized or None

        anim_name_raw = payload.get("animation_name")
        if anim_name_raw is not None:
            anim_name_clean = str(anim_name_raw).strip()
            if anim_name_clean:
                animation_name = anim_name_clean

    # Prefer canonical animation name from manifest for stable Telegram logs.
    if animation_id:
        try:
            manifest = _load_animation_manifest()
            raw_items = manifest.get("animations") or []
            for item in raw_items:
                if not isinstance(item, dict):
                    continue
                if item.get("enabled", True) is False:
                    continue
                key = _normalize_animation_key(str(item.get("id") or item.get("name") or ""))
                if key == animation_id:
                    resolved_name = str(item.get("name") or "").strip()
                    if resolved_name:
                        animation_name = resolved_name
                    break
        except Exception:
            # Best-effort enrichment only.
            pass

    from telegram_bot import broadcast_purchase_intent
    asyncio.create_task(broadcast_purchase_intent(
        task_id=task_id,
        user_email=user.email if user else None,
        anon_id=anon_session.anon_id if not user else None,
        source=source,
        animation_id=animation_id,
        animation_name=animation_name
    ))

    return {"ok": True}


@app.get("/admin")
async def admin_page(user: Optional[User] = Depends(get_current_user)):
    """Serve admin page"""
    if not user or not is_admin_email(user.email):
        return RedirectResponse(url="/auth/login")
    return _static_html_response("admin.html")


@app.get("/admin/workers")
async def admin_workers_page(user: Optional[User] = Depends(get_current_user)):
    """Serve admin workers page (dedicated)."""
    if not user or not is_admin_email(user.email):
        return RedirectResponse(url="/auth/login")
    return _static_html_response("admin-workers.html")


@app.get("/gallery")
async def gallery_page(request: Request, db: AsyncSession = Depends(get_db)):
    """Serve Gallery page"""
    response = _static_html_response("gallery.html")
    # SEO (2026-10-11): the first page of cards is in the server HTML, so crawlers reach the task pages
    # without JS. The same /api/gallery query (site_mode filters included); the page's JS replaces it.
    try:
        import seo_social
        from database import Task as _SeoTask

        rig = (request.query_params.get("rig_type") or "all").strip().lower()
        page = await api_get_gallery(request=request, page=1, per_page=24, sort="date", rig_type=rig,
                                     author=None, user=None, db=db)
        ids = [it.task_id for it in page.items]
        titles = {}
        if ids:
            rows = await db.execute(select(_SeoTask.id, _SeoTask.poster_llm_title).where(_SeoTask.id.in_(ids)))
            titles = {tid: (title or "").strip() for tid, title in rows.all() if (title or "").strip()}
        cards = seo_social.gallery_cards_html(page.items, titles)
        body = response.body.decode("utf-8")
        new_body, n = re.subn(
            r'(<div id="gallery-grid"[^>]*>)\s*<div class="card"[^>]*>[^<]*</div>',
            lambda m: m.group(1) + "\n" + cards, body, count=1)
        if n and cards:
            response = HTMLResponse(content=new_body)
    except Exception as exc:
        print(f"[seo] gallery cards: {type(exc).__name__}: {exc}")
    return response


@app.get("/dashboard")
async def dashboard_page():
    """User dashboard: notification settings."""
    return _static_html_response("dashboard.html")


@app.get("/guides")
async def guides_page():
    """Serve Guides page"""
    return _static_html_response("guides.html")


@app.get("/buy-credits")
async def buy_credits_page():
    """Serve Buy Credits page"""
    return _static_html_response("buy-credits.html")


@app.get("/blender-plugin")
async def blender_plugin_page():
    """Native Blender plugin landing page."""
    return _static_html_response("blender-plugin.html")


@app.get("/animal-rig")
async def animal_rig_page():
    """AutoRig V2 animal and non-humanoid rigging landing page."""
    return _static_html_response("animal-rig.html")


@app.get("/vision")
async def vision_page():
    """Image understanding playground served by the farm's own GPUs."""
    return _static_html_response("vision.html")


@app.get("/text2text")
async def text2text_page():
    """Text prompt playground served by the farm's own GPUs."""
    return _static_html_response("text2text.html")


@app.get("/text")
async def text_page():
    """Canonical path for the text service; /text2text is the older name."""
    return _static_html_response("text2text.html")


@app.get("/image")
async def image_page():
    """Prompt to picture, rendered on the farm."""
    return _static_html_response("image.html")


@app.get("/video")
async def video_page():
    """A frame animated into a clip on the farm."""
    return _static_html_response("video.html")


@app.get("/3dmodel")
async def model3d_page():
    """A picture turned into geometry by the farm's own Hunyuan3D."""
    return _static_html_response("3dmodel.html")


@app.get("/system_prompts")
async def system_prompts_page():
    """Every system prompt of the graphs and the server's own rules, edited live."""
    return _static_html_response("system_prompts.html")


@app.get("/queue")
async def queue_page():
    """Every finished render of this device, a page at a time, made for a phone."""
    return _static_html_response("queue.html")


@app.get("/nodes")
async def nodes_page():
    """Wire the services together and render the whole composition at once."""
    return _static_html_response("nodes.html")


@app.get("/workflows")
async def workflows_page():
    """Every saved composition at once, with what went in and what came out."""
    return _static_html_response("workflows.html")


@app.get("/models")
async def models_page():
    """Which computer can run which pipeline, and what it took in a day."""
    return _static_html_response("models.html")


@app.get("/lora")
async def lora_page():
    """The farm's LoRA manager: install from a Civitai link, see every box."""
    return _static_html_response("lora.html")


@app.get("/avatars")
async def avatars_page():
    return _static_html_response("avatars.html")


@app.get("/rig-animals", include_in_schema=False)
async def redirect_rig_animals_page():
    return RedirectResponse(url="/animal-rig", status_code=301)


@app.get("/animal-rig-animation", include_in_schema=False)
async def redirect_animal_rig_animation_page():
    return RedirectResponse(url="/animal-rig", status_code=301)


@app.get("/developers")
async def developers_page():
    """API documentation and key management for developers."""
    return _static_html_response("developers.html")


@app.get("/payment/success")
async def payment_success_page():
    """Serve payment success info page (no credit logic here)."""
    return _static_html_response("payment-success.html")


# =============================================================================
# SEO Landing Pages
# =============================================================================

# Format-specific pages
@app.get("/glb-auto-rig")
async def glb_auto_rig_page():
    """GLB auto-rigging landing page"""
    return _static_html_response("glb-auto-rig.html")


@app.get("/fbx-auto-rig")
async def fbx_auto_rig_page():
    """FBX auto-rigging landing page"""
    return _static_html_response("fbx-auto-rig.html")


@app.get("/obj-auto-rig")
async def obj_auto_rig_page():
    """OBJ auto-rigging landing page"""
    return _static_html_response("obj-auto-rig.html")


# Info pages
@app.get("/how-it-works")
async def how_it_works_page():
    """How it works page"""
    return _static_html_response("how-it-works.html")


@app.get("/faq")
async def faq_page():
    """FAQ page"""
    return _static_html_response("faq.html")


@app.get("/terms")
async def terms_of_use_page():
    """Terms of Use (website)."""
    return _static_html_response("terms-of-use.html")


@app.get("/user-agreement")
async def user_agreement_page():
    """User Agreement (content license, previews, promotional use)."""
    return _static_html_response("user-agreement.html")


@app.get("/guides")
async def guides_page():
    """Guides page"""
    return _static_html_response("guides.html")


@app.get("/t-pose-rig")
async def t_pose_rig_page():
    """T-pose rig page"""
    return _static_html_response("t-pose-rig.html")


# Mixamo alternative pages (4 languages)
@app.get("/mixamo-alternative")
async def mixamo_alternative_page():
    return _static_html_response("mixamo-alternative.html")


@app.get("/mixamo-alternative-ru")
async def mixamo_alternative_ru_page():
    return _static_html_response("mixamo-alternative-ru.html")


@app.get("/mixamo-alternative-zh")
async def mixamo_alternative_zh_page():
    return _static_html_response("mixamo-alternative-zh.html")


@app.get("/mixamo-alternative-hi")
async def mixamo_alternative_hi_page():
    return _static_html_response("mixamo-alternative-hi.html")


# Rig GLB for Unity pages (4 languages)
@app.get("/rig-glb-unity")
async def rig_glb_unity_page():
    return _static_html_response("rig-glb-unity.html")


@app.get("/rig-glb-unity-ru")
async def rig_glb_unity_ru_page():
    return _static_html_response("rig-glb-unity-ru.html")


@app.get("/rig-glb-unity-zh")
async def rig_glb_unity_zh_page():
    return _static_html_response("rig-glb-unity-zh.html")


@app.get("/rig-glb-unity-hi")
async def rig_glb_unity_hi_page():
    return _static_html_response("rig-glb-unity-hi.html")


# Rig FBX for Unreal pages (4 languages)
@app.get("/rig-fbx-unreal")
async def rig_fbx_unreal_page():
    return _static_html_response("rig-fbx-unreal.html")


@app.get("/rig-fbx-unreal-ru")
async def rig_fbx_unreal_ru_page():
    return _static_html_response("rig-fbx-unreal-ru.html")


@app.get("/rig-fbx-unreal-zh")
async def rig_fbx_unreal_zh_page():
    return _static_html_response("rig-fbx-unreal-zh.html")


@app.get("/rig-fbx-unreal-hi")
async def rig_fbx_unreal_hi_page():
    return _static_html_response("rig-fbx-unreal-hi.html")


# GLB vs FBX comparison pages (4 languages)
@app.get("/glb-vs-fbx")
async def glb_vs_fbx_page():
    return _static_html_response("glb-vs-fbx.html")


@app.get("/glb-vs-fbx-ru")
async def glb_vs_fbx_ru_page():
    return _static_html_response("glb-vs-fbx-ru.html")


@app.get("/glb-vs-fbx-zh")
async def glb_vs_fbx_zh_page():
    return _static_html_response("glb-vs-fbx-zh.html")


@app.get("/glb-vs-fbx-hi")
async def glb_vs_fbx_hi_page():
    return _static_html_response("glb-vs-fbx-hi.html")


# T-pose vs A-pose comparison pages (4 languages)
@app.get("/t-pose-vs-a-pose")
async def t_pose_vs_a_pose_page():
    return _static_html_response("t-pose-vs-a-pose.html")


@app.get("/t-pose-vs-a-pose-ru")
async def t_pose_vs_a_pose_ru_page():
    return _static_html_response("t-pose-vs-a-pose-ru.html")


@app.get("/t-pose-vs-a-pose-zh")
async def t_pose_vs_a_pose_zh_page():
    return _static_html_response("t-pose-vs-a-pose-zh.html")


@app.get("/t-pose-vs-a-pose-hi")
async def t_pose_vs_a_pose_hi_page():
    return _static_html_response("t-pose-vs-a-pose-hi.html")


# Animation retargeting pages (4 languages)
@app.get("/animation-retargeting")
async def animation_retargeting_page():
    return _static_html_response("animation-retargeting.html")


@app.get("/animation-retargeting-ru")
async def animation_retargeting_ru_page():
    return _static_html_response("animation-retargeting-ru.html")


@app.get("/animation-retargeting-zh")
async def animation_retargeting_zh_page():
    return _static_html_response("animation-retargeting-zh.html")


@app.get("/animation-retargeting-hi")
async def animation_retargeting_hi_page():
    return _static_html_response("animation-retargeting-hi.html")


@app.get("/face-rig-animation")
async def face_rig_animation_page():
    return _static_html_response("face-rig-animation.html")


@app.get("/face-rig-animation-ru")
async def face_rig_animation_ru_page():
    return _static_html_response("face-rig-animation-ru.html")


@app.get("/face-rig-animation-zh")
async def face_rig_animation_zh_page():
    return _static_html_response("face-rig-animation-zh.html")


@app.get("/face-rig-animation-hi")
async def face_rig_animation_hi_page():
    return _static_html_response("face-rig-animation-hi.html")


# Auto-rig OBJ pages (4 languages)
@app.get("/auto-rig-obj")
async def auto_rig_obj_page():
    return _static_html_response("auto-rig-obj.html")


@app.get("/auto-rig-obj-ru")
async def auto_rig_obj_ru_page():
    return _static_html_response("auto-rig-obj-ru.html")


@app.get("/auto-rig-obj-zh")
async def auto_rig_obj_zh_page():
    return _static_html_response("auto-rig-obj-zh.html")


@app.get("/auto-rig-obj-hi")
async def auto_rig_obj_hi_page():
    return _static_html_response("auto-rig-obj-hi.html")


# Image -> rigged 3D character article (4 languages)
@app.get("/image-to-rigged-3d-character")
async def image_to_rigged_3d_character_page():
    return _static_html_response("image-to-rigged-3d-character.html")


@app.get("/image-to-rigged-3d-character-ru")
async def image_to_rigged_3d_character_ru_page():
    return _static_html_response("image-to-rigged-3d-character-ru.html")


@app.get("/image-to-rigged-3d-character-zh")
async def image_to_rigged_3d_character_zh_page():
    return _static_html_response("image-to-rigged-3d-character-zh.html")


@app.get("/image-to-rigged-3d-character-hi")
async def image_to_rigged_3d_character_hi_page():
    return _static_html_response("image-to-rigged-3d-character-hi.html")


def _make_rig_article_endpoint(rig_key: str, lang: str):
    async def rig_article_endpoint(db: AsyncSession = Depends(get_db)):
        return await _rig_article_response(rig_key, lang, db)

    rig_article_endpoint.__name__ = f"{rig_key}_auto_rig_{lang}_page"
    return rig_article_endpoint


for _rig_key in GALLERY_RIG_TYPES:
    for _lang in RIG_ARTICLE_LANGS:
        app.add_api_route(
            _rig_article_path(_rig_key, _lang),
            _make_rig_article_endpoint(_rig_key, _lang),
            methods=["GET", "HEAD"],
            response_class=HTMLResponse,
            include_in_schema=False,
        )


# Sitemap and robots.txt
@app.head("/sitemap.xml")
@app.get("/sitemap.xml")
async def sitemap_index(db: AsyncSession = Depends(get_db)):
    """
    Sitemap index: static marketing pages + SEO-gated public task urlsets by part.
    """
    from seo_gallery import (
        build_sitemap_index_xml,
        gallery_sitemap_index_part_count,
        video_sitemap_entry_count,
    )

    base = (APP_URL or "https://autorig.online").rstrip("/")
    child_locs: List[Tuple[str, Optional[datetime]]] = [(f"{base}/sitemap/pages.xml", None)]
    n_parts = await gallery_sitemap_index_part_count(db)
    for p in range(n_parts):
        child_locs.append((f"{base}/sitemap/gallery/part/{p}.xml", None))
    n_video_entries = await video_sitemap_entry_count(db)
    if n_video_entries > 0:
        child_locs.append((f"{base}/sitemap/videos.xml", None))
    xml = build_sitemap_index_xml(base, child_locs)
    return Response(content=xml, media_type="application/xml; charset=utf-8")


@app.head("/sitemap/pages.xml")
@app.get("/sitemap/pages.xml")
async def sitemap_pages():
    """Marketing / guide urlset (was static/sitemap.xml)."""
    # SEO (2026-10-11): read the live release like _static_html_response, so a live_static put of the
    # sitemap is served at once (STATIC_DIR is pinned to the release the process started in).
    live_static = Path("/srv/autorig/current/autorig-online/static")
    root = live_static if (live_static / "sitemap-pages.xml").is_file() else STATIC_DIR
    path = root / "sitemap-pages.xml"
    if not path.is_file():
        return FileResponse(
            str(root / "sitemap.xml"),
            media_type="application/xml",
        )
    return FileResponse(str(path), media_type="application/xml")


@app.head("/sitemap-mirror.xml")
@app.get("/sitemap-mirror.xml")
async def sitemap_mirror(db: AsyncSession = Depends(get_db)):
    """
    Mirror sitemap index from the latest daily refresh (`backend/scripts/daily_sitemap_refresh.py`).
    Falls back to live /sitemap.xml when mirror file is absent.
    """
    mirror_path = BASE_DIR / "backend" / "data" / "sitemap_generated" / "sitemap.xml"
    if mirror_path.is_file():
        return FileResponse(str(mirror_path), media_type="application/xml; charset=utf-8")
    return await sitemap_index(db)


@app.head("/sitemap/gallery/part/{part}.xml")
@app.get("/sitemap/gallery/part/{part}.xml")
async def sitemap_gallery_indexing_part(part: int, db: AsyncSession = Depends(get_db)):
    """Chunk (max 50) of SEO-gated public /task?id={task_id} URLs."""
    from seo_gallery import build_urlset_xml, gallery_sitemap_urls_for_indexing_part

    if part < 0:
        raise HTTPException(status_code=404, detail="Invalid sitemap chunk")
    base = (APP_URL or "https://autorig.online").rstrip("/")
    urls = await gallery_sitemap_urls_for_indexing_part(db, part)
    if not urls:
        raise HTTPException(status_code=404, detail="Empty sitemap chunk")
    xml = build_urlset_xml(base, urls, changefreq="daily", priority="0.75")
    return Response(content=xml, media_type="application/xml; charset=utf-8")


@app.head("/sitemap/gallery/all/part/{part}.xml")
@app.get("/sitemap/gallery/all/part/{part}.xml")
async def sitemap_gallery_public_part(part: int, db: AsyncSession = Depends(get_db)):
    """Diagnostic full public chunk (max 50) of /task?id={task_id} URLs, without SEO gate."""
    from seo_gallery import build_urlset_xml, gallery_sitemap_urls_for_all_part

    if part < 0:
        raise HTTPException(status_code=404, detail="Invalid sitemap chunk")
    base = (APP_URL or "https://autorig.online").rstrip("/")
    urls = await gallery_sitemap_urls_for_all_part(db, part)
    if not urls:
        raise HTTPException(status_code=404, detail="Empty sitemap chunk")
    xml = build_urlset_xml(base, urls, changefreq="daily", priority="0.45")
    return Response(content=xml, media_type="application/xml; charset=utf-8")


@app.head("/sitemap/gallery/indexing/part/{part}.xml")
@app.get("/sitemap/gallery/indexing/part/{part}.xml")
async def sitemap_gallery_indexing_part_only(part: int, db: AsyncSession = Depends(get_db)):
    """SEO-gated chunk (max 50) of /task?id={task_id} URLs."""
    from seo_gallery import build_urlset_xml, gallery_sitemap_urls_for_indexing_part

    if part < 0:
        raise HTTPException(status_code=404, detail="Invalid sitemap chunk")
    base = (APP_URL or "https://autorig.online").rstrip("/")
    urls = await gallery_sitemap_urls_for_indexing_part(db, part)
    if not urls:
        raise HTTPException(status_code=404, detail="Empty sitemap chunk")
    xml = build_urlset_xml(base, urls, changefreq="daily", priority="0.75")
    return Response(content=xml, media_type="application/xml; charset=utf-8")


@app.head("/sitemap/videos.xml")
@app.get("/sitemap/videos.xml")
async def sitemap_videos(db: AsyncSession = Depends(get_db)):
    """Google Video sitemap for public model pages with uploaded YouTube previews."""
    from seo_gallery import build_video_sitemap_xml, video_sitemap_entries

    base = (APP_URL or "https://autorig.online").rstrip("/")
    entries = await video_sitemap_entries(db)
    if not entries:
        raise HTTPException(status_code=404, detail="Empty video sitemap")
    xml = build_video_sitemap_xml(base, entries)
    return Response(content=xml, media_type="application/xml; charset=utf-8")


@app.get("/robots.txt")
async def robots():
    """Serve robots.txt for crawlers"""
    return FileResponse(
        str(STATIC_DIR / "robots.txt"),
        media_type="text/plain"
    )


# Search engine verification files
INDEXNOW_KEY = "793f81f63218433f87e43c0afd353c14"
INDEXNOW_KEY_FILE = f"{INDEXNOW_KEY}.txt"


@app.head(f"/{INDEXNOW_KEY_FILE}")
@app.get(f"/{INDEXNOW_KEY_FILE}")
async def indexnow_key_file():
    """Serve the IndexNow API key from the site root."""
    return FileResponse(
        str(STATIC_DIR / INDEXNOW_KEY_FILE),
        media_type="text/plain",
    )


@app.get("/yandex_7bb48a0ce446816a.html")
async def yandex_verification():
    """Yandex Webmaster verification file"""
    return FileResponse(str(STATIC_DIR / "yandex_7bb48a0ce446816a.html"))


@app.get("/BingSiteAuth.xml")
async def bing_verification():
    """Bing Webmaster verification file"""
    return FileResponse(
        str(STATIC_DIR / "BingSiteAuth.xml"),
        media_type="application/xml"
    )


# =============================================================================
# Scene API (Multi-model 3D scenes)
# =============================================================================

@app.post("/api/scene", response_model=SceneResponse)
async def create_scene(
    request: SceneCreateRequest,
    req: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Create a new scene from one or two tasks"""
    anon_id = _effective_anon_id(req)
    if user:
        owner_type = "user"
        owner_id = user.email
    elif anon_id:
        owner_type = "anon"
        owner_id = anon_id
    else:
        raise HTTPException(status_code=401, detail="Authentication required")
    
    # Verify base task exists and get its data
    from database import Task
    base_task = await db.execute(select(Task).where(Task.id == request.base_task_id))
    base_task = base_task.scalar_one_or_none()
    if not base_task:
        raise HTTPException(status_code=404, detail="Base task not found")
    
    # Build task list
    task_ids = [request.base_task_id]
    transforms = {
        request.base_task_id: {"position": [0, 0, 0], "rotation": [0, 0, 0], "scale": [1, 1, 1]}
    }
    
    # Add second task if provided
    if request.add_task_id:
        add_task = await db.execute(select(Task).where(Task.id == request.add_task_id))
        add_task = add_task.scalar_one_or_none()
        if not add_task:
            raise HTTPException(status_code=404, detail="Additional task not found")
        task_ids.append(request.add_task_id)
        transforms[request.add_task_id] = {"position": [2, 0, 0], "rotation": [0, 0, 0], "scale": [1, 1, 1]}
    
    # Create scene
    scene_id = str(uuid.uuid4())
    scene = Scene(
        id=scene_id,
        owner_type=owner_type,
        owner_id=owner_id,
        name=request.name,
    )
    scene.task_ids = task_ids
    scene.transforms = transforms
    scene.hierarchy = {}
    
    db.add(scene)
    await db.commit()
    await db.refresh(scene)
    
    # Build response with model info
    models = []
    for tid in task_ids:
        task = await db.execute(select(Task).where(Task.id == tid))
        task = task.scalar_one_or_none()
        if task:
            models.append(SceneModelInfo(
                task_id=tid,
                input_url=task.input_url,
                glb_url=f"/api/task/{tid}/prepared.glb" if task.status == "done" else None,
                transform=TransformData(**transforms.get(tid, {}))
            ))
    
    return SceneResponse(
        scene_id=scene.id,
        name=scene.name,
        task_ids=scene.task_ids,
        transforms=scene.transforms,
        hierarchy=scene.hierarchy,
        models=models,
        is_public=scene.is_public,
        like_count=scene.like_count,
        liked_by_me=False,
        owner_type=scene.owner_type,
        owner_id="user" if scene.owner_type == "user" else "anon",      # never the e-mail / anon_id (2026-10-11)
        created_at=scene.created_at,
        updated_at=scene.updated_at
    )


@app.get("/api/scene/{scene_id}", response_model=SceneResponse)
async def get_scene(
    scene_id: str,
    req: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Get scene data"""
    scene = await db.execute(select(Scene).where(Scene.id == scene_id))
    scene = scene.scalar_one_or_none()
    if not scene:
        raise HTTPException(status_code=404, detail="Scene not found")
    
    # Check ownership for private scenes
    anon_id = _effective_anon_id(req)
    
    is_owner = False
    if scene.owner_type == "user" and user and user.email == scene.owner_id:
        is_owner = True
    elif scene.owner_type == "anon" and anon_id == scene.owner_id:
        is_owner = True
    
    if not scene.is_public and not is_owner:
        raise HTTPException(status_code=403, detail="Access denied")
    
    # Check if user liked this scene
    liked_by_me = False
    if user:
        like = await db.execute(
            select(SceneLike).where(
                SceneLike.scene_id == scene_id,
                SceneLike.user_email == user.email
            )
        )
        liked_by_me = like.scalar_one_or_none() is not None
    
    # Build model info
    from database import Task
    models = []
    transforms = scene.transforms
    for tid in scene.task_ids:
        task = await db.execute(select(Task).where(Task.id == tid))
        task = task.scalar_one_or_none()
        if task:
            models.append(SceneModelInfo(
                task_id=tid,
                input_url=task.input_url,
                glb_url=f"/api/task/{tid}/prepared.glb" if task.status == "done" else None,
                transform=TransformData(**transforms.get(tid, {}))
            ))
    
    return SceneResponse(
        scene_id=scene.id,
        name=scene.name,
        task_ids=scene.task_ids,
        transforms=scene.transforms,
        hierarchy=scene.hierarchy,
        models=models,
        is_public=scene.is_public,
        like_count=scene.like_count,
        liked_by_me=liked_by_me,
        owner_type=scene.owner_type,
        owner_id="user" if scene.owner_type == "user" else "anon",      # never the e-mail / anon_id (2026-10-11)
        created_at=scene.created_at,
        updated_at=scene.updated_at
    )


@app.put("/api/scene/{scene_id}", response_model=SceneResponse)
async def update_scene(
    scene_id: str,
    request: SceneUpdateRequest,
    req: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Update scene transforms, hierarchy, or metadata"""
    scene = await db.execute(select(Scene).where(Scene.id == scene_id))
    scene = scene.scalar_one_or_none()
    if not scene:
        raise HTTPException(status_code=404, detail="Scene not found")
    
    # Check ownership
    anon_id = _effective_anon_id(req)
    
    is_owner = False
    if scene.owner_type == "user" and user and user.email == scene.owner_id:
        is_owner = True
    elif scene.owner_type == "anon" and anon_id == scene.owner_id:
        is_owner = True
    
    if not is_owner:
        raise HTTPException(status_code=403, detail="Only scene owner can update")
    
    # Update fields
    if request.transforms is not None:
        scene.transforms = request.transforms
    if request.hierarchy is not None:
        scene.hierarchy = request.hierarchy
    if request.name is not None:
        scene.name = request.name
    if request.is_public is not None:
        scene.is_public = request.is_public
    
    scene.updated_at = datetime.utcnow()
    await db.commit()
    await db.refresh(scene)
    
    # Build model info
    from database import Task
    models = []
    transforms = scene.transforms
    for tid in scene.task_ids:
        task = await db.execute(select(Task).where(Task.id == tid))
        task = task.scalar_one_or_none()
        if task:
            models.append(SceneModelInfo(
                task_id=tid,
                input_url=task.input_url,
                glb_url=f"/api/task/{tid}/prepared.glb" if task.status == "done" else None,
                transform=TransformData(**transforms.get(tid, {}))
            ))
    
    return SceneResponse(
        scene_id=scene.id,
        name=scene.name,
        task_ids=scene.task_ids,
        transforms=scene.transforms,
        hierarchy=scene.hierarchy,
        models=models,
        is_public=scene.is_public,
        like_count=scene.like_count,
        liked_by_me=False,
        owner_type=scene.owner_type,
        owner_id="user" if scene.owner_type == "user" else "anon",      # never the e-mail / anon_id (2026-10-11)
        created_at=scene.created_at,
        updated_at=scene.updated_at
    )


@app.post("/api/scene/{scene_id}/add", response_model=SceneResponse)
async def add_model_to_scene(
    scene_id: str,
    request: SceneAddModelRequest,
    req: Request,
    user: Optional[User] = Depends(get_current_user),
    db: AsyncSession = Depends(get_db)
):
    """Add a model to an existing scene"""
    scene = await db.execute(select(Scene).where(Scene.id == scene_id))
    scene = scene.scalar_one_or_none()
    if not scene:
        raise HTTPException(status_code=404, detail="Scene not found")
    
    # Check ownership
    anon_id = _effective_anon_id(req)
    
    is_owner = False
    if scene.owner_type == "user" and user and user.email == scene.owner_id:
        is_owner = True
    elif scene.owner_type == "anon" and anon_id == scene.owner_id:
        is_owner = True
    
    if not is_owner:
        raise HTTPException(status_code=403, detail="Only scene owner can add models")
    
    # Verify task exists
    from database import Task
    task = await db.execute(select(Task).where(Task.id == request.task_id))
    task = task.scalar_one_or_none()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    # Add to scene
    task_ids = scene.task_ids
    if request.task_id in task_ids:
        raise HTTPException(status_code=400, detail="Task already in scene")
    
    task_ids.append(request.task_id)
    scene.task_ids = task_ids
    
    # Add transform


# --- image -> model -> rig ---------------------------------------------------
# Registered last so it binds the same dependencies every other route uses,
# without generation_api having to import main (which imports it back).
try:
    from generation_api import register_generation_routes

    register_generation_routes(
        app,
        {
            "get_current_user": get_current_user,
            "get_db": get_db,
            "upload_dir": UPLOAD_DIR,
            "app_url": APP_URL,
            "create_conversion_task": create_conversion_task,
        },
    )
    print("[Generation] image-to-rig routes registered")
except Exception as _gen_routes_error:  # never take the API down over one feature
    print(f"[Generation] route registration failed: {_gen_routes_error}")


# --- user language (Localization V3, 2026-10-10) -------------------------------
# GET/POST /api/me/language, /api/language(/resolve), /<lang>/ page URLs and
# server-side page localization. See user_language.py.
try:
    from user_language import install as _install_user_language

    _install_user_language(
        app, get_db=get_db, get_current_user=get_current_user, get_anon_session=get_anon_session,
    )
except Exception as _i18n_error:  # never take the API down over one feature
    print(f"[i18n] user language not installed: {_i18n_error}")


# --- site_mode (NSFW split, 2026-10-11) -----------------------------------------
# Host-based site modes: autorig.online stays SFW, the adult domain is gated
# (Google sign-in + 18+ consent + geo). See site_mode.py.
try:
    import site_mode as _site_mode_module

    async def _site_mode_api_key_user(request, db):
        _user, _anon = await resolve_api_key_identity(request, db)
        return _user

    _site_mode_module.install(
        app, require_admin=require_admin, is_admin_email=is_admin_email,
        api_key_user=_site_mode_api_key_user, layout=_inject_static_layout,
    )
except Exception as _site_mode_error:  # the main site never goes down over this; nginx gates the adult host
    print(f"[site-mode] not installed: {_site_mode_error}")
