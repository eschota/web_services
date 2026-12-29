"""Pydantic models mirroring the C# NoDeadLineWebServer render API (Render.cs)."""
from __future__ import annotations

import time
import uuid
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, field_validator


class LoraStackItem(BaseModel):
    """One LoRA in a stack. The name is a file the worker loads off its own
    disk, so it is restricted to a plain relative file name."""

    name: str
    strength_model: float = 1.0
    strength_clip: float = 1.0

    @field_validator("name")
    @classmethod
    def _safe_name(cls, v: str) -> str:
        v = str(v or "").strip()
        if (not v or len(v) > 255 or ".." in v or v.startswith(("/", "\\"))
                or ":" in v or not v.lower().endswith((".safetensors", ".pt", ".ckpt"))):
            raise ValueError(f"'{v}' is not a LoRA file name")
        return v

    @field_validator("strength_model", "strength_clip")
    @classmethod
    def _bounded_strength(cls, v: float) -> float:
        v = float(v)
        if not -4.0 <= v <= 4.0:
            raise ValueError("LoRA strength must be within -4..4")
        return v


class RenderPrompt(BaseModel):
    """Port of C# RenderPrompt (Render.cs:1061)."""

    prompt: str = ""
    # Wan-Animate-2 keeps driver motion text separate from target appearance.
    pose_prompt: str = ""
    negative_prompt: str = ""
    image_url: str = ""
    image_url_end: str = ""
    control_video_url: str = ""
    # A clip whose last `video_prefix_frames` frames (and their sound) are
    # anchored at the start of the video, so it continues that clip (MiniMax
    # H3 clip guide). Empty = no prefix, the template's prefix branch is pruned.
    video_prefix_url: str = ""
    video_prefix_frames: int = 22
    # Optional second pass for a horizontal profile-to-plan roll. The ID
    # identifies an existing, completed H3 take with the same two endpoints.
    h3_roll_source_id: str = Field(default="", max_length=36)
    # Ordered FLUX.2 reference inputs. Avatar requests put the canonical
    # identity image first, an optional detail/second identity view next, and
    # the scene/composition reference last. The order is meaningful to the
    # prompt ("image 1", "image 2", ...), so it must survive persistence.
    reference_image_urls: List[str] = Field(default_factory=list)
    # Qwen-Image 2.1 edit: influence 0..1 of each reference, in the same order
    # (missing = 1). See multiref.inject_qwen21_references.
    reference_strengths: List[float] = Field(default_factory=list)
    type: str = ""
    work_flow: str = ""
    main_size_width: int = 0
    main_size_height: int = 0
    aspect_ratio: float = 0
    frame_count: int = 60
    # Delivered frame rate of a video (templating $fps); 24 is the product default.
    fps: int = 24
    noise_seed: int = 0
    steps: int = 0
    cfg: Optional[float] = None
    clip_skip: Optional[int] = None
    sampler: str = ""
    scheduler: str = ""
    control_strength: float = 0.8
    control_start: float = 0.0
    control_end: float = 1.0
    creativity: float = 0
    # Which model file to load. Empty leaves the workflow's own choice,
    # which is what every request did before these existed.
    checkpoint: str = ""
    # Which ESRGAN-family file the super-resolution templates load. Separate
    # from `checkpoint`, which names a diffusion model and would be applied to
    # the refinement pass instead.
    upscale_model: str = ""
    lora: str = ""
    lora_strength: float = 0
    # An ordered LoRA stack applied after `lora`, first entry nearest the
    # model loader. Each entry is {name, strength_model, strength_clip}; the
    # public API has already resolved names against the catalogue.
    loras: List["LoraStackItem"] = Field(default_factory=list)
    user_name: str = "default_user"
    # "autorig": an AutoRig task (owner 2026-10-15: priority on worker-4090); set by
    # the MT farm client / the AutoRig backend paths through ai_graph_context.
    # "mplus": an M+ task (2026-11-06, top tier), only with a valid X-Priority-Key.
    priority_class: str = ""
    render_mode: str = ""
    # Music (renderfin.music): clip length in seconds; 0 = the default 30 s.
    audio_seconds: float = 0
    # Which node of which saved /nodes graph asked for this (2026-09-28), the
    # node's signature at submit time (computed by the site from the stored
    # graph) and the Render press that sent it. Empty for anything that is
    # not a graph node. A save whose node no longer matches stands the task
    # down while it is still queued; see RenderQueue.cancel_stale_for_graph.
    graph_id: str = ""
    node_id: str = ""
    node_signature: str = ""
    submit_session: str = ""
    # The text behind node_signature (what the site hashed), kept so a later
    # "node changed" cancel can say what changed (journal), never compared.
    node_identity: str = ""

    @field_validator("fps")
    @classmethod
    def _clamp_fps(cls, v: int) -> int:
        return max(8, min(60, int(v or 24)))

    @field_validator("frame_count")
    @classmethod
    def _clamp_frame_count(cls, v: int) -> int:
        return max(0, min(400, int(v or 0)))

    @field_validator("video_prefix_frames")
    @classmethod
    def _clamp_prefix_frames(cls, v: int) -> int:
        # The H3 clip guide takes 17k+5 frames; renderfin snaps down to that grid.
        return max(5, min(124, int(v or 22)))

    @field_validator("reference_image_urls", mode="before")
    @classmethod
    def _bounded_reference_image_urls(cls, value: Any) -> List[str]:
        if value is None:
            return []
        if not isinstance(value, (list, tuple)):
            raise ValueError("reference_image_urls must be a list")
        if len(value) > 4:
            raise ValueError("reference_image_urls may contain at most 4 URLs")
        urls: List[str] = []
        for item in value:
            url = str(item or "").strip()
            if not url or len(url) > 4096:
                raise ValueError("reference image URL must be 1 to 4096 characters")
            urls.append(url)
        return urls

    @field_validator("loras", mode="before")
    @classmethod
    def _bounded_loras(cls, value: Any) -> Any:
        if value is None:
            return []
        if not isinstance(value, (list, tuple)):
            raise ValueError("loras must be a list")
        if len(value) > 8:
            raise ValueError("at most 8 LoRAs can be stacked")
        return value

    @field_validator("user_name")
    @classmethod
    def _safe_user_name(cls, v: str) -> str:
        v = (v or "").strip() or "default_user"
        # path-safety: user_name becomes a directory under render/
        cleaned = "".join(c for c in v if c.isalnum() or c in "-_.")
        if not cleaned.strip("."):
            return "default_user"
        return cleaned


class RenderServer(BaseModel):
    """Port of C# RenderServer (Render.cs:755). Doubles as the registration body."""

    render_server_name: str = ""
    render_server_url: str = ""
    gpu_name: str = ""
    status: str = "offline"
    available_workflows: List[str] = Field(default_factory=list)
    workflow_overrides: Dict[str, str] = Field(default_factory=dict)
    queue_size: int = 0
    current_render_task: Optional[str] = None
    average_render_time: float = 0
    render_operation: Optional[str] = None  # add_server | delete_server | info | set_status
    basic_auth: bool = False
    date_update: Optional[str] = None
    online_since_utc: Optional[str] = None
    # Shared-GPU admission identity. External Comfy nodes remain unmanaged and
    # are never preempted by the central broker.
    managed_workload: bool = False
    node_id_string: str = ""
    physical_resource_id_string: str = ""
    full_converter_bool: bool = False
    ai_capable_bool: bool = False
    reserve_role_string: str = "shared"
    arbiter_online_bool: bool = False
    arbiter_accepting_ai_vision_bool: bool = False
    managed_comfy_artifact_spool_required_bool: bool = False
    managed_comfy_artifact_spool_ready_bool: bool = False
    managed_comfy_artifact_spool_protocol_string: str = ""
    managed_comfy_central_control_ready_bool: bool = False
    # Set only after an authenticated converter status probe matches the exact
    # machine_* identity and role pinned in deployment configuration.
    workload_identity_verified_bool: bool = False


TASK_PENDING = "Pending"
TASK_RENDERING = "Rendering"
TASK_DONE = "Done"
TASK_ERROR = "Error"


class RenderTask(BaseModel):
    """Internal queue item persisted to sqlite."""

    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    prompt: RenderPrompt
    workflow: str = ""          # scheduling token (e.g. gen_image.json)
    workflow_file: str = ""     # actual template file resolved from prompt.type
    output_ext: str = ".png"
    status: str = TASK_PENDING
    server_name: str = ""
    comfy_prompt_id: str = ""
    output_url: str = ""
    output_path: str = ""
    extra_outputs: Dict[str, str] = Field(default_factory=dict)  # e.g. isolated -> path/url
    error: str = ""
    submit_failures: int = 0
    input_retry_at: float = 0.0
    created_at: float = Field(default_factory=time.time)
    started_at: float = 0
    finished_at: float = 0
    queue_class: str = "interactive"
    logical_owner_task_id: str = ""
    workload_class: str = "comfy"
    workload_request_id: str = Field(default_factory=lambda: f"rf_{uuid.uuid4().hex}")
    workload_lease_id: str = ""
    workload_physical_resource_id: str = ""
    workload_node_id: str = ""
    workload_lease_state: str = "waiting"
    workload_heartbeat_at: float = 0
    managed_prompt: bool = False
    host_comfy_registered: bool = False
    retired_comfy_prompt_ids: List[str] = Field(default_factory=list)
    artifact_sha256: str = ""
    # Durable managed-Comfy artifact handoff.  The host spool is singular for
    # one exact (prompt, logical task, lease, request) identity.  T-pose's
    # isolated companion is therefore persisted centrally before the FULL
    # primary is staged/detached on the host.
    managed_comfy_artifact_spool_state: str = ""
    managed_comfy_artifact_relative_path_string: str = ""
    managed_comfy_artifact_size_int: int = 0
    managed_comfy_artifact_spool_protocol_string: str = ""
    managed_comfy_central_persistence_receipt_id_string: str = ""
    managed_comfy_isolated_output_path: str = ""
    managed_comfy_isolated_sha256: str = ""
    managed_comfy_isolated_size_int: int = 0
    # Durable no-progress watchdog state.  Host heartbeat timestamps are not
    # used as progress because Renderfin itself refreshes them; only a changed
    # state/stage/marker, an increased percentage, or a validated host
    # last_progress_at advances this clock.
    managed_comfy_progress_signature: str = ""
    managed_comfy_progress_percent: float = -1.0
    managed_comfy_last_progress_at: float = 0
    managed_comfy_host_stale_at: float = 0
    managed_comfy_watchdog_requested_at: float = 0
    # GPU memory / hang recovery (2026-09-29). How often this task was moved
    # after running out of GPU memory or after its box hung, the boxes it
    # should not go back to while another box can take it, and a short
    # history ("oom@f15") that the final error text names.
    oom_retries: int = 0
    hang_retries: int = 0
    avoid_servers: List[str] = Field(default_factory=list)
    recovery_log: List[str] = Field(default_factory=list)
    # Restart resume (2026-10-11): how often a server restart put this task
    # back in the queue, and the notice its status shows meanwhile.
    restart_resumes: int = 0
    notice: str = ""
    # Tier preemption (2026-11-06): how often a higher tier took this task's
    # box. At RENDERFIN_TIER_PREEMPT_MAX_PER_TASK it is never preempted again
    # and goes first in its tier.
    preemptions: int = 0
    # Upscale 2x (2026-11-07): what the finished clip is - {w, h, fps,
    # fps_string, duration, audio: {codec, channels, sample_rate, bit_rate} or
    # None, audio_source, audio_note?}. Persisted with the row.
    output_meta: Optional[Dict[str, Any]] = None
    # Upscale 2x of a clip in segments (renderfin.upscale_video): the admitted
    # clip's plan, how many pieces it has, how many are enlarged, and what the
    # task is doing now ("splitting the clip", "upscaling segment 3/12", ...).
    upscale_plan: Optional[Dict[str, Any]] = None
    segments_int: int = 0
    segments_done_int: int = 0
    stage_string: str = ""

    def progress_float(self) -> float:
        if self.status == TASK_DONE:
            return 1.0
        if self.segments_int > 0:
            return round(min(1.0, self.segments_done_int / self.segments_int), 4)
        return 0.0

    def public_dict(self) -> Dict[str, Any]:
        from . import priority

        return {
            "tier_string": priority.task_tier(self),
            "preemptions_int": int(self.preemptions or 0),
            "id": self.id,
            "status": self.status,
            "status_string": self.status,
            "workflow": self.workflow,
            "workflow_file": self.workflow_file,
            "render_server_name": self.server_name,
            "prompt_id": self.comfy_prompt_id,
            "output_url": self.output_url,
            "output_url_string": self.output_url,
            "extra_outputs": self.extra_outputs,
            "output_meta": self.output_meta,
            "segments_int": int(self.segments_int or 0),
            "segments_done_int": int(self.segments_done_int or 0),
            # 1-based piece being enlarged now; 0 when none is.
            "segment_index_int": (
                min(self.segments_done_int + 1, self.segments_int)
                if self.segments_int and self.status in (TASK_PENDING, TASK_RENDERING) else 0),
            "progress_float": self.progress_float(),
            "stage_string": self.stage_string or "",
            "error": self.error,
            "error_string": self.error,
            "user_name": self.prompt.user_name,
            "graph_id_string": self.prompt.graph_id,
            "node_id_string": self.prompt.node_id,
            "submit_session_string": self.prompt.submit_session,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "workload_class_string": self.workload_class,
            "workload_lease_state_string": self.workload_lease_state,
            "retries_int": int(self.oom_retries or 0) + int(self.hang_retries or 0),
            "recovery_log_array": list(self.recovery_log or []),
            "restart_resumes_int": int(self.restart_resumes or 0),
            "notice_string": self.notice or "",
        }


class SentMessage(BaseModel):
    """One Telegram message this pipeline put in a chat.

    The timestamp is not decoration: a bot may only delete its own message
    while it is under 48h old, so an id without a send time cannot be filtered
    before the API call and every sweep would retry ids that can never go.
    """

    id: int
    at: float = Field(default_factory=time.time)
    # which delivery put it there, so a card can be removed once the moment it
    # belonged to has passed (the chosen variant, a failure that was retried)
    kind: str = ""


CHARGEN_STAGE_PROMPT = "prompt"
CHARGEN_STAGE_FLUX = "flux_render"
CHARGEN_STAGE_AWAITING_IMAGE = "awaiting_image_approval"
CHARGEN_STAGE_HUNYUAN = "hunyuan"
CHARGEN_STAGE_TURNTABLE = "turntable"
CHARGEN_STAGE_READY = "ready"
CHARGEN_STAGE_FAILED = "failed"
CHARGEN_STAGE_DISCARDED = "discarded"
CHARGEN_STAGE_SUBMITTED = "submitted"


class CharacterGenJob(BaseModel):
    """Composite pipeline job: flux t_pose render -> hunyuan image_to_3d -> turntable video."""

    id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    # Human-facing running number across every generated model.
    seq: int = 0
    prompt: str = ""
    # Second style rendered from the same subject so the user can pick the
    # better base for the 3D model.
    prompt_b: str = ""
    negative_prompt: str = ""
    mask_url: str = ""
    # the second style may call for a different build, hence its own pose mask
    mask_url_b: str = ""
    user_name: str = "autorig-bot"
    source_task_id: str = ""
    # Single generations are interactive.  Only create_collection changes this
    # to the background class; collection metadata by itself never implies it.
    queue_class: str = "interactive"
    preemption_count: int = 0
    preempted_at: float = 0
    dispatch_not_before: float = 0
    # Persisted so a capacity-waiting interactive job remains ahead of
    # collection runners across service restarts and retry sleeps.
    hunyuan_waiting_for_capacity: bool = False
    # Collection identity is copied into every downstream conversion task and
    # therefore into every *_rig.json written by the converter worker.
    collection_guid: str = ""
    collection_title: str = ""
    collection_description: str = ""
    collection_tags: List[str] = Field(default_factory=list)
    collection_index: int = 0
    collection_size: int = 0
    collection_member_title: str = ""
    # The conversion task this job became when it was submitted. Its
    # completion is what makes the job finished, so it is what triggers the
    # chat cleanup.
    submitted_task_id: str = ""
    # Every semantic repair keeps the same logical collection member/job id,
    # but produces a fresh image/GLB generation.  The revision also scopes
    # Telegram auto-submit idempotency so an earlier bad result cannot block
    # the corrected one from entering conversion.
    artifact_revision: int = 0
    superseded_task_ids: List[str] = Field(default_factory=list)
    quality_repair_reason: str = ""
    stage: str = CHARGEN_STAGE_FLUX
    flux_task_id: str = ""
    flux_task_id_b: str = ""
    image_url_b: str = ""
    isolated_url_b: str = ""
    chosen_variant: str = ""
    hunyuan_task_id: str = ""
    # Stable for one idempotent worker submission, regenerated only after a
    # terminal quality rejection so the retry is not byte-for-byte identical.
    hunyuan_seed: int = 0
    hunyuan_worker: str = ""
    # Persisted before generate-3d POST so a lost response is replayed to the
    # exact endpoint even if the mutable worker registry changes its name/url
    # mapping while the request outcome is ambiguous.
    hunyuan_worker_url: str = ""
    hunyuan_workload_request_id: str = ""
    hunyuan_workload_lease_id: str = ""
    hunyuan_workload_physical_resource_id: str = ""
    hunyuan_workload_node_id: str = ""
    hunyuan_workload_lease_state: str = ""
    hunyuan_workload_heartbeat_at: float = 0
    # A worker that cannot DNS-resolve our owned image URL is temporarily
    # skipped for this job; otherwise the least-loaded picker selects the same
    # broken box on every automatic retry.
    hunyuan_worker_cooldowns: Dict[str, float] = Field(default_factory=dict)
    # Telegram context: renderfin delivers results itself so they survive
    # bot restarts. `delivered` maps delivery kind -> the content marker that
    # was delivered (image/video url, error text), keeping it idempotent.
    telegram_chat_id: int = 0
    telegram_message_id: int = 0
    telegram_status_message_id: int = 0
    # Every message this job put in the chat, so a finished job can take its
    # own cards back out again instead of leaving them to pile up.
    telegram_messages: List[SentMessage] = Field(default_factory=list)
    # Ids this chat will never accept a delete for (too old, already gone).
    # Kept so a permanent refusal is not retried on every tick forever.
    telegram_undeletable: List[int] = Field(default_factory=list)
    delivered: Dict[str, str] = Field(default_factory=dict)
    warning: str = ""
    # When the current stage was entered. Stage deadlines are measured from
    # here, not from when the runner happened to start, so a service restart
    # cannot hand a stuck job a fresh timeout window.
    stage_started_at: float = 0
    timed_stage: str = ""
    # Automatic stage retries: attempts per stage and when to try again.
    attempts: Dict[str, int] = Field(default_factory=dict)
    # A live job's attempt debt can be forgiven once, after the farm fault that
    # ran it up is fixed. Once, because the reason is not re-checkable later:
    # last_error survives a refund, so matching on it would forgive the same
    # job forever and a genuinely broken one would hold a GPU slot for good.
    attempts_refunded: bool = False
    retry_at: float = 0
    last_error: str = ""
    image_url: str = ""       # full t_pose render
    isolated_url: str = ""    # alpha-isolated character
    glb_url: str = ""
    glb_quality_report: Dict[str, Any] = Field(default_factory=dict)
    glb_quality_rejection_count: int = 0
    video_url: str = ""
    error: str = ""
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)

    def public_dict(self) -> Dict[str, Any]:
        return {
            "job_id": self.id,
            "seq": self.seq,
            "stage": self.stage,
            "prompt": self.prompt,
            "negative_prompt": self.negative_prompt,
            "mask_url": self.mask_url,
            "mask_url_b": self.mask_url_b or None,
            "user_name": self.user_name,
            "source_task_id": self.source_task_id,
            "collection_guid": self.collection_guid or None,
            "collection_title": self.collection_title or None,
            "collection_description": self.collection_description or None,
            "collection_tags": list(self.collection_tags or []),
            "collection_index": self.collection_index or None,
            "collection_size": self.collection_size or None,
            "collection_member_title": self.collection_member_title or None,
            "submitted_task_id": self.submitted_task_id or None,
            "artifact_revision": int(self.artifact_revision or 0),
            "superseded_task_ids": list(self.superseded_task_ids or []),
            "quality_repair_reason": self.quality_repair_reason or None,
            "prompt_b": self.prompt_b or None,
            "image_url": self.image_url or None,
            "isolated_url": self.isolated_url or None,
            "image_url_b": self.image_url_b or None,
            "isolated_url_b": self.isolated_url_b or None,
            "chosen_variant": self.chosen_variant or None,
            "glb_url": self.glb_url or None,
            "glb_quality_report": dict(self.glb_quality_report or {}),
            "glb_quality_rejection_count": int(
                self.glb_quality_rejection_count or 0
            ),
            "video_url": self.video_url or None,
            "error": self.error or None,
            "warning": self.warning or None,
            "stage_started_at": self.stage_started_at or None,
            "attempts": dict(self.attempts or {}),
            "retry_at": self.retry_at or None,
            "last_error": self.last_error or None,
            "hunyuan_seed": int(self.hunyuan_seed or 0) or None,
            "hunyuan_worker_cooldowns": dict(self.hunyuan_worker_cooldowns or {}),
            "telegram_chat_id": self.telegram_chat_id or None,
            "telegram_message_id": self.telegram_message_id or None,
            "telegram_messages": [m.model_dump() for m in self.telegram_messages],
            "delivered": dict(self.delivered or {}),
        }
