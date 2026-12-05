"""
Configuration for AutoRig Online
"""
import os
from typing import Optional

from dotenv import load_dotenv

load_dotenv()
# Split production env files: systemd may list only one EnvironmentFile; merge optional fragments
# without overriding vars already set (e.g. by systemd).
_AUTORIG_EXTRA_DOTENV_FILES = (
    "/etc/autorig-online/environment",
    "/etc/autorig-backend.env",
    "/etc/autorig-telegram.env",
)
for _env_path in _AUTORIG_EXTRA_DOTENV_FILES:
    if os.path.isfile(_env_path):
        try:
            load_dotenv(_env_path, override=False)
        except OSError:
            # Service user (e.g. www-data) may lack read-bit on optional split env files.
            pass

# =============================================================================
# Application Settings
# =============================================================================
APP_NAME = "AutoRig Online"
APP_URL = os.getenv("APP_URL", "https://autorig.online")
DEBUG = os.getenv("DEBUG", "false").lower() == "true"
SECRET_KEY = os.getenv("SECRET_KEY", "change-me-in-production-very-secret-key-123")
AUTORIG_MIGRATION_READ_ONLY = os.getenv("AUTORIG_MIGRATION_READ_ONLY", "0").strip().lower() in {
    "1", "true", "yes", "on"
}

# Durable result cache on the storage host. The 24-hour floor is a hard
# contract; pressure cleanup may only touch secondary files older than it.
ARTIFACT_CACHE_ROOT = os.getenv("ARTIFACT_CACHE_ROOT", "/var/autorig/artifact-cache").strip()
ARTIFACT_CACHE_FULL_HOURS = max(24, int(os.getenv("ARTIFACT_CACHE_FULL_HOURS", "24")))
ARTIFACT_CACHE_SOFT_CAP_GB = float(os.getenv("ARTIFACT_CACHE_SOFT_CAP_GB", "250"))
ARTIFACT_CACHE_RESERVE_GB = float(os.getenv("ARTIFACT_CACHE_RESERVE_GB", "65"))
ARTIFACT_CACHE_CONCURRENCY = max(1, min(2, int(os.getenv("ARTIFACT_CACHE_CONCURRENCY", "2"))))

# =============================================================================
# Database
# =============================================================================
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./db/autorig.db")

# Canonical animal animation artifacts are runtime data and must stay outside Git.
ANIMATION_LIBRARY_ROOT = os.getenv(
    "ANIMATION_LIBRARY_ROOT",
    "/var/autorig/animation-library",
).strip()
ANIMATION_FITTING_JOBS_ROOT = os.getenv(
    "ANIMATION_FITTING_JOBS_ROOT",
    "/var/autorig/animation-fitting/jobs",
).strip()

# =============================================================================
# Google OAuth2
# =============================================================================
GOOGLE_CLIENT_ID = os.getenv(
    "GOOGLE_CLIENT_ID",
    "your-google-client-id-here"
)
GOOGLE_CLIENT_SECRET = os.getenv(
    "GOOGLE_CLIENT_SECRET",
    "your-google-client-secret-here"
)
# AutoRig's background channel is bound to its original YouTube OAuth client.
AUTORIG_YOUTUBE_CLIENT_ID = os.getenv("AUTORIG_YOUTUBE_CLIENT_ID", GOOGLE_CLIENT_ID).strip()
AUTORIG_YOUTUBE_CLIENT_SECRET = os.getenv("AUTORIG_YOUTUBE_CLIENT_SECRET", GOOGLE_CLIENT_SECRET).strip()
U3D_YOUTUBE_CLIENT_ID = os.getenv("U3D_YOUTUBE_CLIENT_ID", "").strip()
U3D_YOUTUBE_CLIENT_SECRET = os.getenv("U3D_YOUTUBE_CLIENT_SECRET", "").strip()
U3D_YOUTUBE_AGENT_KEYS = tuple(
    key.strip() for key in os.getenv("U3D_YOUTUBE_AGENT_KEYS", "").split(",") if key.strip()
)
GOOGLE_REDIRECT_URI = os.getenv(
    "GOOGLE_REDIRECT_URI",
    f"{APP_URL}/auth/callback"
)

# AutoRig YouTube OAuth remains separate from the U3D provider account.
AUTORIG_YOUTUBE_OAUTH_REDIRECT_URI = os.getenv(
    "AUTORIG_YOUTUBE_OAUTH_REDIRECT_URI",
    f"{APP_URL.rstrip('/')}/api/oauth/youtube/callback",
)
U3D_YOUTUBE_OAUTH_REDIRECT_URI = os.getenv(
    "U3D_YOUTUBE_OAUTH_REDIRECT_URI",
    f"{APP_URL.rstrip('/')}/api/oauth/u3d-youtube/callback",
)
# Auto-uploads are always public (not unlisted / not link-only). Not overridable via env.
YOUTUBE_UPLOAD_PRIVACY = "public"

# OAuth callback guard: only persist credentials for the owner's intended channel.
U3D_YOUTUBE_EXPECTED_CHANNEL_ID = os.getenv("U3D_YOUTUBE_EXPECTED_CHANNEL_ID", "UCpCN8wm6UXr8Ke_m-zSaThQ").strip()

# Optional: paste refresh token from OAuth (or use /api/admin/youtube/oauth/start + DB row)
YOUTUBE_REFRESH_TOKEN = os.getenv("YOUTUBE_REFRESH_TOKEN", "").strip()

# OpenAI (poster vision metadata for YouTube / task UI; set in production env only).
# Owner 2026-10-11: no paid LLM APIs. Unless AUTORIG_PAID_LLM is switched on, the paid keys are forgotten here
# (paid_llm.py) and every vision/text consumer runs on the fleet's own models instead.
from paid_llm import scrub_environ as _scrub_paid_llm_environ  # noqa: E402

_scrub_paid_llm_environ()
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "").strip()

# =============================================================================
# Admin
# =============================================================================
ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "eschota@gmail.com")  # Legacy, kept for compatibility
ADMIN_EMAILS = [
    "eschota@gmail.com",
    "vladkcg@gmail.com",
]

_ADMIN_EMAILS_LOWER = frozenset(e.strip().lower() for e in ADMIN_EMAILS)


def is_admin_email(email: Optional[str]) -> bool:
    """True if email is in ADMIN_EMAILS (case-insensitive)."""
    if not email or not isinstance(email, str):
        return False
    return email.strip().lower() in _ADMIN_EMAILS_LOWER


# =============================================================================
# Workers (Converters)
# =============================================================================
WORKERS = [
    "https://converter-f1.freestock.online/api-converter-glb",
    "https://converter-f2.freestock.online/api-converter-glb",
    "https://converter-f7.freestock.online/api-converter-glb",
    "https://converter-f11.freestock.online/api-converter-glb",
    "https://converter-f13.freestock.online/api-converter-glb",
]

# =============================================================================
# Limits
# =============================================================================
ANON_FREE_LIMIT = 0  # Free conversions for anonymous users
USER_FREE_LIMIT = 0  # Total free credits after login (0 credits for all registered users)
# Credits a brand new account starts with, so a first-time visitor can run a
# real generation (3 credits) instead of hitting a zero balance right after
# the home page promised them something free.
SIGNUP_BONUS_CREDITS = int(os.getenv("AUTORIG_SIGNUP_BONUS_CREDITS", "10"))
USER_BONUS_AFTER_LOGIN = 27  # Additional credits after login (30 - max anon used)

# =============================================================================
# Public Gallery Stats
# =============================================================================
# Marketing-facing completed rig counter. This is intentionally independent from
# the current tasks table because old task rows/cache may be purged for disk space.
PUBLIC_COMPLETED_RIG_BASELINE = int(os.getenv("PUBLIC_COMPLETED_RIG_BASELINE", "7124"))

# =============================================================================
# Upload Settings
# =============================================================================
UPLOAD_DIR = os.getenv("UPLOAD_DIR", "/var/autorig/uploads")
UPLOAD_TTL_HOURS = 24
MAX_UPLOAD_SIZE_MB = int(os.getenv("AUTORIG_MAX_UPLOAD_SIZE_MB", "512"))  # owner 2026-11-29: Tripo models up to 5M triangles (was 100)

# =============================================================================
# Viewer Defaults (3D viewer settings)
# =============================================================================
# Global default viewer settings JSON file (admin can overwrite via API).
VIEWER_DEFAULT_SETTINGS_PATH = os.getenv(
    "VIEWER_DEFAULT_SETTINGS_PATH",
    "/var/autorig/viewer_default_settings.json"
)

# =============================================================================
# Progress Check Settings
# =============================================================================
PROGRESS_BATCH_SIZE = 15  # Number of URLs to check per batch
PROGRESS_CONCURRENCY = 10  # Max concurrent HEAD requests
PROGRESS_CHECK_TIMEOUT = 5  # Timeout for HEAD requests in seconds

# =============================================================================
# Stale Task Detection & Auto-Restart
# =============================================================================
# No progress this long → stalled-worker Telegram alert + included in stale-task heuristics (see tasks.py)
STALE_TASK_TIMEOUT_MINUTES = int(os.getenv("STALE_TASK_TIMEOUT_MINUTES", "30"))
# GET says total_active=0 and queue_size=0 but DB still has processing+0 ready — requeue after this (faster than JSON-only lost)
WORKER_IDLE_STALE_MINUTES = int(os.getenv("WORKER_IDLE_STALE_MINUTES", "2"))
# Align with typical worker single-job timeout (~2h); non-terminal tasks older than this -> error
GLOBAL_TASK_TIMEOUT_MINUTES = int(os.getenv("GLOBAL_TASK_TIMEOUT_MINUTES", "120"))
# processing with ready_count < total_count and no new file for this long -> requeue (worker may be stuck mid-pipeline)
PARTIAL_PROGRESS_STALE_MINUTES = int(os.getenv("PARTIAL_PROGRESS_STALE_MINUTES", "120"))
MAX_TASK_RESTARTS = 3  # Maximum number of auto-restarts before marking as error
STALE_CHECK_INTERVAL_CYCLES = int(os.getenv("STALE_CHECK_INTERVAL_CYCLES", "1"))
# A terminal converter error must not strand the other members of a collection.
# Reuse the same task row/id and retry with a fresh worker assignment; keeping
# this bounded prevents a permanently unriggable mesh from consuming the farm
# forever while still recovering ordinary worker/export failures.
COLLECTION_ERROR_MAX_RETRIES = int(
    os.getenv("COLLECTION_ERROR_MAX_RETRIES", str(MAX_TASK_RESTARTS))
)
COLLECTION_ERROR_RETRY_DELAY_MINUTES = int(
    os.getenv("COLLECTION_ERROR_RETRY_DELAY_MINUTES", "2")
)
# Stuck processing (0% progress) longer than this -> auto requeue up to
# STUCK_HOUR_MAX_REQUEUES; collection rows/artifacts are preserved afterwards.
STUCK_HOUR_MINUTES = int(os.getenv("STUCK_HOUR_MINUTES", "60"))
STUCK_HOUR_MAX_REQUEUES = int(os.getenv("STUCK_HOUR_MAX_REQUEUES", "3"))

# =============================================================================
# Rate Limiting
# =============================================================================
RATE_LIMIT_TASKS_PER_MINUTE = 5
# AI agent self-registration (POST /api/agents/register), per client IP
RATE_LIMIT_AGENT_REGISTER = os.getenv("RATE_LIMIT_AGENT_REGISTER", "15/hour")

# =============================================================================
# Email (Resend)
# =============================================================================
RESEND_API_KEY = os.getenv("RESEND_API_KEY", "")
EMAIL_FROM = os.getenv("EMAIL_FROM", "noreply@autorig.online")
MARKETING_POSTAL_ADDRESS = os.getenv("MARKETING_POSTAL_ADDRESS", "").strip()
RESEND_WEBHOOK_SECRET = os.getenv("RESEND_WEBHOOK_SECRET", "").strip()

# =============================================================================
# Gumroad
# =============================================================================
# Gumroad product_permalink -> credits mapping
GUMROAD_PRODUCT_CREDITS = {
    # Free3D products
    "free3d-10credits": 1000,
    "free3d-unlimitedsubscription": 999999,
    "free3d-unlimited": 999999,
    # Legacy AutoRig products (kept for backward compatibility)
    "oneclick-30-credits": 30,
    "autorig-100": 100,
    "autorig-500": 500,
    "autorig-1000": 1000,
}

# AutoRig's public paid offer is a recurring monthly membership, not a credit
# pack.  Legacy credit products remain in ``GUMROAD_PRODUCT_CREDITS`` so old
# purchases and refunds can still be reconciled, but new checkout traffic is
# allowed to use only this product.
AUTORIG_SUBSCRIPTION_PRODUCT_KEY = os.getenv(
    "AUTORIG_SUBSCRIPTION_PRODUCT_KEY", "autorig-unlimited-monthly"
).strip().lower()
AUTORIG_SUBSCRIPTION_PRODUCT_KEYS = frozenset(
    key.strip().lower()
    for key in os.getenv(
        "AUTORIG_SUBSCRIPTION_PRODUCT_KEYS",
        f"{AUTORIG_SUBSCRIPTION_PRODUCT_KEY},autorig-unlimited",
    ).split(",")
    if key.strip()
)
AUTORIG_SUBSCRIPTION_PRICE_USD = float(os.getenv("AUTORIG_SUBSCRIPTION_PRICE_USD", "20"))
GUMROAD_WEBHOOK_SECRET = os.getenv("GUMROAD_WEBHOOK_SECRET", "").strip()

# Task pack (owner, 2026-10-16): «покупка скачиваний 5 моделей за 9$ (каждая открывает все скачивания таска
# безлимитно)». One Gumroad product that pays AUTORIG_TASK_PACK_TASKS × 10 credits; unlocking a task spends 10 of
# them (main.TASK_UNLOCK_CREDITS) and opens every download of that task for good (a task_file_purchases row).
# The key starts with "autorig-", so the checkout route and the webhook accept it as a credit product.
AUTORIG_TASK_PACK_PRODUCT_KEY = os.getenv("AUTORIG_TASK_PACK_PRODUCT_KEY", "autorig-5-tasks").strip().lower()
AUTORIG_TASK_PACK_TASKS = int(os.getenv("AUTORIG_TASK_PACK_TASKS", "5") or 5)
AUTORIG_TASK_PACK_PRICE_USD = float(os.getenv("AUTORIG_TASK_PACK_PRICE_USD", "9") or 9)
AUTORIG_TASK_PACK_UNLOCK_CREDITS = 10
if AUTORIG_TASK_PACK_PRODUCT_KEY:
    GUMROAD_PRODUCT_CREDITS.setdefault(AUTORIG_TASK_PACK_PRODUCT_KEY,
                                       AUTORIG_TASK_PACK_TASKS * AUTORIG_TASK_PACK_UNLOCK_CREDITS)

# Public checkout allowlist.  Do not add the legacy credit-pack keys here.
AUTORIG_PUBLIC_CHECKOUT_PRODUCT_KEYS = frozenset({AUTORIG_SUBSCRIPTION_PRODUCT_KEY, AUTORIG_TASK_PACK_PRODUCT_KEY})

# Subscription launch offer (owner, 2026-10-16): «скидка 50% типа на месяц на сайте, чтобы по 10$ стоила подписка».
# A Gumroad discount code (the owner creates it on the membership product) is appended to the checkout URL while
# the offer runs: https://u3d.gumroad.com/l/<product>/<code>. The list price stays AUTORIG_SUBSCRIPTION_PRICE_USD.
# AUTORIG_SUBSCRIPTION_OFFER_UNTIL is a UTC date (exclusive); an empty code or percent 0 turns the offer off.
AUTORIG_SUBSCRIPTION_OFFER_CODE = os.getenv("AUTORIG_SUBSCRIPTION_OFFER_CODE", "V3HALF").strip()
AUTORIG_SUBSCRIPTION_OFFER_PERCENT = int(os.getenv("AUTORIG_SUBSCRIPTION_OFFER_PERCENT", "50") or 0)
AUTORIG_SUBSCRIPTION_OFFER_UNTIL = os.getenv("AUTORIG_SUBSCRIPTION_OFFER_UNTIL", "2026-11-16").strip()


def subscription_offer(now=None) -> dict:
    """{active, code, percent, price_usd, list_price_usd, until}: the subscription offer as of ``now`` (UTC)."""
    from datetime import datetime

    until = None
    if AUTORIG_SUBSCRIPTION_OFFER_UNTIL:
        try:
            until = datetime.strptime(AUTORIG_SUBSCRIPTION_OFFER_UNTIL, "%Y-%m-%d")
        except ValueError:
            until = None
    current = now or datetime.utcnow()
    active = bool(AUTORIG_SUBSCRIPTION_OFFER_CODE and 0 < AUTORIG_SUBSCRIPTION_OFFER_PERCENT < 100
                  and (until is None or current < until))
    list_price = float(AUTORIG_SUBSCRIPTION_PRICE_USD)
    price = round(list_price * (100 - AUTORIG_SUBSCRIPTION_OFFER_PERCENT) / 100.0, 2) if active else list_price
    return {"active": active, "code": AUTORIG_SUBSCRIPTION_OFFER_CODE if active else "",
            "percent": AUTORIG_SUBSCRIPTION_OFFER_PERCENT if active else 0, "price_usd": price,
            "list_price_usd": list_price, "until": AUTORIG_SUBSCRIPTION_OFFER_UNTIL if active else ""}


# Gumroad product_permalink -> USD minimum price for the Blender plugin ABCD test.
BLENDER_PLUGIN_AB_VARIANTS = {
    "blender-plugin-10": 10,
    "blender-plugin-30": 30,
    "blender-plugin-50": 50,
    # Keep the original public Gumroad URL as the $100 variant.
    "blender-plugin": 100,
}

# Legacy AutoRig credit products remain recognizable for old receipts and
# delayed webhooks, but are no longer accepted by the public checkout route.
AUTORIG_LEGACY_CREDIT_PRODUCT_KEYS = frozenset(
    k.strip().lower()
    for k in GUMROAD_PRODUCT_CREDITS
    if str(k).strip().lower().startswith("autorig-")
    or str(k).strip().lower() == "oneclick-30-credits"
)

# Products included in the historical revenue/progress aggregate.
AUTORIG_DONATION_PRODUCT_KEYS = frozenset(
    set(AUTORIG_LEGACY_CREDIT_PRODUCT_KEYS) | set(AUTORIG_SUBSCRIPTION_PRODUCT_KEYS)
)

# Public donation thermometer on buy-credits (USD)
DONATION_GOAL_USD = int(os.getenv("DONATION_GOAL_USD", "1000"))
DONATION_BASELINE_USD = float(os.getenv("DONATION_BASELINE_USD", "19"))

# =============================================================================
# Direct crypto (buy-credits / agents); credits added manually after tx review
# =============================================================================
CRYPTO_DISCOUNT_FRACTION = float(os.getenv("CRYPTO_DISCOUNT_FRACTION", "0.2"))
CRYPTO_BTC_USD_RATE = float(os.getenv("CRYPTO_BTC_USD_RATE", "95000"))
# (gumroad_permalink_key, credits, list_price_usd)
AUTORIG_CRYPTO_TIERS: list[tuple[str, int, float]] = [
    ("oneclick-30-credits", 30, 3.0),
    ("autorig-100", 100, 10.0),
    ("autorig-500", 500, 50.0),
    ("autorig-1000", 1000, 100.0),
]
CRYPTO_ALLOWED_TIER_KEYS = frozenset(t[0] for t in AUTORIG_CRYPTO_TIERS)

# id must match API + frontend; warning is default EN (UI may localize by id)
CRYPTO_RECEIVE_NETWORKS: list[dict[str, str]] = [
    {
        "id": "usdt_trc20",
        "label": "USDT (TRC20 / Tron)",
        "asset": "USDT",
        "address": "TJgQSMo6vxKh9jxoQjAVf12m5HTpyPhCze",
        "warning": "Send only USDT TRC20 to this address. Sending assets on other networks or NFTs will result in permanent loss.",
    },
    {
        "id": "usdt_ton",
        "label": "USDT (TON)",
        "asset": "USDT",
        "address": "UQCd5N49Xpzw6CfYg89AnJMDtbdULHD1KWcisDdc1R7kSd5D",
        "warning": "Send only USDT TON to this address. Sending other assets, jettons, or NFTs will result in permanent loss.",
    },
    {
        "id": "usdt_sol",
        "label": "USDT (Solana)",
        "asset": "USDT",
        "address": "DPFN9HjM6Q2mr5e8wLm7ccmemzRKpWKXXe4K9UZCeCwb",
        "warning": "Send only USDT on Solana to this address. Sending assets on other networks or NFTs will result in permanent loss.",
    },
    {
        "id": "usdt_erc20",
        "label": "USDT (ERC20 / Ethereum)",
        "asset": "USDT",
        "address": "0xCfbd896042041fa1117bF53A1e0a45B2Bd84B6Cb",
        "warning": "Send only USDT ERC20 to this address. Sending assets on other networks or NFTs will result in permanent loss.",
    },
    {
        "id": "btc",
        "label": "Bitcoin (BTC)",
        "asset": "BTC",
        "address": "bc1qhtawy98e22rur8qz9wp9u0y7g7ur4d7904g3ek",
        "warning": "Send only Bitcoin (BTC) to this address. Sending assets on other networks or NFTs will result in permanent loss.",
    },
]
CRYPTO_ALLOWED_NETWORK_IDS = frozenset(n["id"] for n in CRYPTO_RECEIVE_NETWORKS)
RATE_LIMIT_CRYPTO_SUBMIT = os.getenv("RATE_LIMIT_CRYPTO_SUBMIT", "20/hour")

# =============================================================================
# Telegram Bot
# =============================================================================
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_BOT_USERNAME = os.getenv("TELEGRAM_BOT_USERNAME", "AutoRigOnlineBot")

# Telegram supergroup for task notifications and support forum topics (same chat; bot must be admin for topics).
# Resolved at runtime: TELEGRAM_NOTIFICATION_CHAT_ID if set, else earliest group/supergroup row in telegram_chats.
_try_notif_raw = os.getenv("TELEGRAM_NOTIFICATION_CHAT_ID", "").strip()
try:
    TELEGRAM_NOTIFICATION_CHAT_ID: int | None = int(_try_notif_raw) if _try_notif_raw else None
except ValueError:
    TELEGRAM_NOTIFICATION_CHAT_ID = None

RATE_LIMIT_SUPPORT_CHAT_SESSION = os.getenv("RATE_LIMIT_SUPPORT_CHAT_SESSION", "60/minute")
RATE_LIMIT_SUPPORT_CHAT_MESSAGE = os.getenv("RATE_LIMIT_SUPPORT_CHAT_MESSAGE", "30/minute")
RATE_LIMIT_SUPPORT_CHAT_MESSAGES_POLL = os.getenv("RATE_LIMIT_SUPPORT_CHAT_MESSAGES_POLL", "120/minute")
SUPPORT_CHAT_MESSAGE_MAX_CHARS = int(os.getenv("SUPPORT_CHAT_MESSAGE_MAX_CHARS", "3800"))

# =============================================================================
# Disk Cleanup Settings
# =============================================================================
# When false (default): background worker does NOT purge gallery/no-asset rows; disk-pressure cleanup
# does NOT delete Task rows (only orphan cache/upload/video files). Systemd run_task_cleanup.py exits immediately.
# Set AUTOMATIC_TASK_DB_DELETION=1 to restore legacy automatic DB row deletion.
AUTOMATIC_TASK_DB_DELETION = os.getenv("AUTOMATIC_TASK_DB_DELETION", "0") == "1"

MIN_FREE_SPACE_GB = float(os.getenv("MIN_FREE_SPACE_GB", "60"))  # Critical free-space floor for background cleanup
CLEANUP_CHECK_INTERVAL_CYCLES = 10  # Check disk space every N background worker cycles (~5 min)
CLEANUP_MIN_AGE_HOURS = 1  # Never delete files younger than this (safety for processing tasks)
# The original upload is the only thing a finished task can be rebuilt from.
# At one hour, a task was losing its source before the user had finished
# looking at the result, which is why 87% of finished tasks could not be
# re-run when their downloads expired.
UPLOAD_PRESSURE_CLEANUP_MIN_AGE_HOURS = float(
    os.getenv("UPLOAD_PRESSURE_CLEANUP_MIN_AGE_HOURS", "72")
)  # Under disk pressure, terminal-task upload originals older than this may be removed
DISK_ALERT_USED_PERCENT = float(
    os.getenv("DISK_ALERT_USED_PERCENT", "90")
)  # Send Telegram alerts while / stays at or above this used-percent threshold
DISK_CLEANUP_USED_PERCENT = float(
    os.getenv("DISK_CLEANUP_USED_PERCENT", "90")
)  # Start periodic pressure cleanup before free space reaches the hard outage floor
DISK_CLEANUP_TARGET_BUFFER_GB = float(
    os.getenv("DISK_CLEANUP_TARGET_BUFFER_GB", "0.75")
)  # Extra free-space margin above the used-percent threshold after cleanup
DISK_RECOVERY_FREE_GB = float(
    os.getenv("DISK_RECOVERY_FREE_GB", "65")
)  # Clear an active disk-pressure incident only after this hysteresis target
DISK_ALERT_REMINDER_HOURS = max(
    1.0, float(os.getenv("DISK_ALERT_REMINDER_HOURS", "24"))
)
GLB_CACHE_MAX_GB = float(
    os.getenv("GLB_CACHE_MAX_GB", "6.0")
)  # Hard cap for regenerable static/glb_cache during periodic cleanup
PERIODIC_TASK_CACHE_MAX_GB = float(
    os.getenv("PERIODIC_TASK_CACHE_MAX_GB", "14.0")
)  # Periodic hard ceiling for static/tasks even if the admin UI cap is higher
PERIODIC_TASK_CACHE_MIN_AGE_HOURS = float(
    os.getenv("PERIODIC_TASK_CACHE_MIN_AGE_HOURS", "24")
)  # Under pressure, evict static/tasks only for terminal tasks older than this
GLB_CACHE_MIN_AGE_HOURS = float(
    os.getenv("GLB_CACHE_MIN_AGE_HOURS", "24")
)  # Under pressure, evict glb_cache only for files older than this
VIDEO_CACHE_MIN_AGE_HOURS = float(
    os.getenv("VIDEO_CACHE_MIN_AGE_HOURS", "72")
)  # Pressure-triggered preview retention; requires poster/viewer fallback

# Before each new task: try to reach at least this much free space on /
NEW_TASK_MIN_FREE_GB = float(os.getenv("NEW_TASK_MIN_FREE_GB", "60"))
# If ZIP purge is not enough: delete oldest done/error tasks, but free at most this many GB from disk in that phase
# (must be >= typical gap to NEW_TASK_MIN_FREE_GB or Telegram low-disk alerts will repeat)
NEW_TASK_PURGE_TASKS_MAX_FREED_GB = float(os.getenv("NEW_TASK_PURGE_TASKS_MAX_FREED_GB", "8"))

# Max total size of static/tasks (task file cache); enforced before new task; admin can override in DB
TASK_CACHE_MAX_GB = float(os.getenv("TASK_CACHE_MAX_GB", "22.0"))

# Purge DB rows for terminal tasks that have neither video nor any thumbnail URL in ready/output lists
# (Used only as legacy env name; gallery purges are gated by GALLERY_DB_PURGE_INTERVAL_CYCLES below.)
NO_ASSETS_TASK_PURGE_INTERVAL_CYCLES = int(
    os.getenv("NO_ASSETS_TASK_PURGE_INTERVAL_CYCLES", "10")
)

# Gallery / task DB purge (upstream HTTP probe + no-poster purge): default once per week.
# Background worker sleeps BACKGROUND_WORKER_SLEEP_SEC between cycles (see main.py).
_BACKGROUND_WORKER_SLEEP_SEC = 30
_GALLERY_PURGE_DEFAULT_WEEK_SEC = 7 * 24 * 3600
GALLERY_DB_PURGE_INTERVAL_CYCLES = max(
    1,
    int(
        os.getenv(
            "GALLERY_DB_PURGE_INTERVAL_CYCLES",
            str(_GALLERY_PURGE_DEFAULT_WEEK_SEC // _BACKGROUND_WORKER_SLEEP_SEC),
        )
    ),
)

# HEAD/GET probe of worker URLs: gallery rows with deleted worker files still have JSON paths — purge in batches
GALLERY_UPSTREAM_PURGE_BATCH = int(os.getenv("GALLERY_UPSTREAM_PURGE_BATCH", "80"))
# How many upstream purge rounds per background cycle (each round processes up to BATCH rows)
GALLERY_UPSTREAM_PURGE_ROUNDS = int(os.getenv("GALLERY_UPSTREAM_PURGE_ROUNDS", "25"))

# =============================================================================
# Google Analytics 4 (Measurement Protocol)
# =============================================================================
GA_MEASUREMENT_ID = os.getenv("GA_MEASUREMENT_ID", "G-T4E781EHE4")
GA_API_SECRET = os.getenv("GA_API_SECRET", "")

# =============================================================================
# Remote Namecheap DNS API (/api-name-cheap) — X-API-Key must match this value
# =============================================================================
NAMECHEAP_REMOTE_API_KEY = os.getenv(
    "NAMECHEAP_REMOTE_API_KEY",
    "ar_nc_remote_v1_k8m2n9p4q7r1s5t0u3w6x8y2z",
)
# Registrar (Namecheap) — same names as qwerty_vpn/scripts/namecheap_set_vpn_dns.py
NAMECHEAP_API_USER = os.getenv("NAMECHEAP_API_USER", "").strip()
NAMECHEAP_REGISTRAR_API_KEY = os.getenv("NAMECHEAP_API_KEY", "").strip()
NAMECHEAP_USERNAME = os.getenv("NAMECHEAP_USERNAME", NAMECHEAP_API_USER).strip()
NAMECHEAP_CLIENT_IP = os.getenv("NAMECHEAP_CLIENT_IP", "185.171.83.65").strip()
FACERIG_DNS_IP = os.getenv("FACERIG_DNS_IP", "185.171.83.65").strip()
# Comma-separated IPs allowed to call POST /api-name-cheap (in addition to X-API-Key). Empty = no IP check.
_nc_allow = os.getenv("NAMECHEAP_REMOTE_IP_ALLOWLIST", "").strip()
NAMECHEAP_REMOTE_IP_ALLOWLIST: frozenset[str] = frozenset(
    x.strip() for x in _nc_allow.split(",") if x.strip()
)
