"""
Google OAuth2 Authentication for AutoRig Online
"""
import asyncio
import secrets
from datetime import datetime, timedelta
from typing import Optional
from urllib.parse import parse_qsl, urlencode

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from config import (
    GOOGLE_CLIENT_ID,
    GOOGLE_CLIENT_SECRET,
    GOOGLE_REDIRECT_URI,
    SECRET_KEY,
    ANON_FREE_LIMIT,
    USER_FREE_LIMIT,
    GUMROAD_PRODUCT_CREDITS,
    AUTORIG_SUBSCRIPTION_PRODUCT_KEYS,
)
from database import User, AnonSession, Session, GumroadPurchase
from subscription_access import (
    apply_subscription_event,
    parse_gumroad_datetime,
    user_has_active_subscription,
)


# =============================================================================
# Google OAuth2 URLs
# =============================================================================
GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_USERINFO_URL = "https://www.googleapis.com/oauth2/v2/userinfo"


# =============================================================================
# OAuth2 Flow
# =============================================================================
def get_google_auth_url(state: Optional[str] = None) -> str:
    """Generate Google OAuth2 authorization URL"""
    params = {
        "client_id": GOOGLE_CLIENT_ID,
        "redirect_uri": GOOGLE_REDIRECT_URI,
        "response_type": "code",
        "scope": "openid email profile",
        "access_type": "offline",
        "prompt": "consent",
    }
    if state:
        params["state"] = state
    
    return f"{GOOGLE_AUTH_URL}?{urlencode(params)}"


async def exchange_code_for_tokens(code: str) -> Optional[dict]:
    """Exchange authorization code for access tokens"""
    async with httpx.AsyncClient() as client:
        try:
            response = await client.post(
                GOOGLE_TOKEN_URL,
                data={
                    "code": code,
                    "client_id": GOOGLE_CLIENT_ID,
                    "client_secret": GOOGLE_CLIENT_SECRET,
                    "redirect_uri": GOOGLE_REDIRECT_URI,
                    "grant_type": "authorization_code",
                },
                timeout=10.0
            )
            
            if response.status_code == 200:
                return response.json()
            return None
        except Exception:
            return None


async def get_google_user_info(access_token: str) -> Optional[dict]:
    """Get user info from Google"""
    async with httpx.AsyncClient() as client:
        try:
            response = await client.get(
                GOOGLE_USERINFO_URL,
                headers={"Authorization": f"Bearer {access_token}"},
                timeout=10.0
            )
            
            if response.status_code == 200:
                return response.json()
            return None
        except Exception:
            return None


# =============================================================================
# Session Management
# =============================================================================
def generate_session_token() -> str:
    """Generate a secure session token"""
    return secrets.token_hex(32)


async def create_session(db: AsyncSession, user_id: int, days: int = 30) -> str:
    """Create a new session for user"""
    token = generate_session_token()
    expires_at = datetime.utcnow() + timedelta(days=days)
    
    session = Session(
        token=token,
        user_id=user_id,
        expires_at=expires_at
    )
    db.add(session)
    await db.commit()
    
    return token


async def get_user_by_session(db: AsyncSession, token: str) -> Optional[User]:
    """Get user by session token"""
    if not token:
        return None
    
    result = await db.execute(
        select(Session).where(
            Session.token == token,
            Session.expires_at > datetime.utcnow()
        )
    )
    session = result.scalar_one_or_none()
    
    if not session:
        return None
    
    result = await db.execute(
        select(User).where(User.id == session.user_id)
    )
    return result.scalar_one_or_none()


async def delete_session(db: AsyncSession, token: str):
    """Delete a session (logout)"""
    result = await db.execute(
        select(Session).where(Session.token == token)
    )
    session = result.scalar_one_or_none()
    if session:
        await db.delete(session)
        await db.commit()


# =============================================================================
# User Management
# =============================================================================
from sqlalchemy import or_ as sa_or_


async def apply_pending_gumroad_credits(db: AsyncSession, user: User) -> int:
    """
    Backfill Gumroad purchases that arrived before the buyer created/logged into
    their AutoRig account. Webhooks are stored by email even when no User exists.
    """
    email = (user.email or "").strip().lower()
    if not email:
        return 0
    result = await db.execute(
        select(GumroadPurchase).where(
            func.lower(GumroadPurchase.email) == email,
            GumroadPurchase.credited.is_(False),
            GumroadPurchase.refunded.is_(False),
        )
    )
    purchases = list(result.scalars().all())
    total = 0
    for purchase in purchases:
        product_key = str(purchase.product_permalink or "").strip().lower()
        credits = int(GUMROAD_PRODUCT_CREDITS.get(product_key, 0) or 0)
        if credits <= 0:
            continue
        total += credits
        purchase.credited = True
        purchase.credits_added = credits
    if total > 0:
        user.balance_credits = max(0, int(user.balance_credits or 0) + total)
        user.gumroad_email = user.gumroad_email or user.email
        print(f"[Auth] Applied pending Gumroad credits: user={user.email} credits={total}")

    # Membership webhooks can arrive before the buyer's first AutoRig login.
    # Replay the small immutable Gumroad ledger in timestamp order so the same
    # event logic handles both immediate and delayed account linking.
    # A monthly renewal webhook carries only the Gumroad checkout email (no
    # url_params[userid]), and it can differ from the AutoRig login email
    # (incident 2026-12-24: renewal under adlersj@msn.com never reached the
    # member signed in as another address). Match the ledger by the login
    # email, the linked Gumroad email and the membership id.
    ledger_match = [func.lower(GumroadPurchase.email) == email]
    linked_gumroad_email = (getattr(user, "gumroad_email", None) or "").strip().lower()
    if linked_gumroad_email and linked_gumroad_email != email:
        ledger_match.append(func.lower(GumroadPurchase.email) == linked_gumroad_email)
    own_subscription_id = (getattr(user, "autorig_subscription_id", None) or "").strip()
    if own_subscription_id:
        ledger_match.append(GumroadPurchase.subscription_id == own_subscription_id)
    subscription_rows = await db.execute(
        select(GumroadPurchase)
        .where(
            sa_or_(*ledger_match),
            GumroadPurchase.test.is_(False),
            func.lower(GumroadPurchase.product_permalink).in_(
                [key.lower() for key in AUTORIG_SUBSCRIPTION_PRODUCT_KEYS]
            ),
        )
        .order_by(GumroadPurchase.created_at.asc(), GumroadPurchase.sale_id.asc())
    )
    for purchase in subscription_rows.scalars().all():
        payload = dict(parse_qsl(purchase.raw_payload or "", keep_blank_values=True))
        event_time = (
            purchase.created_at
            if purchase.is_recurring_charge
            else parse_gumroad_datetime(payload.get("sale_timestamp") or payload.get("created_at"))
        )
        apply_subscription_event(
            user,
            subscription_id=purchase.subscription_id or payload.get("subscription_id"),
            sale_at=event_time or purchase.created_at,
            cancelled_at=parse_gumroad_datetime(payload.get("subscription_cancelled_at")),
            failed_at=parse_gumroad_datetime(payload.get("subscription_failed_at")),
            ended_at=parse_gumroad_datetime(payload.get("subscription_ended_at")),
            refunded=bool(purchase.refunded),
        )
        purchase.credited = True
        purchase.credits_added = 0
    return total


async def get_or_create_user(
    db: AsyncSession, 
    email: str, 
    name: Optional[str] = None,
    picture: Optional[str] = None,
    anon_session: Optional[AnonSession] = None
) -> User:
    """Get existing user or create new one"""
    result = await db.execute(
        select(User).where(User.email == email)
    )
    user = result.scalar_one_or_none()
    
    if user:
        # Update last login
        user.last_login_at = datetime.utcnow()
        if name:
            user.name = name
        if picture:
            user.picture = picture
        await apply_pending_gumroad_credits(db, user)
        await db.commit()
        return user
    
    # Create new user
    # Calculate initial balance based on anon usage
    anon_used = anon_session.free_used if anon_session else 0
    initial_balance = max(0, USER_FREE_LIMIT - anon_used)
    
    user = User(
        email=email,
        name=name,
        picture=picture,
        balance_credits=initial_balance
    )
    db.add(user)
    await db.commit()
    await db.refresh(user)
    await apply_pending_gumroad_credits(db, user)
    await db.commit()
    await db.refresh(user)
    
    return user


# =============================================================================
# Anonymous Session Management
# =============================================================================
_anon_session_lock = asyncio.Lock()


async def get_or_create_anon_session(
    db: AsyncSession, 
    anon_id: str
) -> AnonSession:
    """Get or create an anonymous session without racing parallel page requests."""
    async with _anon_session_lock:
        result = await db.execute(
            select(AnonSession).where(AnonSession.anon_id == anon_id)
        )
        anon_session = result.scalar_one_or_none()
        if anon_session is None:
            now = datetime.utcnow()
            anon_session = AnonSession(
                anon_id=anon_id,
                free_used=0,
                created_at=now,
                last_seen_at=now,
                registered_as_agent=False,
            )
            db.add(anon_session)
        else:
            anon_session.last_seen_at = datetime.utcnow()
        await db.commit()
        return anon_session


async def increment_anon_usage(db: AsyncSession, anon_id: str) -> int:
    """Increment anonymous user's usage count, return new count"""
    result = await db.execute(
        select(AnonSession).where(AnonSession.anon_id == anon_id)
    )
    anon = result.scalar_one_or_none()
    
    if anon:
        anon.free_used += 1
        await db.commit()
        return anon.free_used
    
    return 0


# =============================================================================
# Credit/Limit Checking
# =============================================================================
def can_create_task_anon(anon_session: AnonSession) -> bool:
    """Check if anonymous user can create a task"""
    return anon_session.free_used < ANON_FREE_LIMIT


def can_create_task_user(user: User) -> bool:
    """Check if authenticated user can create a task"""
    return user_has_active_subscription(user) or user.balance_credits > 0


def get_remaining_credits_anon(anon_session: AnonSession) -> int:
    """Get remaining free conversions for anonymous user"""
    return max(0, ANON_FREE_LIMIT - anon_session.free_used)


async def decrement_user_credits(db: AsyncSession, user: User) -> int:
    """Decrement user credits, return new balance"""
    if user_has_active_subscription(user):
        user.total_tasks += 1
        await db.commit()
    elif user.balance_credits > 0:
        user.balance_credits -= 1
        user.total_tasks += 1
        await db.commit()
    return user.balance_credits

