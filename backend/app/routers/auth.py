import contextlib
import time
import uuid
from typing import Annotated, Any

import structlog
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.security import OAuth2PasswordRequestForm
from fastapi_users import exceptions
from slowapi import Limiter
from slowapi.util import get_remote_address

from app.auth.backend import (
    REFRESH_COOKIE_NAME,
    REFRESH_TOKEN_AUDIENCE,
    current_active_user,
    decode_auth_token,
    generate_access_token,
    generate_refresh_token,
)
from app.auth.manager import UserManager, get_user_manager
from app.auth.roles import require_role
from app.auth.schemas import RegisterRequest, TokenResponse, UserCreate, UserRead
from app.config import Settings, get_settings
from app.db.pool import acquire_connection
from app.db.repositories import add_team_member, create_org, create_team
from app.models.tenant import Org, Team, TeamMember
from app.models.user import User

logger = structlog.get_logger(__name__)

_active_auth_settings: Settings | None = None

auth_limiter = Limiter(
    key_func=get_remote_address,
    headers_enabled=True,
    default_limits=[],
    auto_check=False,
)


def _get_app_settings(request: Request) -> Settings:
    return getattr(request.app.state, "settings", None) or _active_auth_settings or get_settings()


def _login_rate_limit() -> str:
    return (_active_auth_settings or get_settings()).AUTH_LOGIN_RATE_LIMIT


def _refresh_rate_limit() -> str:
    return (_active_auth_settings or get_settings()).AUTH_REFRESH_RATE_LIMIT


def _register_rate_limit() -> str:
    return (_active_auth_settings or get_settings()).AUTH_REGISTER_RATE_LIMIT


def configure_auth_limiter(storage_uri: str, settings: Settings | None = None) -> None:
    global _active_auth_settings
    from limits.storage import storage_from_string
    from limits.strategies import STRATEGIES

    _active_auth_settings = settings
    auth_limiter._storage = storage_from_string(storage_uri)
    auth_limiter._limiter = STRATEGIES["fixed-window"](auth_limiter._storage)
    auth_limiter._storage_dead = False


def check_auth_rate_limit(request: Request, endpoint_func: Any) -> None:
    limiter = getattr(request.app.state, "auth_limiter", auth_limiter)
    limiter._check_request_limit(request, endpoint_func, False)
    request.state._rate_limiting_complete = True


router = APIRouter(tags=["auth"])


@router.post(
    "/auth/jwt/login",
    response_model=TokenResponse,
    summary="Login with email and password",
)
@auth_limiter.limit(_login_rate_limit)
async def login(
    request: Request,
    response: Response,
    credentials: Annotated[OAuth2PasswordRequestForm, Depends()],
    user_manager: Annotated[UserManager, Depends(get_user_manager)],
) -> TokenResponse:
    """Authenticate user with email and password, returning an access token and setting a secure httpOnly refresh cookie."""
    check_auth_rate_limit(request, login)
    settings = _get_app_settings(request)
    user = await user_manager.authenticate(credentials)
    if user is None or not user.is_active:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="LOGIN_BAD_CREDENTIALS",
        )

    access_token = generate_access_token(user, settings=settings)
    refresh_token, _ = generate_refresh_token(user, settings=settings)

    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=refresh_token,
        max_age=settings.REFRESH_TOKEN_LIFETIME_SECONDS,
        httponly=True,
        secure=(settings.ENVIRONMENT == "production"),
        samesite="lax",
        path="/",
    )

    await user_manager.on_after_login(user, request=request)
    return TokenResponse(
        access_token=access_token,
        token_type="bearer",
        user=UserRead.model_validate(user),
    )


def _revoked_jti_key(jti: str) -> str:
    return f"auth:revoked_jti:{jti}"


async def _revoke_refresh_jti(redis_client: Any | None, payload: dict[str, Any], default_ttl: int) -> None:
    if redis_client is None:
        return
    jti = payload.get("jti")
    if not jti:
        return
    exp = payload.get("exp")
    ttl = max(int(exp - time.time()), 60) if isinstance(exp, int | float) else default_ttl
    await redis_client.set(_revoked_jti_key(str(jti)), "1", ex=ttl)


@router.post(
    "/auth/jwt/refresh",
    response_model=TokenResponse,
    summary="Refresh access token using httpOnly refresh cookie",
)
@auth_limiter.limit(_refresh_rate_limit)
async def refresh_token_endpoint(
    request: Request,
    response: Response,
    user_manager: Annotated[UserManager, Depends(get_user_manager)],
) -> TokenResponse:
    """Exchange a valid httpOnly refresh cookie for a fresh access token and rotated refresh cookie."""
    check_auth_rate_limit(request, refresh_token_endpoint)
    settings = _get_app_settings(request)
    cookie_token = request.cookies.get(REFRESH_COOKIE_NAME)
    if not cookie_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing refresh token cookie",
        )

    try:
        payload = decode_auth_token(cookie_token, audience=REFRESH_TOKEN_AUDIENCE, settings=settings)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or expired refresh token",
        ) from exc

    redis_client = getattr(request.app.state, "redis", None)
    jti = payload.get("jti")
    if not jti:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid refresh token payload",
        )
    if redis_client is not None and await redis_client.get(_revoked_jti_key(str(jti))) is not None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token has been revoked",
        )

    user_id_str = payload.get("sub")
    if not user_id_str:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid refresh token payload",
        )

    try:
        user_uuid = uuid.UUID(user_id_str)
        user = await user_manager.get(user_uuid)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="User not found",
        ) from exc

    if not user or not user.is_active:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Inactive user",
        )

    await _revoke_refresh_jti(redis_client, payload, settings.REFRESH_TOKEN_LIFETIME_SECONDS)
    new_access_token = generate_access_token(user, settings=settings)
    new_refresh_token, _ = generate_refresh_token(user, settings=settings)

    response.set_cookie(
        key=REFRESH_COOKIE_NAME,
        value=new_refresh_token,
        max_age=settings.REFRESH_TOKEN_LIFETIME_SECONDS,
        httponly=True,
        secure=(settings.ENVIRONMENT == "production"),
        samesite="lax",
        path="/",
    )

    return TokenResponse(
        access_token=new_access_token,
        token_type="bearer",
        user=UserRead.model_validate(user),
    )


@router.post(
    "/auth/jwt/logout",
    status_code=status.HTTP_200_OK,
    summary="Logout user and clear refresh cookie",
)
async def logout(request: Request, response: Response) -> dict[str, str]:
    """Revoke active refresh token jti in Redis and clear the httpOnly refresh cookie."""
    settings = _get_app_settings(request)
    cookie_token = request.cookies.get(REFRESH_COOKIE_NAME)
    if cookie_token:
        redis_client = getattr(request.app.state, "redis", None)
        with contextlib.suppress(Exception):
            payload = decode_auth_token(
                cookie_token, audience=REFRESH_TOKEN_AUDIENCE, settings=settings
            )
            await _revoke_refresh_jti(
                redis_client, payload, settings.REFRESH_TOKEN_LIFETIME_SECONDS
            )

    response.delete_cookie(
        key=REFRESH_COOKIE_NAME,
        path="/",
        httponly=True,
        secure=(settings.ENVIRONMENT == "production"),
        samesite="lax",
    )
    return {"status": "logged_out"}


@router.post(
    "/api/auth/register",
    response_model=UserRead,
    status_code=status.HTTP_201_CREATED,
    summary="Register a new organization, team, and first admin user",
)
@auth_limiter.limit(_register_rate_limit)
async def register(
    request: Request,
    response: Response,
    body: RegisterRequest,
    user_manager: Annotated[UserManager, Depends(get_user_manager)],
) -> UserRead:
    """Create an organization, initial team, team membership, and admin user atomically."""
    check_auth_rate_limit(request, register)
    org_id = uuid.uuid4()
    team_id = uuid.uuid4()

    user_create = UserCreate(
        email=body.email,
        password=body.password,
        org_id=org_id,
        team_id=team_id,
        role="admin",
    )

    session = getattr(getattr(user_manager, "user_db", None), "session", None)
    if session is not None:
        await user_manager.validate_password(body.password, user_create)
        try:
            existing = await user_manager.get_by_email(body.email)
        except exceptions.UserNotExists:
            existing = None
        if existing is not None:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="REGISTER_USER_ALREADY_EXISTS",
            )
        user_id = uuid.uuid4()
        org = Org(id=org_id, name=body.org_name)
        team = Team(id=team_id, org_id=org_id, name=body.team_name)
        created_user = User(
            id=user_id,
            email=body.email.lower(),
            hashed_password=user_manager.password_helper.hash(body.password),
            is_active=True,
            is_superuser=False,
            is_verified=False,
            org_id=org_id,
            team_id=team_id,
            role="admin",
        )
        member = TeamMember(id=uuid.uuid4(), team_id=team_id, user_id=user_id, role="admin")
        try:
            session.add(org)
            await session.flush()
            session.add_all([team, created_user])
            await session.flush()
            session.add(member)
            await session.commit()
            await session.refresh(created_user)
        except Exception:
            await session.rollback()
            raise
        await user_manager.on_after_register(created_user, request=request)
    else:
        try:
            created_user = await user_manager.create(user_create, request=request)
        except exceptions.UserAlreadyExists:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="REGISTER_USER_ALREADY_EXISTS",
            )

        db_pool = getattr(request.app.state, "db_pool", None)
        if db_pool is not None:
            try:
                async with acquire_connection(db_pool, "auth") as conn, conn.transaction():
                    await create_org(conn, body.org_name, org_id)
                    await create_team(conn, org_id, body.team_name, team_id)
                    await add_team_member(conn, team_id, created_user.id, "admin")
            except Exception:
                # Roll back created user in fallback/test user_manager if org/team persistence fails.
                if hasattr(user_manager, "delete"):
                    with contextlib.suppress(Exception):
                        await user_manager.delete(created_user)
                raise

    logger.info(
        "org_and_admin_created",
        org_name=body.org_name,
        team_name=body.team_name,
        user_id=str(created_user.id),
        email=created_user.email,
    )
    return UserRead.model_validate(created_user)


@router.get(
    "/api/auth/me",
    response_model=UserRead,
    summary="Get current authenticated user profile",
)
async def get_me(user: Annotated[User, Depends(current_active_user)]) -> UserRead:
    """Return profile of current authenticated user."""
    return UserRead.model_validate(user)


@router.get(
    "/api/auth/admin-check",
    summary="Check admin permission",
)
async def admin_check(
    admin_user: Annotated[User, Depends(require_role("admin"))],
) -> dict[str, str]:
    """Protected endpoint verifying admin role."""
    return {"status": "authorized", "role": admin_user.role}
