import uuid
from collections.abc import Callable
from typing import Any

import structlog
from fastapi import Request, Response
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from app.auth.backend import decode_auth_token
from app.db.pool import acquire_connection
from app.db.repositories import verify_team_org_access

logger = structlog.get_logger(__name__)


class JWTAuthMiddleware(BaseHTTPMiddleware):
    """Custom middleware extracting JWT claims from Authorization Bearer token into request.state.

    Validates X-Team-ID header UUID format and org/team authorization before applying overrides.
    """

    async def dispatch(
        self, request: Request, call_next: Callable[[Request], Any]
    ) -> Response:
        auth_header = request.headers.get("Authorization")
        request.state.user_id = None
        request.state.team_id = None
        request.state.org_id = None
        request.state.role = None

        app_settings = getattr(request.app.state, "settings", None)
        if auth_header and auth_header.startswith("Bearer "):
            token = auth_header[7:].strip()
            try:
                payload = decode_auth_token(token, settings=app_settings)
                request.state.user_id = payload.get("sub")
                request.state.team_id = payload.get("team_id")
                request.state.org_id = payload.get("org_id")
                request.state.role = payload.get("role")
            except Exception as exc:  # noqa: BLE001
                # Malformed/expired token - log debug; protected dependencies will reject with 401
                logger.debug("jwt_middleware_token_decode_failed", error=str(exc))

        # Validate requested team switch against authenticated user's org and membership.
        header_team = request.headers.get("X-Team-ID")
        if header_team is not None and header_team.strip() and request.state.user_id:
            raw_team = header_team.strip()
            if raw_team == "all":
                if not request.state.org_id or request.state.role != "admin":
                    return JSONResponse(
                        status_code=403,
                        content={
                            "error": "forbidden",
                            "detail": "Forbidden: all-teams scope requires organization admin role",
                        },
                    )
                request.state.team_id = None
                return await call_next(request)

            try:
                requested_team = uuid.UUID(raw_team)
            except ValueError:
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "bad_request",
                        "detail": "Invalid X-Team-ID header: must be a valid UUID",
                    },
                )

            if not request.state.org_id:
                return JSONResponse(
                    status_code=403,
                    content={
                        "error": "forbidden",
                        "detail": "Forbidden: user has no organization context",
                    },
                )

            db_pool = getattr(request.app.state, "db_pool", None)
            if db_pool is None:
                return JSONResponse(
                    status_code=403,
                    content={
                        "error": "forbidden",
                        "detail": "Forbidden: unable to verify team membership",
                    },
                )

            async with acquire_connection(db_pool, "auth") as conn:
                allowed = await verify_team_org_access(
                    conn,
                    org_id=request.state.org_id,
                    team_id=requested_team,
                    user_id=request.state.user_id,
                    role=request.state.role,
                )
            if not allowed:
                logger.warning(
                    "x_team_id_access_denied",
                    user_id=str(request.state.user_id),
                    org_id=str(request.state.org_id),
                    requested_team=str(requested_team),
                )
                return JSONResponse(
                    status_code=403,
                    content={
                        "error": "forbidden",
                        "detail": "Forbidden: team does not belong to your organization",
                    },
                )
            request.state.team_id = str(requested_team)

        return await call_next(request)
