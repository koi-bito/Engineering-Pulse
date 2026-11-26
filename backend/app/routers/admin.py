import asyncio
import hmac
from typing import Any

import structlog
from fastapi import APIRouter, HTTPException, Request, status
from fastapi.websockets import WebSocket

from app.config import get_settings

logger = structlog.get_logger(__name__)

router = APIRouter(prefix="/admin", tags=["admin"])


@router.post("/drain-ws", status_code=status.HTTP_200_OK)
async def drain_websockets(request: Request) -> dict[str, Any]:
    """Gracefully close all active client WebSocket connections before server shutdown.

    Authenticated via X-Drain-Token matching DRAIN_SECRET (avoids Docker NAT IP spoofing issues).
    """
    settings = getattr(request.app.state, "settings", None) or get_settings()
    provided = request.headers.get("X-Drain-Token") or ""
    if not settings.DRAIN_SECRET or not hmac.compare_digest(provided, settings.DRAIN_SECRET):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Forbidden: invalid or missing X-Drain-Token",
        )

    raw_conns: set[WebSocket] | None = getattr(request.app.state, "ws_connections", None)
    if not raw_conns:
        return {"status": "drained", "closed_connections": 0}

    connections = list(raw_conns)
    closed = 0
    for ws in connections:
        try:
            await ws.close(code=4000, reason="server restarting")
            closed += 1
        except Exception as exc:  # noqa: BLE001
            logger.debug("ws_drain_close_failed", error=str(exc))

    if closed > 0:
        await asyncio.sleep(2.0)

    logger.info("ws_connections_drained", closed_connections=closed)
    return {"status": "drained", "closed_connections": closed}

