import asyncio
import contextlib
import json
import uuid
from typing import Any

import structlog
from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.auth.backend import decode_auth_token
from app.db.pool import acquire_connection
from app.db.repositories import verify_team_org_access
from app.services.pubsub import live_feed_channel, team_alerts_channel

logger = structlog.get_logger(__name__)

router = APIRouter(tags=["websocket"])


def _normalize_ws_message(raw_data: str) -> str:
    try:
        parsed = json.loads(raw_data)
    except json.JSONDecodeError:
        return json.dumps({"type": "event", "data": {"raw": raw_data}})
    if not isinstance(parsed, dict):
        return json.dumps({"type": "event", "data": {"value": parsed}})

    parsed.setdefault("type", "event")
    if "data" not in parsed:
        data: dict[str, Any] = {}
        if "summary" in parsed:
            data["summary"] = parsed["summary"]
        if "timestamp" in parsed:
            data["timestamp"] = parsed["timestamp"]
        parsed["data"] = data
    return json.dumps(parsed)


async def _forward_pubsub(websocket: WebSocket, pubsub: Any) -> None:
    user_org_id = getattr(websocket.state, "org_id", None)
    user_team_id = getattr(websocket.state, "team_id", None)
    while True:
        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
        if message is None:
            await asyncio.sleep(0)
            continue
        raw_data = message.get("data")
        if isinstance(raw_data, bytes):
            raw_data = raw_data.decode("utf-8")
        if not isinstance(raw_data, str):
            continue

        # Defense-in-depth tenant isolation: drop mismatched or unattributed org/team messages.
        try:
            parsed = json.loads(raw_data)
            if isinstance(parsed, dict):
                data_obj = parsed.get("data") if isinstance(parsed.get("data"), dict) else {}
                evt_org = parsed.get("org_id") or data_obj.get("org_id")
                evt_team = parsed.get("team_id") or data_obj.get("team_id")
                if user_org_id and (not evt_org or str(evt_org) != str(user_org_id)):
                    continue
                if user_team_id and (not evt_team or str(evt_team) != str(user_team_id)):
                    continue
        except (json.JSONDecodeError, TypeError):
            pass

        await websocket.send_text(_normalize_ws_message(raw_data))


async def _receive_client_messages(websocket: WebSocket) -> None:
    while True:
        raw = await websocket.receive_text()
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict) and payload.get("type") == "ping":
            await websocket.send_json({"type": "pong"})


@router.websocket("/ws/feed")
async def websocket_feed(websocket: WebSocket) -> None:
    await websocket.accept()

    # Phase 3A: Require first message to be { "type": "auth", "token": "<access_token>" }
    try:
        raw_first = await asyncio.wait_for(websocket.receive_text(), timeout=5.0)
        auth_payload = json.loads(raw_first)
        if (
            not isinstance(auth_payload, dict)
            or auth_payload.get("type") != "auth"
            or not auth_payload.get("token")
        ):
            logger.warning("ws_auth_rejected", reason="invalid_auth_payload")
            await websocket.close(code=4401, reason="Unauthorized: Expected auth frame")
            return

        token = str(auth_payload["token"])
        app_settings = getattr(websocket.app.state, "settings", None)
        claims = decode_auth_token(token, settings=app_settings)
    except (TimeoutError, Exception) as exc:  # noqa: BLE001
        logger.warning("ws_auth_failed", error=str(exc))
        with contextlib.suppress(Exception):
            await websocket.close(code=4401, reason="Unauthorized")
        return

    # User authenticated; optionally resolve requested team_id switch inside auth frame.
    user_id = claims.get("sub")
    org_id = claims.get("org_id")
    role = claims.get("role")
    active_team_id = claims.get("team_id")

    if "team_id" in auth_payload:
        req_team = auth_payload.get("team_id")
        if req_team in (None, "", "all"):
            if role == "admin" or active_team_id is None:
                active_team_id = None
            else:
                await websocket.close(code=4401, reason="Team access denied")
                return
        else:
            try:
                parsed_team = uuid.UUID(str(req_team).strip())
            except ValueError:
                await websocket.close(code=4401, reason="Invalid team_id")
                return
            db_pool = getattr(websocket.app.state, "db_pool", None)
            if not org_id or not db_pool:
                await websocket.close(code=4401, reason="Team access denied")
                return
            async with acquire_connection(db_pool, "ws") as conn:
                allowed = await verify_team_org_access(
                    conn, org_id=org_id, team_id=parsed_team, user_id=user_id, role=role
                )
            if not allowed:
                await websocket.close(code=4401, reason="Team access denied")
                return
            active_team_id = str(parsed_team)

    websocket.state.user_id = user_id
    websocket.state.org_id = org_id
    websocket.state.team_id = active_team_id
    websocket.state.role = role

    connections: set[WebSocket] | None = getattr(websocket.app.state, "ws_connections", None)
    if connections is not None:
        connections.add(websocket)

    redis_client = websocket.app.state.redis
    pubsub = redis_client.pubsub()
    channels = [
        live_feed_channel(org_id=org_id, team_id=active_team_id),
        team_alerts_channel(team_id=active_team_id, org_id=org_id),
    ]
    await pubsub.subscribe(*channels)
    logger.info(
        "ws_client_connected",
        channels=channels,
        user_id=claims.get("sub"),
    )

    receiver = asyncio.create_task(_receive_client_messages(websocket))
    forwarder = asyncio.create_task(_forward_pubsub(websocket, pubsub))
    try:
        done, pending = await asyncio.wait(
            {receiver, forwarder},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        for task in done:
            exc = task.exception()
            if exc is not None and not isinstance(exc, WebSocketDisconnect):
                raise exc
    except WebSocketDisconnect:
        pass
    finally:
        if connections is not None:
            connections.discard(websocket)
        with contextlib.suppress(Exception):
            await pubsub.unsubscribe(*channels)
        with contextlib.suppress(Exception):
            await pubsub.aclose()
        logger.info("ws_client_disconnected", channels=channels)
