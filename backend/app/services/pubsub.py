import json
from datetime import UTC, datetime
from typing import Any

LIVE_FEED_CHANNEL = "live-feed"


def live_feed_channel(org_id: str | None = None, team_id: str | None = None) -> str:
    if org_id and team_id:
        return f"{LIVE_FEED_CHANNEL}:{org_id}:{team_id}"
    if org_id:
        return f"{LIVE_FEED_CHANNEL}:org:{org_id}"
    if team_id:
        return f"{LIVE_FEED_CHANNEL}:team:{team_id}"
    return LIVE_FEED_CHANNEL


def team_alerts_channel(team_id: str | None = None, org_id: str | None = None) -> str:
    if org_id and team_id:
        return f"alerts:{org_id}:{team_id}"
    if org_id:
        return f"alerts:org:{org_id}"
    if team_id:
        return f"alerts:{team_id}"
    return "alerts"


def _to_utc_iso(value: datetime) -> str:
    utc_dt = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return utc_dt.isoformat().replace("+00:00", "Z")


async def publish_live_event(
    redis_client: Any,
    *,
    source: str,
    event_type: str,
    summary: str,
    timestamp: datetime,
    team_id: str | None = None,
    org_id: str | None = None,
    data: dict[str, Any] | None = None,
) -> None:
    iso_timestamp = _to_utc_iso(timestamp)
    payload_data = {
        "summary": summary,
        "timestamp": iso_timestamp,
        "team_id": team_id,
        "org_id": org_id,
        **(data or {}),
    }
    message = {
        "type": "event",
        "source": source,
        "event_type": event_type,
        "summary": summary,
        "timestamp": iso_timestamp,
        "team_id": team_id,
        "org_id": org_id,
        "data": payload_data,
    }
    msg_json = json.dumps(message)
    primary_channel = live_feed_channel(org_id=org_id, team_id=team_id)
    await redis_client.publish(primary_channel, msg_json)
    if org_id and team_id:
        # Also fan out to org-wide subscribers ("All Teams") without double-delivering to single-team sockets.
        await redis_client.publish(live_feed_channel(org_id=org_id, team_id=None), msg_json)


async def publish_workflow_alert(
    redis_client: Any,
    alert: dict[str, Any],
) -> None:
    org_id = str(alert.get("org_id")) if alert.get("org_id") else None
    team_id = str(alert.get("team_id")) if alert.get("team_id") else None
    now_iso = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    message = {
        "type": "alert",
        "source": "anomaly_detector",
        "event_type": "workflow_alert",
        "summary": f"[{alert.get('severity', 'warning').upper()}] {alert.get('metric_name')}: actual {alert.get('actual_value')} vs expected {alert.get('expected_value')}",
        "timestamp": alert.get("resolved_at") or alert.get("created_at") or now_iso,
        "org_id": org_id,
        "team_id": team_id,
        "data": {
            "alert": alert,
            "org_id": org_id,
            "team_id": team_id,
            "metric_name": alert.get("metric_name"),
            "actual_value": alert.get("actual_value"),
            "expected_value": alert.get("expected_value"),
            "severity": alert.get("severity"),
            "status": alert.get("status"),
            "group_id": str(alert.get("group_id")) if alert.get("group_id") else None,
            "details": alert.get("details") or {},
        },
    }
    encoded = json.dumps(message, default=str)
    await redis_client.publish(team_alerts_channel(team_id=team_id, org_id=org_id), encoded)
    if org_id and team_id:
        await redis_client.publish(team_alerts_channel(team_id=None, org_id=org_id), encoded)
