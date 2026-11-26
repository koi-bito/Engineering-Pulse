import json
import uuid
from datetime import UTC, datetime

from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from app.auth.backend import generate_access_token
from app.config import Settings
from app.main import create_app
from app.models.user import User
from app.services.pubsub import (
    LIVE_FEED_CHANNEL,
    live_feed_channel,
    publish_live_event,
    publish_workflow_alert,
    team_alerts_channel,
)
from tests.conftest import FakeAsyncRedis, FakeKafkaProducer, FakeQueryPool, FakeS3Archive


def test_ws_feed_streams_redis_pubsub_and_cleans_up_on_disconnect() -> None:
    cfg = Settings(
        ENVIRONMENT="local",
        ES_ENABLED=False,
        GITHUB_WEBHOOK_SECRET="s",
        JIRA_WEBHOOK_SECRET="s",
    )
    fake_redis = FakeAsyncRedis()
    app = create_app(settings=cfg, rate_limit_storage_uri="memory://")
    app.state.db_pool = FakeQueryPool()
    app.state.redis = fake_redis
    app.state.s3_archive = FakeS3Archive()
    app.state.kafka_producer = FakeKafkaProducer()
    app.state.es_client = None

    tenant_org = uuid.UUID("11111111-1111-4000-8000-000000000001")
    tenant_team = uuid.UUID("11111111-1111-4000-8000-000000000011")
    user = User(
        id=uuid.uuid4(),
        email="test@pulse.io",
        hashed_password="pw",
        is_active=True,
        is_superuser=False,
        is_verified=True,
        role="member",
        org_id=tenant_org,
        team_id=tenant_team,
    )
    token = generate_access_token(user)
    expected_feed = live_feed_channel(str(tenant_org), str(tenant_team))
    expected_alerts = team_alerts_channel(str(tenant_team), str(tenant_org))

    with TestClient(app) as client, client.websocket_connect("/ws/feed") as ws:
        ws.send_json({"type": "auth", "token": token})
        for _ in range(50):
            if fake_redis.subscribers.get(expected_feed):
                break
            import time

            time.sleep(0.02)
        assert len(fake_redis.subscribers.get(expected_feed, [])) == 1
        assert len(fake_redis.subscribers.get(LIVE_FEED_CHANNEL, [])) == 0

        fake_redis.publish_sync(
            expected_feed,
            json.dumps(
                {
                    "type": "event",
                    "source": "github",
                    "event_type": "pull_request",
                    "org_id": str(tenant_org),
                    "team_id": str(tenant_team),
                    "summary": "[acme/api] PR closed: Add WS feed",
                    "timestamp": "2026-11-11T10:00:00Z",
                }
            ),
        )
        msg1 = ws.receive_json()
        assert msg1["type"] == "event"
        assert msg1["source"] == "github"
        assert msg1["event_type"] == "pull_request"
        assert msg1["data"]["summary"] == "[acme/api] PR closed: Add WS feed"

    assert fake_redis.subscribers[expected_feed] == []
    assert fake_redis.created_pubsubs[0].unsubscribed == [expected_feed, expected_alerts]
    assert fake_redis.created_pubsubs[0].closed is True
    assert len(app.state.ws_connections) == 0


def test_ws_feed_delivers_events_once_and_filters_cross_tenant() -> None:
    cfg = Settings(
        ENVIRONMENT="local",
        ES_ENABLED=False,
        GITHUB_WEBHOOK_SECRET="s",
        JIRA_WEBHOOK_SECRET="s",
    )
    fake_redis = FakeAsyncRedis()
    app = create_app(settings=cfg, rate_limit_storage_uri="memory://")
    app.state.db_pool = FakeQueryPool()
    app.state.redis = fake_redis
    app.state.s3_archive = FakeS3Archive()
    app.state.kafka_producer = FakeKafkaProducer()
    app.state.es_client = None

    tenant_org = uuid.UUID("11111111-1111-4000-8000-000000000001")
    tenant_team = uuid.UUID("11111111-1111-4000-8000-000000000011")
    other_org = uuid.UUID("22222222-2222-4000-8000-000000000002")

    user = User(
        id=uuid.uuid4(),
        email="tenant@pulse.io",
        hashed_password="pw",
        is_active=True,
        is_superuser=False,
        is_verified=True,
        role="member",
        org_id=tenant_org,
        team_id=tenant_team,
    )
    token = generate_access_token(user)
    team_channel = live_feed_channel(str(tenant_org), str(tenant_team))

    with TestClient(app) as client, client.websocket_connect("/ws/feed") as ws:
        ws.send_json({"type": "auth", "token": token})
        for _ in range(50):
            if fake_redis.subscribers.get(team_channel):
                break
            import time

            time.sleep(0.02)

        # Publish foreign event (to both team channel defensively and foreign channel)
        fake_redis.publish_sync(
            team_channel,
            json.dumps(
                {
                    "type": "event",
                    "org_id": str(other_org),
                    "team_id": str(uuid.uuid4()),
                    "summary": "Foreign tenant secret event",
                }
            ),
        )

        # Publish own tenant event via publish_live_event helper pattern (once to team + org-all)
        own_msg = json.dumps(
            {
                "type": "event",
                "org_id": str(tenant_org),
                "team_id": str(tenant_team),
                "summary": "Own tenant authorized event",
            }
        )
        fake_redis.publish_sync(team_channel, own_msg)
        fake_redis.publish_sync(live_feed_channel(str(tenant_org), None), own_msg)

        # Publish workflow alert via alerts channel
        alert_msg = json.dumps(
            {
                "type": "alert",
                "org_id": str(tenant_org),
                "team_id": str(tenant_team),
                "summary": "[CRITICAL] avg_cycle_time",
            }
        )
        fake_redis.publish_sync(team_alerts_channel(str(tenant_team), str(tenant_org)), alert_msg)

        # Client receives Own tenant event once, then alert once (never foreign, never duplicated)
        msg1 = ws.receive_json()
        assert msg1["summary"] == "Own tenant authorized event"
        msg2 = ws.receive_json()
        assert msg2["type"] == "alert"


async def test_publish_live_event_and_alert_use_scoped_channels() -> None:
    redis = FakeAsyncRedis()
    await publish_live_event(
        redis,
        source="jira",
        event_type="ticket",
        summary="[ENG-1] Done: Fix lag",
        timestamp=datetime(2026, 11, 11, 10, 0, tzinfo=UTC),
        org_id="org-1",
        team_id="team-1",
    )
    assert len(redis.published) == 2
    assert redis.published[0][0] == "live-feed:org-1:team-1"
    assert redis.published[1][0] == "live-feed:org:org-1"
    assert all(ch != LIVE_FEED_CHANNEL for ch, _ in redis.published)

    redis.published.clear()
    await publish_workflow_alert(
        redis,
        {
            "id": "a-1",
            "org_id": "org-1",
            "team_id": "team-1",
            "metric_name": "avg_cycle_time",
            "actual_value": 24.0,
            "expected_value": 5.0,
            "severity": "critical",
            "status": "active",
        },
    )
    assert [ch for ch, _ in redis.published] == ["alerts:org-1:team-1", "alerts:org:org-1"]


async def test_drain_ws_endpoint_closes_active_connections() -> None:
    cfg = Settings(
        ENVIRONMENT="local",
        ES_ENABLED=False,
        GITHUB_WEBHOOK_SECRET="s",
        JIRA_WEBHOOK_SECRET="s",
    )
    app = create_app(settings=cfg, rate_limit_storage_uri="memory://")
    app.state.db_pool = FakeQueryPool()
    app.state.redis = FakeAsyncRedis()
    app.state.s3_archive = FakeS3Archive()
    app.state.kafka_producer = FakeKafkaProducer()

    closed_calls: list[tuple[int, str]] = []

    class FakeWS:
        async def close(self, code: int = 1000, reason: str = "") -> None:
            closed_calls.append((code, reason))

    fake_socket = FakeWS()
    app.state.ws_connections = {fake_socket}

    from httpx import ASGITransport, AsyncClient

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/admin/drain-ws",
            headers={"X-Drain-Token": app.state.settings.DRAIN_SECRET},
        )
        assert res.status_code == 200
        assert res.json() == {"status": "drained", "closed_connections": 1}
        assert closed_calls == [(4000, "server restarting")]


async def test_drain_ws_forbidden_without_valid_token() -> None:
    cfg = Settings(
        ENVIRONMENT="local",
        ES_ENABLED=False,
        GITHUB_WEBHOOK_SECRET="s",
        JIRA_WEBHOOK_SECRET="s",
        DRAIN_SECRET="expected-drain-secret",
    )
    app = create_app(settings=cfg, rate_limit_storage_uri="memory://")
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        missing = await client.post("/admin/drain-ws")
        assert missing.status_code == 403
        wrong = await client.post("/admin/drain-ws", headers={"X-Drain-Token": "wrong"})
        assert wrong.status_code == 403
        assert wrong.json()["detail"] == "Forbidden: invalid or missing X-Drain-Token"
