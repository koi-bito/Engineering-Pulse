import hashlib
import json
from collections.abc import Awaitable, Callable
from typing import Any

from app.services.metrics import record_cache_lookup

PRS_MERGED_TODAY_KEY = "metrics:prs_merged_today"
AVG_CYCLE_TIME_7D_KEY = "metrics:avg_cycle_time_7d"
METRICS_SUMMARY_KEY = "metrics:summary"
METRICS_CACHE_TTL_SECONDS = 300
SPRINT_CACHE_TTL_SECONDS = 60
SEARCH_CACHE_TTL_SECONDS = 60
SUPPORTED_METRIC_RANGES = ("7d", "14d", "30d", "90d")


def tenant_prefix(org_id: Any | None = None, team_id: Any | None = None) -> str:
    if team_id:
        return f"{org_id}:{team_id}:" if org_id else f"team:{team_id}:"
    if org_id:
        return f"org:{org_id}:all:"
    return "global:"


def metrics_summary_key(org_id: Any | None = None, team_id: Any | None = None) -> str:
    return f"{tenant_prefix(org_id, team_id)}metrics:summary"


def sprint_active_key(
    project_key: str,
    org_id: Any | None = None,
    team_id: Any | None = None,
) -> str:
    return f"{tenant_prefix(org_id, team_id)}sprint:active:{project_key}"


def metrics_prs_key(
    range_str: str,
    org_id: Any | None = None,
    team_id: Any | None = None,
) -> str:
    return f"{tenant_prefix(org_id, team_id)}metrics:prs:{range_str}"


def metrics_cycle_time_key(
    range_str: str,
    org_id: Any | None = None,
    team_id: Any | None = None,
) -> str:
    return f"{tenant_prefix(org_id, team_id)}metrics:cycle_time:{range_str}"


def search_cache_key(
    query: str,
    limit: int = 20,
    org_id: Any | None = None,
    team_id: Any | None = None,
    type_filter: str | None = None,
    author_filter: str | None = None,
    range_str: str | None = None,
) -> str:
    filter_sig = f"{type_filter or ''}:{author_filter or ''}:{range_str or ''}"
    composite = f"{query.strip().lower()}:{filter_sig}"
    digest = hashlib.sha256(composite.encode("utf-8")).hexdigest()[:16]
    return f"{tenant_prefix(org_id, team_id)}search:{digest}:{limit}"


async def get_cached_json(redis_client: Any, key: str) -> Any | None:
    raw = await redis_client.get(key)
    if raw is None:
        return None
    return json.loads(raw)


async def set_cached_json(
    redis_client: Any,
    key: str,
    value: Any,
    ttl_seconds: int,
) -> None:
    await redis_client.set(key, json.dumps(value), ex=ttl_seconds)


async def get_or_compute_cached(
    redis_client: Any,
    key: str,
    ttl_seconds: int,
    loader: Callable[[], Awaitable[Any]],
) -> tuple[Any, bool]:
    """Read-through cache lookup returning (value, cache_hit) and updating hit ratio."""
    cached = await get_cached_json(redis_client, key)
    if cached is not None:
        record_cache_lookup(True)
        return cached, True

    record_cache_lookup(False)
    value = await loader()
    await set_cached_json(redis_client, key, value, ttl_seconds)
    return value, False


async def invalidate_metrics_cache(
    redis_client: Any,
    project_key: str | None = None,
    org_id: Any | None = None,
    team_id: Any | None = None,
) -> None:
    def _scoped_keys(pfx: str, oid: Any | None = None, tid: Any | None = None) -> list[str]:
        scoped = [
            f"{pfx}{PRS_MERGED_TODAY_KEY}",
            f"{pfx}{AVG_CYCLE_TIME_7D_KEY}",
            metrics_summary_key(oid, tid) if oid or tid else f"{pfx}{METRICS_SUMMARY_KEY}",
            sprint_active_key("all", oid, tid) if oid or tid else f"{pfx}sprint:active:all",
            *(
                metrics_prs_key(r, oid, tid) if oid or tid else f"{pfx}metrics:prs:{r}"
                for r in SUPPORTED_METRIC_RANGES
            ),
            *(
                metrics_cycle_time_key(r, oid, tid)
                if oid or tid
                else f"{pfx}metrics:cycle_time:{r}"
                for r in SUPPORTED_METRIC_RANGES
            ),
        ]
        if project_key:
            scoped.append(
                sprint_active_key(project_key, oid, tid)
                if oid or tid
                else f"{pfx}sprint:active:{project_key}"
            )
        return scoped

    # Delete legacy unprefixed keys plus global/team/org-all namespaces affected by this write.
    keys = _scoped_keys("") + _scoped_keys(tenant_prefix(None, None))
    if org_id or team_id:
        keys.extend(_scoped_keys(tenant_prefix(org_id, team_id), org_id, team_id))
    if org_id and team_id:
        keys.extend(_scoped_keys(tenant_prefix(org_id, None), org_id, None))

    await redis_client.delete(*dict.fromkeys(keys))
