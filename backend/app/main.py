import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import redis.asyncio as redis_async
import structlog
from aiokafka.errors import KafkaError
from botocore.exceptions import BotoCoreError, ClientError
from elasticsearch import AsyncElasticsearch
from fastapi import FastAPI, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_fastapi_instrumentator import Instrumentator
from slowapi.errors import RateLimitExceeded
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.auth.backend import configure_auth_settings
from app.auth.middleware import JWTAuthMiddleware
from app.config import Settings, get_settings
from app.db.pool import create_pg_pool
from app.routers.admin import router as admin_router
from app.routers.alerts import router as alerts_router
from app.routers.auth import (
    auth_limiter,
    configure_auth_limiter,
)
from app.routers.auth import (
    router as auth_router,
)
from app.routers.metrics import router as metrics_router
from app.routers.tenants import router as tenants_router
from app.routers.webhooks import router as webhooks_router
from app.routers.ws import router as ws_router
from app.services.kafka_producer import KafkaEventProducer
from app.services.metrics import refresh_kafka_consumer_lag
from app.services.rate_limit import configure_webhook_limiter, webhook_limiter
from app.services.s3_archive import S3ArchiveService

logger = structlog.get_logger(__name__)

_HTTP_ERROR_CODES = {
    400: "bad_request",
    401: "unauthorized",
    404: "not_found",
    422: "validation_error",
    429: "rate_limit_exceeded",
    500: "internal_server_error",
}


def _configure_logging(environment: str) -> None:
    renderer = (
        structlog.dev.ConsoleRenderer()
        if environment == "local"
        else structlog.processors.JSONRenderer()
    )
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.add_log_level,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            logging.DEBUG if environment == "local" else logging.INFO
        ),
    )


def _error_payload(error: str, detail: object, retry_after: int | None = None) -> dict[str, object]:
    body: dict[str, object] = {"error": error, "detail": detail}
    if retry_after is not None:
        body["retry_after"] = retry_after
    return body


def _register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        code = _HTTP_ERROR_CODES.get(exc.status_code, "http_error")
        return JSONResponse(
            status_code=exc.status_code,
            content=_error_payload(code, exc.detail),
            headers=exc.headers,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        _: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=_error_payload("validation_error", exc.errors()),
        )

    @app.exception_handler(RateLimitExceeded)
    async def rate_limit_handler(request: Request, exc: RateLimitExceeded) -> JSONResponse:
        extra_headers: dict[str, str] = {}
        retry_after: int | None = None
        limiter = getattr(request.app.state, "auth_limiter", None) or getattr(
            request.app.state, "limiter", None
        )
        view_rate_limit = getattr(request.state, "view_rate_limit", None)
        if limiter is not None and view_rate_limit is not None:
            header_probe = limiter._inject_headers(Response(), view_rate_limit)
            extra_headers = {
                k: v
                for k, v in header_probe.headers.items()
                if k.lower() not in ("content-length", "content-type")
            }
            retry_after_header = header_probe.headers.get("Retry-After")
            if retry_after_header and retry_after_header.isdigit():
                retry_after = int(retry_after_header)
        return JSONResponse(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            content=_error_payload(
                "rate_limit_exceeded",
                f"Rate limit exceeded: {exc.detail}",
                retry_after=retry_after,
            ),
            headers=extra_headers,
        )

    @app.exception_handler(Exception)
    async def unhandled_exception_handler(_: Request, exc: Exception) -> JSONResponse:
        logger.error("unhandled_exception", error=str(exc))
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content=_error_payload("internal_server_error", "Internal server error"),
        )


async def _kafka_lag_loop(bootstrap_servers: str, interval_seconds: float = 15.0) -> None:
    while True:
        try:
            await refresh_kafka_consumer_lag(bootstrap_servers)
        except (KafkaError, OSError, TimeoutError) as exc:
            logger.debug("kafka_lag_refresh_skipped", error=str(exc))
        await asyncio.sleep(interval_seconds)


def create_app(
    settings: Settings | None = None,
    rate_limit_storage_uri: str | None = None,
) -> FastAPI:
    cfg = settings or get_settings()
    _configure_logging(cfg.ENVIRONMENT)
    configure_auth_settings(cfg)

    configure_webhook_limiter(
        webhook_limiter,
        storage_uri=rate_limit_storage_uri or cfg.REDIS_URL,
        rate_limit=cfg.WEBHOOK_RATE_LIMIT,
    )
    configure_auth_limiter(rate_limit_storage_uri or cfg.REDIS_URL, settings=cfg)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        owns_db_pool = not hasattr(application.state, "db_pool")
        owns_redis = not hasattr(application.state, "redis")
        owns_kafka = not hasattr(application.state, "kafka_producer")
        owns_es = not hasattr(application.state, "es_client")

        if owns_db_pool:
            application.state.db_pool = await create_pg_pool(
                cfg.DATABASE_URL, service="api", min_size=5, max_size=10
            )
        if owns_redis:
            application.state.redis = redis_async.from_url(
                cfg.REDIS_URL, decode_responses=True
            )
        if owns_es:
            application.state.es_client = (
                AsyncElasticsearch(cfg.ELASTICSEARCH_URL) if cfg.ES_ENABLED else None
            )
        if not hasattr(application.state, "s3_archive"):
            application.state.s3_archive = S3ArchiveService(
                bucket_name=cfg.S3_BUCKET_NAME,
                region=cfg.AWS_REGION,
                endpoint_url=cfg.s3_endpoint_url,
            )
            try:
                await application.state.s3_archive.ensure_bucket()
            except (ClientError, BotoCoreError, OSError) as exc:
                logger.warning("s3_bucket_init_failed", error=str(exc))

        lag_task: asyncio.Task[None] | None = None
        if owns_kafka:
            producer = KafkaEventProducer(cfg.KAFKA_BOOTSTRAP_SERVERS)
            await producer.start()
            application.state.kafka_producer = producer
            lag_task = asyncio.create_task(_kafka_lag_loop(cfg.KAFKA_BOOTSTRAP_SERVERS))

        scheduler: Any = None
        if owns_db_pool:
            try:
                from apscheduler.schedulers.asyncio import AsyncIOScheduler

                from app.services.anomaly_detector import run_snapshot_and_anomaly_cycle

                async def _scheduled_anomaly_job() -> None:
                    await run_snapshot_and_anomaly_cycle(
                        application.state.db_pool,
                        getattr(application.state, "redis", None),
                    )

                scheduler = AsyncIOScheduler()
                scheduler.add_job(
                    _scheduled_anomaly_job,
                    "interval",
                    hours=1,
                    id="anomaly_hourly_job",
                    next_run_time=datetime.now(UTC),
                    max_instances=1,
                    coalesce=True,
                )
                scheduler.start()
                application.state.scheduler = scheduler
            except Exception as exc:  # noqa: BLE001
                logger.warning("scheduler_init_failed", error=str(exc))

        try:
            yield
        finally:
            if scheduler is not None:
                scheduler.shutdown(wait=False)
            if lag_task is not None:
                lag_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await lag_task
            if owns_kafka and hasattr(application.state, "kafka_producer"):
                await application.state.kafka_producer.stop()
            if owns_es and getattr(application.state, "es_client", None) is not None:
                await application.state.es_client.close()
            if owns_redis and hasattr(application.state, "redis"):
                await application.state.redis.aclose()
            if owns_db_pool and hasattr(application.state, "db_pool"):
                await application.state.db_pool.close()

    app = FastAPI(title="Engineering Pulse API", version="0.1.0", lifespan=lifespan)
    app.state.settings = cfg
    app.state.limiter = webhook_limiter
    app.state.auth_limiter = auth_limiter
    app.state.ws_connections = set()

    _register_exception_handlers(app)

    app.add_middleware(JWTAuthMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cfg.cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Team-ID"],
    )

    app.include_router(auth_router)
    app.include_router(webhooks_router)
    app.include_router(metrics_router)
    app.include_router(tenants_router)
    app.include_router(alerts_router)
    app.include_router(ws_router)
    app.include_router(admin_router)

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {
            "status": "ok",
            "environment": cfg.ENVIRONMENT,
            "timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        }

    Instrumentator().instrument(app).expose(app)

    return app


app = create_app()
