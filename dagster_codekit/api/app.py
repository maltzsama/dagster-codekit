"""FastAPI application for dagster-codekit.

Receives deploy webhooks, health-checks the code server, triggers a reload via
the public Dagster GraphQL API, and verifies the location reaches LOADED.
"""

from contextlib import asynccontextmanager
from typing import Any

import structlog
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, Field
from starlette.responses import Response

from dagster_codekit.__version__ import __version__
from dagster_codekit.api.middleware import MemoryRateLimiter, RateLimitMiddleware, RedisRateLimiter
from dagster_codekit.api.schemas import DeploymentEvent
from dagster_codekit.backends.registry import BackendRegistry
from dagster_codekit.config import load_config
from dagster_codekit.core.exceptions import (
    AuthenticationError,
    ConfigurationError,
    ConnectionError,
    ReloadError,
    TimeoutError,
    ValidationError,
)
from dagster_codekit.db.models import CodeLocation, Deployment, db_session, init_db
from dagster_codekit.utils.health import wait_for_grpc_server
from dagster_codekit.utils.metrics import (
    deployments_total,
    get_metrics_response,
    locations_count,
    reloads_total,
)
from dagster_codekit.utils.reloader import DagsterReloader

logger = structlog.get_logger(__name__)

cfg = load_config("config.yaml")

backend_registry: BackendRegistry | None = None
reloader: DagsterReloader | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global backend_registry, reloader

    logger.info("startup", msg="Initializing dagster-codekit...")
    init_db(cfg.database.url)
    backend_registry = BackendRegistry(cfg.backends)
    reloader = DagsterReloader(
        cfg.dagster.webserver_url,
        cfg.dagster.webserver_auth,
        verify_timeout=cfg.dagster.reload_verify_timeout,
        poll_interval=cfg.dagster.reload_poll_interval,
    )

    logger.info(
        "codekit_ready",
        backends=backend_registry.names,
        dagster=cfg.dagster.webserver_url,
    )

    yield

    logger.info("shutdown", msg="Stopping dagster-codekit...")


app = FastAPI(title="Dagster Codekit", version=__version__, lifespan=lifespan)

MAX_BODY_SIZE = 10 * 1024 * 1024

# -- rate limiting ---------------------------------------------------------

if cfg.rate_limit.enabled:
    if cfg.rate_limit.backend == "redis":
        if not cfg.rate_limit.redis_url:
            logger.warning(
                "rate_limit_redis_missing_url",
                msg="Redis backend selected but no redis_url configured",
            )
        else:
            limiter = RedisRateLimiter(
                cfg.rate_limit.requests_per_minute,
                cfg.rate_limit.redis_url,
            )
            app.add_middleware(RateLimitMiddleware, limiter=limiter, key_by=cfg.rate_limit.key_by)
    else:
        limiter = MemoryRateLimiter(cfg.rate_limit.requests_per_minute)
        app.add_middleware(RateLimitMiddleware, limiter=limiter, key_by=cfg.rate_limit.key_by)


# -- inbound auth ----------------------------------------------------------


def verify_token(authorization: str = Header(None)) -> bool:
    if not cfg.auth.enabled:
        return True

    if not authorization:
        raise HTTPException(status_code=401, detail="Missing Authorization Header")

    try:
        scheme, token = authorization.split()
    except ValueError:
        raise HTTPException(status_code=401, detail="Invalid Header Format") from None

    if scheme.lower() != "bearer":
        raise HTTPException(status_code=401, detail="Invalid Auth Scheme")
    if token not in cfg.auth.tokens:
        raise HTTPException(status_code=403, detail="Invalid Token")
    return True


# -- deployment flow -------------------------------------------------------


class DeployRequest(BaseModel):
    location_name: str = Field(..., description="Dagster code location name")
    image_tag: str | None = None
    commit_hash: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


def _record_deployment(event: DeploymentEvent) -> None:
    with db_session():
        location, _ = CodeLocation.get_or_create(name=event.location_name)
        if event.image_tag:
            location.image = event.image_tag
        location.save()
        Deployment.create(
            location=location,
            image_tag=event.image_tag,
            commit_hash=event.commit_hash,
        )
    deployments_total.labels(location=event.location_name).inc()


async def _maybe_health_check(event: DeploymentEvent) -> None:
    host = event.metadata.get("grpc_host")
    if not host:
        return
    port = int(event.metadata.get("grpc_port", 4000))
    await wait_for_grpc_server(
        host,
        port,
        timeout=cfg.dagster.health_timeout,
        use_tls=cfg.dagster.grpc_tls,
        check_interval=cfg.dagster.health_interval,
    )


async def _process_deployment(event: DeploymentEvent) -> None:
    _record_deployment(event)
    await _maybe_health_check(event)

    try:
        await reloader.reload_location(event.location_name)
        await reloader.verify_location_loaded(event.location_name)
        reloads_total.labels(location=event.location_name, status="success").inc()
    except Exception:
        reloads_total.labels(location=event.location_name, status="failure").inc()
        raise


# -- routes ----------------------------------------------------------------


@app.post("/deploy", dependencies=[Depends(verify_token)])
async def receive_deployment(payload: DeployRequest):
    event = DeploymentEvent(
        location_name=payload.location_name,
        image_tag=payload.image_tag,
        commit_hash=payload.commit_hash,
        metadata=payload.metadata,
    )
    logger.info("deploy_received", location=event.location_name, image=event.image_tag)

    try:
        await _process_deployment(event)
    except (ReloadError, TimeoutError) as e:
        logger.error("deploy_reload_failed", location=event.location_name, error=str(e))
        raise HTTPException(status_code=502, detail=str(e)) from e
    except (ConfigurationError, ConnectionError, AuthenticationError) as e:
        logger.error("deploy_upstream_failed", location=event.location_name, error=str(e))
        raise HTTPException(status_code=502, detail=str(e)) from e

    return {
        "status": "success",
        "location": event.location_name,
        "message": "Deployment recorded and code location reloaded",
    }


@app.post("/webhooks/{backend_name}")
async def receive_webhook(backend_name: str, request: Request):
    backend = backend_registry.get(backend_name) if backend_registry else None
    if not backend:
        raise HTTPException(status_code=404, detail=f"Backend '{backend_name}' not found")

    raw = await request.body()
    if len(raw) > MAX_BODY_SIZE:
        raise HTTPException(status_code=413, detail="Request body too large")

    try:
        backend.validate_signature(request, raw)
    except AuthenticationError as e:
        raise HTTPException(status_code=401, detail=str(e)) from e
    except ConfigurationError as e:
        raise HTTPException(status_code=500, detail=str(e)) from e

    import json

    try:
        payload = json.loads(raw) if raw else {}
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid JSON body") from None

    try:
        events = await backend.parse_event(payload)
    except ValidationError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except ConfigurationError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    if not events:
        return {"status": "ignored", "message": "Event does not represent a completed deployment"}

    processed = []
    for event in events:
        try:
            await _process_deployment(event)
        except (ReloadError, TimeoutError, ConnectionError, AuthenticationError) as e:
            logger.error("webhook_reload_failed", backend=backend_name, error=str(e))
            raise HTTPException(status_code=502, detail=str(e)) from e
        processed.append(event.location_name)

    return {
        "status": "success",
        "backend": backend_name,
        "locations": processed,
        "message": "Webhook processed and code locations reloaded",
    }


@app.get("/health/live")
def liveness_check():
    return {"status": "alive"}


@app.get("/health/ready")
def readiness_check():
    db_ok = False
    db_error = None
    try:
        with db_session():
            CodeLocation.select().limit(1).count()
        db_ok = True
    except Exception as e:
        db_error = str(e)

    status_code = 200 if db_ok else 503
    return {
        "status": "ready" if db_ok else "not ready",
        "checks": {"database": {"ok": db_ok, "error": db_error}},
    }, status_code


@app.get("/health")
async def health_check():
    db_ok = False
    db_error = None
    try:
        with db_session():
            CodeLocation.select().limit(1).count()
        db_ok = True
    except Exception as e:
        db_error = str(e)

    dagster_ok = await reloader.check_connection() if reloader else False

    all_ok = db_ok and dagster_ok
    status_code = 200 if all_ok else 503
    return {
        "status": "healthy" if all_ok else "degraded",
        "version": __version__,
        "checks": {
            "database": {"ok": db_ok, "error": db_error},
            "dagster_webserver": {"ok": dagster_ok},
        },
    }, status_code


@app.get("/metrics")
def metrics():
    with db_session():
        locations_count.set(CodeLocation.select().count())
    return Response(content=get_metrics_response(), media_type="text/plain")


@app.get("/locations")
def list_locations():
    with db_session():
        locations = [
            {
                "name": loc.name,
                "image": loc.image,
                "updated_at": loc.updated_at.isoformat() if loc.updated_at else None,
            }
            for loc in CodeLocation.select().order_by(CodeLocation.name)
        ]
    return {"locations": locations}


@app.get("/locations/{name}/deployments")
def list_deployments(name: str):
    with db_session():
        location = CodeLocation.get_or_none(CodeLocation.name == name)
        if not location:
            raise HTTPException(status_code=404, detail=f"Location '{name}' not found")
        deployments = [
            {
                "id": d.id,
                "image_tag": d.image_tag,
                "commit_hash": d.commit_hash,
                "created_at": d.created_at.isoformat() if d.created_at else None,
            }
            for d in Deployment.select()
            .where(Deployment.location == location)
            .order_by(Deployment.created_at.desc())
        ]
    return {"location": name, "deployments": deployments}


@app.delete("/locations/{name}", dependencies=[Depends(verify_token)])
def delete_location(name: str):
    with db_session():
        location = CodeLocation.get_or_none(CodeLocation.name == name)
        if not location:
            raise HTTPException(status_code=404, detail=f"Location '{name}' not found")
        removed = Deployment.delete().where(Deployment.location == location).execute()
        location.delete_instance()
    logger.info("location_deleted", location=name, deployments_removed=removed)
    return {
        "status": "success",
        "message": f"Location '{name}' and {removed} deployments deleted",
    }
