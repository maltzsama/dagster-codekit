"""ArgoCD webhook backend.

Authenticated via the ``X-Argocd-Webhook-Secret`` header. Only synced/healthy
ArgoCD apps labeled ``dagster.io/code-location=true`` are turned into reload
events.
"""

import hmac
from typing import Any

import structlog
from starlette.requests import Request

from dagster_codekit import DeploymentEvent
from dagster_codekit.config import ArgoCDBackendConfig
from dagster_codekit.core.exceptions import AuthenticationError, ConfigurationError, ValidationError
from dagster_codekit.core.interfaces import BackendPlugin

logger = structlog.get_logger()


class ArgoCDBackend(BackendPlugin):
    def __init__(self, config: ArgoCDBackendConfig):
        self.config = config

    def name(self) -> str:
        return "argocd"

    def validate_signature(self, request: Request, body: bytes = b"") -> bool:
        secret = self.config.webhook_secret
        if not secret:
            raise ConfigurationError("ArgoCD backend enabled but no webhook_secret configured")

        received = request.headers.get("X-Argocd-Webhook-Secret", "")
        if not hmac.compare_digest(secret, received):
            raise AuthenticationError("Invalid ArgoCD webhook secret.")

        return True

    async def parse_event(self, payload: dict[str, Any]) -> list[DeploymentEvent]:
        app = payload.get("app", {})
        if not app:
            raise ValidationError("Invalid payload: missing 'app' field.")

        meta = app.get("metadata", {})
        labels = meta.get("labels", {})
        name = meta.get("name", "unknown")

        if labels.get("dagster.io/code-location") != "true":
            logger.debug("argocd_ignored_no_label", app=name)
            return []

        status = app.get("status", {})
        sync_status = status.get("sync", {}).get("status")
        health_status = status.get("health", {}).get("status")

        if sync_status != "Synced" or health_status != "Healthy":
            logger.debug("argocd_ignored_status", app=name, sync=sync_status, health=health_status)
            return []

        location_name = labels.get("dagster.io/location-name")
        if not location_name:
            raise ConfigurationError(
                f"App '{name}' missing required label 'dagster.io/location-name'"
            )

        image_tag = labels.get("dagster.io/image-tag", labels.get("dagster.io/image"))

        namespace = meta.get("namespace", "dagster")
        default_host = f"{name}.{namespace}.svc.cluster.local"
        grpc_host = labels.get("dagster.io/grpc-host", default_host)
        grpc_port = int(labels.get("dagster.io/grpc-port", "4000"))

        return [
            DeploymentEvent(
                location_name=location_name,
                image_tag=image_tag,
                commit_hash=labels.get("dagster.io/commit"),
                metadata={
                    "argocd_app": name,
                    "source": "argocd",
                    "grpc_host": grpc_host,
                    "grpc_port": grpc_port,
                },
            )
        ]
