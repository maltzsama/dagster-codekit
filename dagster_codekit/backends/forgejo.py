"""Forgejo (Gitea fork) CI/CD webhook backend.

Two payload modes:

* ``custom`` -- a simple JSON payload posted from a Forgejo Actions step after a
  build/push succeeds. Authenticated via a shared secret header.
* ``native`` -- Forgejo's native webhook payload.

Both produce reload events (``location_name`` + gRPC target in metadata).
"""

import hmac
from typing import Any

import structlog
from starlette.requests import Request

from dagster_codekit import DeploymentEvent
from dagster_codekit.config import ForgejoBackendConfig
from dagster_codekit.core.exceptions import AuthenticationError, ConfigurationError
from dagster_codekit.core.interfaces import BackendPlugin

logger = structlog.get_logger()


class ForgejoBackend(BackendPlugin):
    def __init__(self, config: ForgejoBackendConfig):
        self.config = config

    def name(self) -> str:
        return "forgejo"

    def validate_signature(self, request: Request, body: bytes = b"") -> bool:
        secret = self.config.webhook_secret
        if not secret:
            raise ConfigurationError("Forgejo backend enabled but no webhook_secret configured")

        received = request.headers.get("X-Forgejo-Webhook-Secret", "")
        if not received:
            raise AuthenticationError("Missing X-Forgejo-Webhook-Secret header")

        if not hmac.compare_digest(secret, received):
            raise AuthenticationError("Invalid Forgejo webhook secret")

        return True

    async def parse_event(self, payload: dict[str, Any]) -> list[DeploymentEvent]:
        if self.config.payload_mode == "custom":
            event = self._parse_custom_payload(payload)
        else:
            event = self._parse_native_payload(payload)
        return [event] if event else []

    def _grpc_metadata(self, payload: dict[str, Any]) -> dict[str, Any]:
        metadata: dict[str, Any] = {}
        if payload.get("grpc_host"):
            metadata["grpc_host"] = payload["grpc_host"]
            metadata["grpc_port"] = int(payload.get("grpc_port", 4000))
        return metadata

    def _parse_custom_payload(self, payload: dict[str, Any]) -> DeploymentEvent | None:
        location_name = payload.get("location_name")
        image_tag = payload.get("image_tag")

        if not location_name:
            raise ConfigurationError(
                "Custom Forgejo payload missing required field 'location_name'"
            )
        if not image_tag:
            raise ConfigurationError(
                "Custom Forgejo payload missing required field 'image_tag'"
            )

        return DeploymentEvent(
            location_name=location_name,
            image_tag=image_tag,
            commit_hash=payload.get("commit_hash"),
            metadata={
                "source": "forgejo",
                "repository": payload.get("repository", ""),
                "forgejo_actor": payload.get("actor", ""),
                **self._grpc_metadata(payload),
            },
        )

    def _parse_native_payload(self, payload: dict[str, Any]) -> DeploymentEvent | None:
        action = payload.get("action", "")
        if action not in ("published", "completed", "created"):
            logger.debug("forgejo_native_ignored_action", action=action)
            return None

        repo = payload.get("repository", {})
        repo_full_name = repo.get("full_name", "")

        package = payload.get("package", {})
        location_name = package.get("name") or repo.get("name") or payload.get("location_name")
        if not location_name:
            raise ConfigurationError(
                "Forgejo native payload missing location name. "
                "Set package name or add 'location_name' to the payload."
            )

        image_tag = (
            f"{repo_full_name}:{payload.get('release', {}).get('tag_name', 'latest')}"
            if payload.get("release")
            else f"{repo_full_name}:latest"
        )

        return DeploymentEvent(
            location_name=location_name,
            image_tag=image_tag,
            commit_hash=repo.get("default_branch"),
            metadata={
                "source": "forgejo",
                "repository": repo_full_name,
                "forgejo_action": action,
                **self._grpc_metadata(payload),
            },
        )
