"""GitHub webhook backend.

Authenticated via ``X-Hub-Signature-256``: an HMAC-SHA256 of the **raw request
body**, compared in constant time.

Triggers a reload on ``deployment_status`` events whose ``state`` is ``success``.
The repository (``owner/repo``) is mapped to one or more code locations through
``GitHubBackendConfig.repositories``. Unknown repositories are ignored.
"""

import hashlib
import hmac
from typing import Any

import structlog
from starlette.requests import Request

from dagster_codekit import DeploymentEvent
from dagster_codekit.config import GitHubBackendConfig
from dagster_codekit.core.exceptions import AuthenticationError, ConfigurationError
from dagster_codekit.core.interfaces import BackendPlugin

logger = structlog.get_logger()


class GitHubBackend(BackendPlugin):
    def __init__(self, config: GitHubBackendConfig):
        self.config = config

    def name(self) -> str:
        return "github"

    def validate_signature(self, request: Request, body: bytes = b"") -> bool:
        secret = self.config.webhook_secret
        if not secret:
            raise ConfigurationError("GitHub backend enabled but no webhook_secret configured")

        received = request.headers.get("X-Hub-Signature-256", "")
        if not received.startswith("sha256="):
            raise AuthenticationError("Missing or invalid X-Hub-Signature-256 header")

        expected = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, received):
            raise AuthenticationError("Invalid GitHub webhook signature")

        return True

    async def parse_event(self, payload: dict[str, Any]) -> list[DeploymentEvent]:
        # Infer the event from its shape so ``parse_event`` stays request-agnostic.
        if "deployment_status" in payload:
            return self._parse_deployment_status(payload)

        logger.debug("github_ignored_event", keys=sorted(payload.keys())[:8])
        return []

    def _parse_deployment_status(self, payload: dict[str, Any]) -> list[DeploymentEvent]:
        deployment_status = payload.get("deployment_status") or {}
        state = deployment_status.get("state")
        if state != "success":
            logger.debug("github_ignored_deployment_status", state=state)
            return []

        repository = payload.get("repository") or {}
        repo = repository.get("full_name", "")

        locations = self._locations_for(repo)
        if not locations:
            logger.debug("github_unknown_repo", repo=repo)
            return []

        deployment = payload.get("deployment") or {}
        sha = deployment.get("sha") or deployment_status.get("sha")
        environment = deployment.get("environment")

        image_tag = None
        deployment_payload = deployment.get("payload")
        if isinstance(deployment_payload, dict):
            image_tag = deployment_payload.get("image") or deployment_payload.get("image_tag")

        events: list[DeploymentEvent] = []
        for loc in locations:
            events.append(
                DeploymentEvent(
                    location_name=loc.name,
                    image_tag=image_tag,
                    commit_hash=sha,
                    metadata={
                        "source": "github",
                        "repo": repo,
                        "event": "deployment_status",
                        "environment": environment,
                        "grpc_host": loc.grpc_host,
                        "grpc_port": loc.grpc_port,
                    },
                )
            )

        logger.info(
            "github_deployment_received",
            repo=repo,
            environment=environment,
            locations=[loc.name for loc in locations],
        )
        return events

    def _locations_for(self, repo: str) -> list:
        for entry in self.config.repositories:
            if entry.repo == repo:
                return entry.locations
        return []
