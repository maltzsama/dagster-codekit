"""Core interfaces for dagster-codekit backends."""

from abc import ABC, abstractmethod
from typing import Any

from starlette.requests import Request

from dagster_codekit import DeploymentEvent


class BackendPlugin(ABC):
    """
    Abstract base class for CI/CD backend plugins.

    A backend validates an incoming webhook and turns it into zero or more
    ``DeploymentEvent``s. The readiness check and reload are handled centrally
    by the API server, so backends stay dumb.
    """

    def __init__(self, config: Any):
        self.config = config

    @abstractmethod
    def name(self) -> str:
        """Return unique name for this backend (e.g., 'argocd', 'github')."""
        pass

    @abstractmethod
    def validate_signature(self, request: Request, body: bytes = b"") -> bool:
        """
        Validate the webhook signature/token.

        ``body`` is the raw request body (needed for HMAC signatures such as
        GitHub's ``X-Hub-Signature-256``). Raises ``AuthenticationError`` if invalid.
        """
        pass

    @abstractmethod
    async def parse_event(self, payload: dict[str, Any]) -> list[DeploymentEvent]:
        """
        Parse the webhook payload into ``DeploymentEvent``s.

        Returns an empty list when the event should be ignored.
        """
        pass
