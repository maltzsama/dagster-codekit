from dataclasses import dataclass, field
from typing import Any


@dataclass
class DeploymentEvent:
    """A deployment observed from CI/CD.

    This is the contract between backends and the reload flow. It deliberately
    carries only what the public-API reload path needs: which location to reload,
    the gRPC target for the readiness check, and the image/commit for history.
    """

    location_name: str
    image_tag: str | None = None
    commit_hash: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.location_name:
            raise ValueError("location_name is required")


@dataclass
class ValidationResult:
    """Result from a validator plugin."""

    success: bool
    message: str
