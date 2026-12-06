"""
dagster-codekit - Deploy automation for Dagster OSS.

Reloads Dagster code locations after a deploy, using only the public Dagster
GraphQL API (no Dagster internals). Sits beside Dagster the same way
dagster-authkit sits in front of its webserver.

Components:
- API: receives deploy webhooks, health-checks the code server, reloads and verifies.
- Backends: ArgoCD, GitHub, Forgejo, Azure DevOps.
"""

from dagster_codekit.__version__ import __version__
from dagster_codekit.api.schemas import DeploymentEvent
from dagster_codekit.core.exceptions import (
    AuthenticationError,
    CodekitError,
    ConfigurationError,
    ConnectionError,
)

__all__ = [
    "__version__",
    "CodekitError",
    "ConfigurationError",
    "AuthenticationError",
    "ConnectionError",
    "DeploymentEvent",
]
