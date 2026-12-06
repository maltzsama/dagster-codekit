"""Built-in backend implementations.

Backends convert CI/CD webhooks into ``DeploymentEvent``s.
"""

from dagster_codekit.backends.argocd import ArgoCDBackend
from dagster_codekit.backends.azure_devops import AzureDevOpsBackend
from dagster_codekit.backends.forgejo import ForgejoBackend
from dagster_codekit.backends.github import GitHubBackend

__all__ = ["ArgoCDBackend", "AzureDevOpsBackend", "ForgejoBackend", "GitHubBackend"]
