"""Tests for the GitHub webhook backend."""

import hashlib
import hmac
from unittest.mock import MagicMock

import pytest

from dagster_codekit.backends.github import GitHubBackend
from dagster_codekit.config import (
    GitHubBackendConfig,
    GitHubLocationConfig,
    GitHubRepositoryConfig,
)
from dagster_codekit.core.exceptions import AuthenticationError


def build_backend(secret="gh-secret"):
    return GitHubBackend(
        GitHubBackendConfig(
            enabled=True,
            webhook_secret=secret,
            repositories=[
                GitHubRepositoryConfig(
                    repo="acme/analytics",
                    locations=[
                        GitHubLocationConfig(
                            name="analytics", grpc_host="analytics.svc.cluster.local"
                        )
                    ],
                )
            ],
        )
    )


def _signed_request(secret: str, body: bytes):
    request = MagicMock()
    digest = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    request.headers = {"X-Hub-Signature-256": digest}
    return request


class TestSignature:
    def test_valid(self):
        body = b'{"a": 1}'
        backend = build_backend("gh-secret")
        assert backend.validate_signature(_signed_request("gh-secret", body), body) is True

    def test_invalid(self):
        body = b'{"a": 1}'
        backend = build_backend("gh-secret")
        with pytest.raises(AuthenticationError):
            backend.validate_signature(_signed_request("other-secret", body), body)

    def test_missing_header(self):
        backend = build_backend("gh-secret")
        request = MagicMock()
        request.headers = {}
        with pytest.raises(AuthenticationError):
            backend.validate_signature(request, b"{}")


def _deployment_status_payload(state="success", repo="acme/analytics"):
    return {
        "deployment_status": {"state": state, "sha": "deadbeef"},
        "deployment": {"sha": "deadbeef", "environment": "production"},
        "repository": {"full_name": repo},
    }


class TestParseEvent:
    async def test_success_maps_locations(self):
        backend = build_backend()
        events = await backend.parse_event(_deployment_status_payload())
        assert len(events) == 1
        event = events[0]
        assert event.location_name == "analytics"
        assert event.commit_hash == "deadbeef"
        assert event.metadata["grpc_host"] == "analytics.svc.cluster.local"
        assert event.metadata["source"] == "github"

    async def test_non_success_ignored(self):
        backend = build_backend()
        assert await backend.parse_event(_deployment_status_payload(state="failure")) == []

    async def test_unknown_repo_ignored(self):
        backend = build_backend()
        assert await backend.parse_event(_deployment_status_payload(repo="other/repo")) == []

    async def test_unknown_event_ignored(self):
        backend = build_backend()
        assert await backend.parse_event({"zen": "design"}) == []
