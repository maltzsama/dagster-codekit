from unittest.mock import MagicMock

import pytest

from dagster_codekit.backends.argocd import ArgoCDBackend
from dagster_codekit.config import ArgoCDBackendConfig
from dagster_codekit.core.exceptions import AuthenticationError


@pytest.fixture
def argocd_backend():
    cfg = ArgoCDBackendConfig(enabled=True, webhook_secret="secret" * 5)
    return ArgoCDBackend(config=cfg)


def test_signature_validation(argocd_backend):
    request = MagicMock()
    request.headers = {"X-Argocd-Webhook-Secret": "secret" * 5}
    assert argocd_backend.validate_signature(request) is True


def test_signature_validation_fail(argocd_backend):
    request = MagicMock()
    request.headers = {"X-Argocd-Webhook-Secret": "wrong"}
    with pytest.raises(AuthenticationError):
        argocd_backend.validate_signature(request)


async def test_parse_event_success(argocd_backend):
    payload = {
        "app": {
            "metadata": {
                "name": "my-app",
                "namespace": "dagster",
                "labels": {
                    "dagster.io/code-location": "true",
                    "dagster.io/location-name": "analytics",
                },
            },
            "status": {"sync": {"status": "Synced"}, "health": {"status": "Healthy"}},
        }
    }

    events = await argocd_backend.parse_event(payload)
    assert len(events) == 1
    event = events[0]
    assert event.location_name == "analytics"
    assert event.metadata["argocd_app"] == "my-app"
    assert event.metadata["grpc_host"] == "my-app.dagster.svc.cluster.local"


async def test_parse_event_ignored_no_label(argocd_backend):
    payload = {
        "app": {
            "metadata": {"name": "my-app", "labels": {}},
            "status": {"sync": {"status": "Synced"}, "health": {"status": "Healthy"}},
        }
    }
    assert await argocd_backend.parse_event(payload) == []
