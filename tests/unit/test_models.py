"""Tests for API schemas and deployment recording."""

import os
import tempfile

import pytest

from dagster_codekit.api.schemas import DeploymentEvent, ValidationResult


class TestDeploymentEvent:
    def test_valid(self):
        event = DeploymentEvent(location_name="analytics", image_tag="img:v1")
        assert event.location_name == "analytics"
        assert event.image_tag == "img:v1"
        assert event.commit_hash is None
        assert event.metadata == {}

    def test_metadata(self):
        event = DeploymentEvent(
            location_name="analytics",
            image_tag="img:v1",
            metadata={"grpc_host": "analytics.svc", "grpc_port": 4000},
        )
        assert event.metadata["grpc_host"] == "analytics.svc"

    def test_empty_location_name(self):
        with pytest.raises(ValueError, match="location_name is required"):
            DeploymentEvent(location_name="", image_tag="img:v1")

    def test_commit_hash_persisted(self):
        """Regression: commit_hash must survive deployment recording."""
        from dagster_codekit.api.app import _record_deployment
        from dagster_codekit.db.models import Deployment, db_session, init_db

        db_path = tempfile.mktemp(suffix=".db")
        try:
            init_db(f"sqlite:///{db_path}")

            event = DeploymentEvent(
                location_name="regression-test",
                image_tag="img:v1",
                commit_hash="abc123def456",
            )
            _record_deployment(event)

            with db_session():
                dep = Deployment.select().order_by(Deployment.created_at.desc()).first()
                assert dep is not None
                assert dep.commit_hash == "abc123def456"
                assert dep.image_tag == "img:v1"
        finally:
            try:
                os.unlink(db_path)
            except OSError:
                pass


class TestValidationResult:
    def test_success(self):
        result = ValidationResult(success=True, message="ok")
        assert result.success is True

    def test_failure(self):
        result = ValidationResult(success=False, message="nope")
        assert result.success is False
