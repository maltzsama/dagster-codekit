"""Tests for configuration validation."""

import tempfile
from pathlib import Path

import pytest
from pydantic import ValidationError

from dagster_codekit.config import (
    ArgoCDBackendConfig,
    BackendsConfig,
    Config,
    DagsterConfig,
    DatabaseConfig,
    ServerAuthConfig,
    ServerConfig,
    WebserverAuthConfig,
    load_config,
)


class TestServerConfig:
    def test_defaults(self):
        s = ServerConfig()
        assert s.host == "0.0.0.0"
        assert s.port == 8000


class TestDatabaseConfig:
    def test_defaults(self):
        d = DatabaseConfig()
        assert "sqlite" in d.url


class TestDagsterConfig:
    def test_defaults(self):
        d = DagsterConfig()
        assert d.webserver_url == "http://dagster-webserver:3000"
        assert d.webserver_auth.type == "none"

    def test_url_requires_scheme(self):
        with pytest.raises(ValidationError):
            DagsterConfig(webserver_url="dagster-webserver:3000")

    def test_trailing_slash_stripped(self):
        d = DagsterConfig(webserver_url="http://dagster:3000/")
        assert d.webserver_url == "http://dagster:3000"


class TestWebserverAuthConfig:
    def test_default_none(self):
        assert WebserverAuthConfig().type == "none"

    def test_bearer_requires_token(self):
        with pytest.raises(ValidationError):
            WebserverAuthConfig(type="bearer")

    def test_dagster_cloud_requires_token(self):
        with pytest.raises(ValidationError):
            WebserverAuthConfig(type="dagster_cloud")

    def test_header_requires_name(self):
        with pytest.raises(ValidationError):
            WebserverAuthConfig(type="header", token="x")


class TestArgoCDBackendConfig:
    def test_defaults(self):
        c = ArgoCDBackendConfig()
        assert c.enabled is False
        assert c.webhook_secret == ""


class TestBackendsConfig:
    def test_defaults(self):
        b = BackendsConfig()
        assert b.argocd.enabled is False
        assert b.github.enabled is False


class TestServerAuthConfig:
    def test_defaults(self):
        a = ServerAuthConfig()
        assert a.enabled is False
        assert a.tokens == []

    def test_enabled_requires_tokens(self):
        with pytest.raises(ValidationError, match="enabled"):
            ServerAuthConfig(enabled=True, tokens=[])

    def test_with_tokens(self):
        a = ServerAuthConfig(enabled=True, tokens=["secret1", "secret2"])
        assert len(a.tokens) == 2


class TestConfig:
    def test_defaults(self):
        c = Config()
        assert c.server.port == 8000
        assert c.backends.argocd.enabled is False
        assert c.auth.enabled is False
        assert c.dagster.webserver_url.startswith("http://")

    def test_from_dict(self):
        c = Config(server={"port": 9000})
        assert c.server.port == 9000
        assert c.server.host == "0.0.0.0"


class TestLoadConfig:
    def test_missing_file_returns_defaults(self):
        c = load_config("/nonexistent/config.yaml")
        assert isinstance(c, Config)
        assert c.server.port == 8000

    def test_valid_yaml(self):
        config_yaml = """
server:
  port: 9999
dagster:
  webserver_url: http://dagster:3000
auth:
  enabled: false
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(config_yaml)
            f.flush()
            try:
                c = load_config(f.name)
                assert c.server.port == 9999
                assert c.server.host == "0.0.0.0"
                assert c.dagster.webserver_url == "http://dagster:3000"
            finally:
                Path(f.name).unlink()

    def test_expandvars_in_auth_tokens(self, monkeypatch):
        token_value = "s3cr3t-t0k3n-fr0m-3nv"
        monkeypatch.setenv("CODEKIT_AUTH_TOKENS", token_value)
        config_yaml = """
auth:
  enabled: true
  tokens:
    - ${CODEKIT_AUTH_TOKENS}
"""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            f.write(config_yaml)
            f.flush()
            try:
                c = load_config(f.name)
                assert c.auth.enabled is True
                assert c.auth.tokens == [token_value]
            finally:
                Path(f.name).unlink()
