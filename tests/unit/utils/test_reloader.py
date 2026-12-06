"""Tests for the Dagster reloader (public GraphQL, no network)."""

from unittest.mock import AsyncMock

import pytest

from dagster_codekit.config import WebserverAuthConfig
from dagster_codekit.core.exceptions import AuthenticationError, ReloadError, TimeoutError
from dagster_codekit.utils.reloader import DagsterReloader


def make_reloader(**auth) -> DagsterReloader:
    return DagsterReloader("http://dagster:3000", WebserverAuthConfig(**auth))


class TestAuthHeaders:
    def test_none(self):
        r = make_reloader()
        assert r.headers == {"Content-Type": "application/json"}

    def test_bearer(self, monkeypatch):
        monkeypatch.setenv("TOK", "abc")
        r = make_reloader(type="bearer", token_env="TOK")
        assert r.headers["Authorization"] == "Bearer abc"

    def test_header(self, monkeypatch):
        monkeypatch.setenv("TOK", "abc")
        r = make_reloader(type="header", header_name="X-Custom", token_env="TOK")
        assert r.headers["X-Custom"] == "abc"

    def test_dagster_cloud(self, monkeypatch):
        monkeypatch.setenv("DCT", "tok")
        r = make_reloader(type="dagster_cloud", api_token_env="DCT")
        assert r.headers["Dagster-Cloud-Api-Token"] == "tok"


class TestReloadLocation:
    async def test_success(self, monkeypatch):
        r = make_reloader()
        r._post_graphql = AsyncMock(
            return_value={
                "reloadRepositoryLocation": {
                    "__typename": "WorkspaceLocationEntry",
                    "locationOrLoadError": {"__typename": "RepositoryLocation", "name": "x"},
                }
            }
        )
        await r.reload_location("x")
        r._post_graphql.assert_awaited_once()

    async def test_load_error(self):
        r = make_reloader()
        r._post_graphql = AsyncMock(
            return_value={
                "reloadRepositoryLocation": {
                    "__typename": "WorkspaceLocationEntry",
                    "locationOrLoadError": {"__typename": "PythonError", "message": "boom"},
                }
            }
        )
        with pytest.raises(ReloadError, match="boom"):
            await r.reload_location("x")

    async def test_not_found(self):
        r = make_reloader()
        r._post_graphql = AsyncMock(
            return_value={
                "reloadRepositoryLocation": {
                    "__typename": "RepositoryLocationNotFound",
                    "message": "nope",
                }
            }
        )
        with pytest.raises(ReloadError, match="not registered"):
            await r.reload_location("x")

    async def test_unauthorized(self):
        r = make_reloader()
        r._post_graphql = AsyncMock(
            return_value={
                "reloadRepositoryLocation": {
                    "__typename": "UnauthorizedError",
                    "message": "no",
                }
            }
        )
        with pytest.raises(AuthenticationError):
            await r.reload_location("x")


class TestVerifyLocationLoaded:
    async def test_loaded(self):
        r = make_reloader()
        r._get_location_status = AsyncMock(return_value="LOADED")
        await r.verify_location_loaded("x")

    async def test_error_status(self):
        r = make_reloader()
        r._get_location_status = AsyncMock(return_value="ERROR")
        with pytest.raises(ReloadError, match="failed to load"):
            await r.verify_location_loaded("x")

    async def test_not_registered(self):
        r = make_reloader()
        r._get_location_status = AsyncMock(return_value=None)
        with pytest.raises(ReloadError, match="not registered"):
            await r.verify_location_loaded("x")

    async def test_timeout(self):
        r = make_reloader()
        r.verify_timeout = 0.05
        r.poll_interval = 0.01
        r._get_location_status = AsyncMock(return_value="LOADING")
        with pytest.raises(TimeoutError):
            await r.verify_location_loaded("x")
