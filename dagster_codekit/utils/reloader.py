"""Dagster webserver reloader.

Triggers a reload of a single code location through the **public** Dagster
GraphQL API (``reloadRepositoryLocation``) and verifies the location reaches
``LOADED``. No Dagster internals are imported here.
"""

import asyncio
import base64
import os

import httpx
import structlog

from dagster_codekit.config import WebserverAuthConfig
from dagster_codekit.core.exceptions import (
    AuthenticationError,
    CodekitError,
    ConfigurationError,
    ConnectionError,
    ReloadError,
    TimeoutError,
)

logger = structlog.get_logger()

RELOAD_REPOSITORY_LOCATION_MUTATION = """
mutation ReloadRepositoryLocation($repositoryLocationName: String!) {
  reloadRepositoryLocation(repositoryLocationName: $repositoryLocationName) {
    __typename
    ... on WorkspaceLocationEntry {
      name
      loadStatus
      locationOrLoadError {
        __typename
        ... on RepositoryLocation {
          name
        }
        ... on PythonError {
          message
        }
      }
    }
    ... on ReloadNotSupported {
      message
    }
    ... on RepositoryLocationNotFound {
      message
    }
    ... on UnauthorizedError {
      message
    }
    ... on PythonError {
      message
    }
  }
}
"""

LOCATION_STATUSES_QUERY = """
query LocationStatuses {
  locationStatusesOrError {
    __typename
    ... on WorkspaceLocationStatusEntries {
      entries {
        name
        loadStatus
      }
    }
    ... on PythonError {
      message
    }
  }
}
"""


class DagsterReloader:
    """Trigger and verify code-location reloads on a Dagster webserver."""

    def __init__(
        self,
        webserver_url: str,
        auth_config: WebserverAuthConfig | None = None,
        verify_timeout: int = 30,
        poll_interval: float = 1.0,
    ):
        self.webserver_url = webserver_url.rstrip("/")
        self.graphql_url = f"{self.webserver_url}/graphql"
        self.auth = auth_config or WebserverAuthConfig()
        self.verify_timeout = verify_timeout
        self.poll_interval = poll_interval
        self.headers = self._build_auth_headers()

        logger.info(
            "reloader_initialized",
            webserver_url=self.webserver_url,
            auth_type=self.auth.type,
        )

    # -- auth -------------------------------------------------------------

    def _get_auth_value(self, env_field: str, direct_field: str) -> str:
        env_var_name = getattr(self.auth, env_field)
        direct_value = getattr(self.auth, direct_field)

        if env_var_name:
            value = os.getenv(env_var_name)
            if not value:
                raise ConfigurationError(
                    f"Environment variable '{env_var_name}' not set (from auth.{env_field})"
                )
            return value

        if direct_value:
            return direct_value

        raise ConfigurationError(
            f"Authentication requires either '{env_field}' or '{direct_field}'"
        )

    def _build_auth_headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}

        if self.auth.type == "none":
            return headers

        if self.auth.type == "header":
            headers[self.auth.header_name] = self._get_auth_value("token_env", "token")

        elif self.auth.type == "bearer":
            headers["Authorization"] = f"Bearer {self._get_auth_value('token_env', 'token')}"

        elif self.auth.type == "basic":
            password = self._get_auth_value("password_env", "password")
            credentials = f"{self.auth.username}:{password}"
            headers["Authorization"] = (
                "Basic " + base64.b64encode(credentials.encode()).decode()
            )

        elif self.auth.type == "dagster_cloud":
            # Matches dagster-authkit's default service-token header.
            headers["Dagster-Cloud-Api-Token"] = self._get_auth_value(
                "api_token_env", "api_token"
            )

        return headers

    # -- GraphQL ----------------------------------------------------------

    async def _post_graphql(self, query: str, variables: dict | None = None) -> dict:
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                response = await client.post(
                    self.graphql_url,
                    json={"query": query, "variables": variables or {}},
                    headers=self.headers,
                )
        except httpx.ConnectError as e:
            raise ConnectionError(
                f"Could not connect to Dagster webserver at {self.webserver_url}: {e}"
            ) from e
        except httpx.TimeoutException as e:
            raise TimeoutError("Request to Dagster webserver timed out after 30 seconds") from e

        self._handle_http_errors(response)

        try:
            payload = response.json()
        except ValueError as e:
            raise CodekitError(
                f"Dagster returned invalid JSON from {self.graphql_url}: {response.text}"
            ) from e

        if payload.get("errors"):
            messages = [err.get("message", str(err)) for err in payload["errors"]]
            raise CodekitError("Dagster GraphQL errors: " + " | ".join(messages))

        return payload.get("data") or {}

    def _handle_http_errors(self, response: httpx.Response) -> None:
        if response.status_code == 200:
            return

        if response.status_code in (401, 403):
            raise AuthenticationError(
                f"Dagster rejected the request (HTTP {response.status_code}). "
                "Verify dagster.webserver_auth. If dagster-authkit is in front of the "
                "webserver, grant the service token a role allowed to reload "
                "(DAGSTER_AUTH_SERVICE_TOKEN_ROLE=ADMIN)."
            )

        if response.status_code == 404:
            raise ConfigurationError(
                f"Dagster GraphQL endpoint not found: {self.graphql_url}. "
                "Check dagster.webserver_url."
            )

        raise CodekitError(
            f"Dagster returned an unexpected HTTP {response.status_code}: {response.text}"
        )

    async def check_connection(self) -> bool:
        """Return True if the Dagster webserver is reachable."""
        try:
            async with httpx.AsyncClient(timeout=5.0) as client:
                response = await client.get(f"{self.webserver_url}/server_info")
                return response.status_code == 200
        except Exception as e:
            logger.warning("reloader_connection_check_failed", error=str(e))
            return False

    # -- reload -----------------------------------------------------------

    async def reload_location(self, location_name: str) -> None:
        """Trigger a reload of a single code location."""
        logger.info("reloader_triggering_reload", location=location_name, url=self.graphql_url)

        data = await self._post_graphql(
            RELOAD_REPOSITORY_LOCATION_MUTATION,
            {"repositoryLocationName": location_name},
        )
        result = data.get("reloadRepositoryLocation")

        if not isinstance(result, dict):
            raise ReloadError(
                f"Unexpected empty response reloading location '{location_name}'"
            )

        typename = result.get("__typename")

        if typename == "WorkspaceLocationEntry":
            load_error = result.get("locationOrLoadError") or {}
            if load_error.get("__typename") == "PythonError":
                raise ReloadError(
                    f"Reloading '{location_name}' failed: {load_error.get('message')}"
                )
            logger.info("reloader_reload_triggered", location=location_name)
            return

        if typename == "ReloadNotSupported":
            raise ReloadError(
                f"Location '{location_name}' does not support reload: {result.get('message')}"
            )

        if typename == "RepositoryLocationNotFound":
            raise ReloadError(
                f"Location '{location_name}' is not registered in the Dagster workspace. "
                f"Add it to workspace.yaml first. ({result.get('message')})"
            )

        if typename == "UnauthorizedError":
            raise AuthenticationError(
                f"Dagster denied the reload of '{location_name}': {result.get('message')}"
            )

        message = result.get("message")
        raise ReloadError(
            f"Reloading location '{location_name}' failed ({typename}): {message}"
        )

    async def verify_location_loaded(self, location_name: str) -> None:
        """Poll the public location status until the location reports LOADED."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.verify_timeout

        while loop.time() < deadline:
            status = await self._get_location_status(location_name)

            if status == "LOADED":
                logger.info("reloader_location_loaded", location=location_name)
                return
            if status == "ERROR":
                raise ReloadError(
                    f"Location '{location_name}' failed to load (status ERROR). "
                    "Check the Dagster webserver / code server logs."
                )
            if status is None:
                raise ReloadError(
                    f"Location '{location_name}' is not registered in the Dagster workspace."
                )

            await asyncio.sleep(self.poll_interval)

        raise TimeoutError(
            f"Location '{location_name}' did not reach LOADED within "
            f"{self.verify_timeout}s"
        )

    async def _get_location_status(self, location_name: str) -> str | None:
        data = await self._post_graphql(LOCATION_STATUSES_QUERY)
        result = data.get("locationStatusesOrError") or {}

        typename = result.get("__typename")
        if typename == "WorkspaceLocationStatusEntries":
            for entry in result.get("entries", []):
                if entry.get("name") == location_name:
                    return entry.get("loadStatus")
            return None

        if typename == "PythonError":
            raise CodekitError(
                f"Could not read location statuses: {result.get('message')}"
            )

        return None
