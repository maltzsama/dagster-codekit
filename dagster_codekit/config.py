"""Configuration models and loader for dagster-codekit.

Two distinct auth concerns live here:

* ``ServerAuthConfig``    -- inbound: authenticate callers of codekit's own API.
* ``WebserverAuthConfig`` -- outbound: authenticate codekit to the Dagster webserver
  when calling the public GraphQL ``reloadRepositoryLocation`` mutation.
"""

import os
import sys
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, field_validator, model_validator


class ServerConfig(BaseModel):
    host: str = "0.0.0.0"
    port: int = Field(8000, description="HTTP API port for CI/CD pushes")


class DatabaseConfig(BaseModel):
    url: str = Field("sqlite:///./codekit.db", description="Peewee connection URL")
    pool_size: int = 5
    max_overflow: int = 10


class WebserverAuthConfig(BaseModel):
    """Outbound auth used to call the Dagster webserver GraphQL API."""

    type: Literal["none", "header", "bearer", "basic", "dagster_cloud"] = "none"
    header_name: str | None = None
    token_env: str | None = None
    token: str | None = None
    username: str | None = None
    password_env: str | None = None
    password: str | None = None
    api_token_env: str | None = None
    api_token: str | None = None

    @model_validator(mode="after")
    def _validate(self) -> "WebserverAuthConfig":
        if self.type == "header":
            if not self.header_name:
                raise ValueError("auth.type='header' requires 'header_name'")
            if not self.token and not self.token_env:
                raise ValueError("auth.type='header' requires 'token_env' or 'token'")
        elif self.type == "bearer":
            if not self.token and not self.token_env:
                raise ValueError("auth.type='bearer' requires 'token_env' or 'token'")
        elif self.type == "basic":
            if not self.username:
                raise ValueError("auth.type='basic' requires 'username'")
            if not self.password and not self.password_env:
                raise ValueError("auth.type='basic' requires 'password_env' or 'password'")
        elif self.type == "dagster_cloud":
            if not self.api_token and not self.api_token_env:
                raise ValueError("auth.type='dagster_cloud' requires 'api_token_env' or 'api_token'")
        return self


class DagsterConfig(BaseModel):
    """How codekit reaches the Dagster webserver (public GraphQL only)."""

    webserver_url: str = Field("http://dagster-webserver:3000")
    webserver_auth: WebserverAuthConfig = Field(default_factory=WebserverAuthConfig)
    health_timeout: int = Field(30, ge=1, description="Seconds to wait for the code server gRPC health check")
    health_interval: float = Field(1.0, gt=0)
    grpc_tls: bool = Field(False, description="Use TLS for the gRPC health check")
    reload_verify_timeout: int = Field(30, ge=1, description="Seconds to poll until the location reports LOADED")
    reload_poll_interval: float = Field(1.0, gt=0)

    @field_validator("webserver_url")
    @classmethod
    def _validate_url(cls, v: str) -> str:
        if not v.startswith(("http://", "https://")):
            raise ValueError("webserver_url must start with http:// or https://")
        return v.rstrip("/")


# --- BACKENDS ---


class ArgoCDBackendConfig(BaseModel):
    enabled: bool = False
    webhook_secret: str = Field("", description="ArgoCD webhook secret")


class ForgejoBackendConfig(BaseModel):
    enabled: bool = False
    webhook_secret: str = Field("", description="Forgejo webhook secret")
    payload_mode: Literal["custom", "native"] = Field(
        "custom", description="'custom' (Actions step) or 'native' (webhook)"
    )


class AzureDevOpsBackendConfig(BaseModel):
    enabled: bool = False
    webhook_secret: str = Field("", description="Static token for header-based auth")
    header_name: str = Field("X-Codekit-Webhook-Token", description="Header name for token check")


class GitHubLocationConfig(BaseModel):
    name: str = Field(..., description="Dagster code location name")
    grpc_host: str = Field(..., description="gRPC host of the code server")
    grpc_port: int = Field(4000, ge=1, le=65535)

    @field_validator("grpc_host")
    @classmethod
    def _validate_host(cls, v: str) -> str:
        if v.startswith(("http://", "https://")):
            raise ValueError(f"grpc_host '{v}' should not include a protocol")
        return v.strip()


class GitHubRepositoryConfig(BaseModel):
    repo: str = Field(..., description="Repository as 'owner/repo'")
    locations: list[GitHubLocationConfig] = Field(default_factory=list)

    @field_validator("repo")
    @classmethod
    def _validate_repo(cls, v: str) -> str:
        if "/" not in v:
            raise ValueError(f"Invalid repo '{v}', expected 'owner/repo'")
        return v


class GitHubBackendConfig(BaseModel):
    enabled: bool = False
    webhook_secret: str = Field("", description="GitHub webhook HMAC-SHA256 secret")
    repositories: list[GitHubRepositoryConfig] = Field(default_factory=list)


class BackendsConfig(BaseModel):
    argocd: ArgoCDBackendConfig = Field(default_factory=ArgoCDBackendConfig)
    forgejo: ForgejoBackendConfig = Field(default_factory=ForgejoBackendConfig)
    azure_devops: AzureDevOpsBackendConfig = Field(default_factory=AzureDevOpsBackendConfig)
    github: GitHubBackendConfig = Field(default_factory=GitHubBackendConfig)


class ServerAuthConfig(BaseModel):
    """Inbound auth: authenticate callers of codekit's own API."""

    enabled: bool = False
    tokens: list[str] = Field(default_factory=list, description="List of valid Bearer tokens")

    @field_validator("tokens")
    @classmethod
    def validate_tokens(cls, v: list[str], info) -> list[str]:
        if info.data.get("enabled") and not v:
            raise ValueError("Auth is enabled but no tokens were provided.")
        return v


class RateLimitConfig(BaseModel):
    enabled: bool = False
    requests_per_minute: int = Field(60, description="Per-key rate limit on ingestion endpoints")
    backend: Literal["memory", "redis"] = Field(
        "memory", description="'memory' for single-pod; 'redis' for multi-pod"
    )
    redis_url: str | None = Field(None, description="Redis connection URL (required for redis backend)")
    key_by: Literal["token", "ip"] = Field("ip", description="Rate limit by 'token' or 'ip'")


class LoggingConfig(BaseModel):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    format: Literal["console", "json"] = "console"


class Config(BaseModel):
    server: ServerConfig = Field(default_factory=ServerConfig)
    database: DatabaseConfig = Field(default_factory=DatabaseConfig)
    dagster: DagsterConfig = Field(default_factory=DagsterConfig)
    backends: BackendsConfig = Field(default_factory=BackendsConfig)
    auth: ServerAuthConfig = Field(default_factory=ServerAuthConfig)
    rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)


def load_config(path: str | Path = "config.yaml") -> Config:
    path_obj = Path(path)

    if not path_obj.exists():
        return Config()

    try:
        with open(path_obj) as f:
            raw_content = f.read()
            expanded_content = os.path.expandvars(raw_content)
            data = yaml.safe_load(expanded_content) or {}

        return Config(**data)

    except Exception as e:
        sys.stderr.write(f"Configuration Load Error ({path}):\n{str(e)}\n")
        sys.exit(1)
