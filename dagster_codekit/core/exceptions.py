"""
Custom exceptions for dagster-codekit.

All exceptions inherit from CodekitError for easy catching.
"""


class CodekitError(Exception):
    """Base exception for all dagster-codekit errors."""

    pass


class ConfigurationError(CodekitError):
    """Raised when configuration is invalid or incomplete."""

    pass


class ValidationError(CodekitError):
    """Raised when runtime validation fails (e.g. invalid webhook payload)."""

    pass


class AuthenticationError(CodekitError):
    """Raised when authentication fails (webhook signature or Dagster auth)."""

    pass


class ReloadError(CodekitError):
    """Raised when a code location reload fails."""

    pass


class TimeoutError(CodekitError):
    """Raised when an operation times out (health check, reload verification)."""

    pass


class ConnectionError(CodekitError):
    """Raised when an external service (webserver, gRPC server) is unreachable."""

    pass
