"""Prometheus metrics for dagster-codekit."""

from prometheus_client import REGISTRY, Counter, Gauge, generate_latest

deployments_total = Counter(
    "codekit_deployments_total",
    "Total number of deployment events received",
    ["location"],
)

reloads_total = Counter(
    "codekit_reloads_total",
    "Total number of code location reloads",
    ["location", "status"],
)

locations_count = Gauge(
    "codekit_locations_count",
    "Number of registered code locations",
)


def get_metrics_response() -> bytes:
    return generate_latest(REGISTRY)
