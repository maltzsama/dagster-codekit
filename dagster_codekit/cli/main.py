import json
import sys

import click
import httpx
import structlog
import uvicorn

from dagster_codekit.__version__ import __version__
from dagster_codekit.config import load_config
from dagster_codekit.utils.logging import configure_logging

logger = structlog.get_logger(__name__)


@click.group()
@click.version_option(version=__version__, prog_name="dagster-codekit")
def cli():
    """
    dagster-codekit - Deploy automation for Dagster OSS.

    Reloads Dagster code locations after a deploy using the public GraphQL API.
    """
    pass


# COMMAND: start


@cli.command()
@click.option(
    "--config",
    "-c",
    default="config.yaml",
    type=click.Path(exists=True),
    help="Path to config.yaml file",
)
@click.option("--port", default=None, type=int, help="Override API port")
@click.option("--log-level", default="INFO", help="Set logging level")
def start(config: str, port: int | None, log_level: str):
    """Start the codekit API server."""
    configure_logging(log_level)
    click.echo(click.style(f"🚀 Starting dagster-codekit v{__version__}", fg="cyan", bold=True))

    cfg = load_config(config)
    if port:
        cfg.server.port = port

    click.echo(f"📋 Database: {cfg.database.url}")
    click.echo(f"🌐 API Server: http://{cfg.server.host}:{cfg.server.port}")
    click.echo(f"🎯 Dagster webserver: {cfg.dagster.webserver_url}")

    uvicorn.run(
        "dagster_codekit.api.app:app",
        host=cfg.server.host,
        port=cfg.server.port,
        log_level=log_level.lower(),
        factory=False,
    )


# COMMAND: deploy


@cli.command()
@click.option("--location", "-l", required=True, help="Dagster code location name")
@click.option("--image", "-i", required=True, help="Docker image tag (e.g. repo:tag)")
@click.option("--commit", default=None, help="Commit SHA for history")
@click.option("--grpc-host", default=None, help="gRPC host for the readiness check")
@click.option("--grpc-port", default=4000, type=int, help="gRPC port for the readiness check")
@click.option("--url", default="http://localhost:8000", help="Codekit API URL")
@click.option("--token", envvar="CODEKIT_TOKEN", help="Inbound auth token")
def deploy(
    location: str,
    image: str,
    commit: str | None,
    grpc_host: str | None,
    grpc_port: int,
    url: str,
    token: str | None,
):
    """Record a deployment and trigger a reload of the code location."""
    configure_logging("INFO")

    click.echo(f"Deploying location: {click.style(location, fg='green')}")
    click.echo(f"   Image: {image}")

    metadata = {}
    if grpc_host:
        metadata["grpc_host"] = grpc_host
        metadata["grpc_port"] = grpc_port

    payload = {
        "location_name": location,
        "image_tag": image,
        "commit_hash": commit,
        "metadata": metadata,
    }
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    try:
        response = httpx.post(f"{url}/deploy", json=payload, headers=headers, timeout=120.0)
    except Exception as e:
        click.echo(click.style(f"Fatal error: {e}", fg="red"), err=True)
        sys.exit(1)

    if response.status_code == 200:
        click.echo(click.style("Deploy processed, location reloaded!", fg="green", bold=True))
        click.echo(f"   Response: {response.json()}")
    else:
        click.echo(click.style(f"Deploy failed: {response.status_code}", fg="red"))
        click.echo(f"   Error: {response.text}")
        sys.exit(1)


# COMMAND: delete


@cli.command()
@click.option("--location", "-l", required=True, help="Code location to delete")
@click.option("--url", default="http://localhost:8000", help="Codekit API URL")
@click.option("--token", envvar="CODEKIT_TOKEN", help="Inbound auth token")
def delete(location: str, url: str, token: str | None):
    """Delete a code location and its deployment history."""
    configure_logging("INFO")
    click.echo(f"Deleting location: {click.style(location, fg='yellow')}")

    headers = {"Authorization": f"Bearer {token}"} if token else {}

    try:
        response = httpx.delete(f"{url}/locations/{location}", headers=headers, timeout=30.0)
    except Exception as e:
        click.echo(click.style(f"Fatal error: {e}", fg="red"), err=True)
        sys.exit(1)

    if response.status_code == 200:
        click.echo(click.style("Location deleted!", fg="green", bold=True))
        click.echo(f"   {response.json()['message']}")
    elif response.status_code == 404:
        click.echo(click.style(f"Location '{location}' not found.", fg="yellow"))
    else:
        click.echo(click.style(f"Delete failed: {response.status_code}", fg="red"))
        click.echo(f"   Error: {response.text}")
        sys.exit(1)


# COMMAND: init


@cli.command()
def init():
    """Generate a default config.yaml."""
    example = """# dagster-codekit configuration
server:
  host: 0.0.0.0
  port: 8000

database:
  url: "sqlite:///./codekit.db"

dagster:
  webserver_url: "http://dagster-webserver:3000"
  reload_verify_timeout: 30
  reload_poll_interval: 1.0
  health_timeout: 30
  # Outbound auth to the Dagster webserver / dagster-authkit service token:
  # webserver_auth:
  #   type: dagster_cloud            # sends Dagster-Cloud-Api-Token
  #   api_token_env: CODEKIT_DAGSTER_TOKEN

backends:
  argocd:
    enabled: false
    webhook_secret: "generate-a-long-secret-here"
  forgejo:
    enabled: false
    webhook_secret: ""
    payload_mode: custom
  azure_devops:
    enabled: false
    webhook_secret: ""
    header_name: X-Codekit-Webhook-Token
  github:
    enabled: false
    webhook_secret: ""
    repositories: []
    # - repo: "owner/repo"
    #   locations:
    #     - name: analytics
    #       grpc_host: analytics.dagster.svc.cluster.local
    #       grpc_port: 4000

# Inbound auth for codekit's own API (Bearer tokens):
auth:
  enabled: false
  tokens: []

logging:
  level: INFO
  format: console
"""
    with open("config.yaml", "w") as f:
        f.write(example)
    click.echo("Created config.yaml with default settings.")


@cli.group()
def db():
    """Database management commands."""


@db.command(name="migrate")
@click.option("--config", "-c", default="config.yaml", type=click.Path(exists=True))
def migrate_cmd(config: str):
    """Apply pending database migrations."""
    configure_logging("INFO")
    cfg = load_config(config)
    from dagster_codekit.db.models import init_db

    init_db(cfg.database.url)
    click.echo(click.style("Migrations applied.", fg="green"))


@db.command(name="export")
@click.option("--config", "-c", default="config.yaml", type=click.Path(exists=True))
@click.option("--output", "-o", default="codekit_export.jsonl", help="Output file path")
def export_cmd(config: str, output: str):
    """Export all locations and deployments to JSONL."""
    configure_logging("INFO")
    cfg = load_config(config)
    from dagster_codekit.db.models import CodeLocation, Deployment, db_session, init_db

    init_db(cfg.database.url)

    count = 0
    with db_session(), open(output, "w") as f:
        for loc in CodeLocation.select():
            f.write(
                json.dumps(
                    {
                        "model": "CodeLocation",
                        "name": loc.name,
                        "description": loc.description,
                        "image": loc.image,
                        "created_at": loc.created_at.isoformat() if loc.created_at else None,
                        "updated_at": loc.updated_at.isoformat() if loc.updated_at else None,
                    }
                )
                + "\n"
            )
            count += 1
            for dep in Deployment.select().where(Deployment.location == loc):
                f.write(
                    json.dumps(
                        {
                            "model": "Deployment",
                            "location_name": loc.name,
                            "image_tag": dep.image_tag,
                            "commit_hash": dep.commit_hash,
                            "created_at": dep.created_at.isoformat() if dep.created_at else None,
                        }
                    )
                    + "\n"
                )
                count += 1

    click.echo(click.style(f"Exported {count} rows to {output}", fg="green"))


@db.command(name="import")
@click.option("--config", "-c", default="config.yaml", type=click.Path(exists=True))
@click.option("--input", "-i", default="codekit_export.jsonl", help="Input JSONL file")
def import_cmd(config: str, input: str):
    """Import locations and deployments from JSONL."""
    configure_logging("INFO")
    cfg = load_config(config)
    from dagster_codekit.db.models import CodeLocation, Deployment, db_session, init_db

    init_db(cfg.database.url)

    count = 0
    locations_cache = {}

    with open(input) as f:
        for line in f:
            data = json.loads(line)
            with db_session():
                if data["model"] == "CodeLocation":
                    loc, _ = CodeLocation.get_or_create(
                        name=data["name"],
                        defaults={
                            "description": data.get("description"),
                            "image": data.get("image"),
                        },
                    )
                    locations_cache[data["name"]] = loc
                elif data["model"] == "Deployment":
                    loc = locations_cache.get(data["location_name"])
                    if loc:
                        Deployment.create(
                            location=loc,
                            image_tag=data.get("image_tag"),
                            commit_hash=data.get("commit_hash"),
                        )
            count += 1

    click.echo(click.style(f"Imported {count} rows from {input}", fg="green"))


def main():
    cli()


if __name__ == "__main__":
    main()
