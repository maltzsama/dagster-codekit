# 📡 Dagster CodeKit

[![Python Version](https://img.shields.io/badge/python-3.10%2B-blue.svg?logo=python&logoColor=white)](https://www.python.org/downloads/)
[![Build Status](https://github.com/maltzsama/dagster-codekit/workflows/CI/badge.svg)](https://github.com/maltzsama/dagster-codekit/actions)
[![License](https://img.shields.io/badge/License-Apache%202.0-green.svg?logo=open-source-initiative&logoColor=white)](https://opensource.org/licenses/Apache-2.0)
[![PyPI Version](https://img.shields.io/pypi/v/dagster-codekit?color=blue&logo=pypi&logoColor=white)](https://pypi.org/project/dagster-codekit/)

**Deploy automation for Dagster OSS.**

*Reload code locations after a deploy, automatically — using only Dagster's public GraphQL API.*

---

## 🎯 What is this?

When you deploy a new version of a Dagster code location, the `dagster-webserver` keeps
serving the **old** code until someone reloads it. In a GitOps/CI-CD flow (ArgoCD, GitHub,
Forgejo, Azure DevOps), that reload is usually a manual click in the UI.

**CodeKit closes that gap.** It receives the deploy webhook, waits for the new code server
to be healthy, triggers a reload of **that single location**, and **verifies** it actually
loaded before responding success.

Like [`dagster-authkit`](https://github.com/maltzsama/dagster-authkit), it runs *beside*
Dagster and talks only to public interfaces — it does **not** import Dagster internals.

---

## 🏗️ How it works

```mermaid
flowchart LR
    CI["CI/CD<br/>ArgoCD · GitHub · Forgejo · Azure DevOps"]
    CK["CodeKit API"]
    DW["dagster-webserver"]
    CS["Code server<br/>(gRPC)"]

    CI -->|"webhook / POST /deploy"| CK
    CK -->|"gRPC health check (public)"| CS
    CK -->|"reloadRepositoryLocation<br/>(public GraphQL)"| DW
    CK -->|"poll locationStatusesOrError → LOADED"| DW
```

The reload itself is `reloadRepositoryLocation` — the **public** GraphQL mutation — followed
by a poll of the public `locationStatusesOrError` query until the location reports `LOADED`.

---

## 🚀 Install

```bash
# Python
pip install dagster-codekit          # SQLite (default)
pip install 'dagster-codekit[postgres]'

# Container
docker pull ghcr.io/maltzsama/dagster-codekit:latest
```

> CodeKit does **not** need the `dagster` Python package at runtime — it talks to the
> webserver over HTTP and to the code server over the standard gRPC health protocol.

## ⚙️ Configure

Generate a starting config:

```bash
dagster-codekit init
```

```yaml
server:
  host: 0.0.0.0
  port: 8000

database:
  url: "sqlite:///./codekit.db"

dagster:
  webserver_url: "http://dagster-webserver:3000"
  reload_verify_timeout: 30      # seconds to poll until LOADED
  reload_poll_interval: 1.0
  # Outbound auth to the webserver (or dagster-authkit service token):
  # webserver_auth:
  #   type: dagster_cloud        # sends Dagster-Cloud-Api-Token
  #   api_token_env: CODEKIT_DAGSTER_TOKEN

backends:
  argocd:
    enabled: true
    webhook_secret: "a-long-random-secret"

# Inbound auth for CodeKit's own API (Bearer tokens):
auth:
  enabled: false
  tokens: []
```

Run it:

```bash
dagster-codekit start --config config.yaml
```

### 🔗 With dagster-authkit

If `dagster-authkit` sits in front of your webserver, reloads are GraphQL mutations and
must be authorized. Configure CodeKit's outbound auth to use authkit's **service token**:

```yaml
dagster:
  webserver_auth:
    type: dagster_cloud
    api_token_env: CODEKIT_DAGSTER_TOKEN   # == DAGSTER_AUTH_SERVICE_TOKEN
```

And grant the token a role allowed to reload on the authkit side:

```bash
export DAGSTER_AUTH_SERVICE_TOKEN_ROLE=ADMIN
```

---

## 🔌 Webhook backends

| Backend | Trigger | Auth |
|---|---|---|
| **ArgoCD** | Synced + Healthy app labeled `dagster.io/code-location=true` | `X-Argocd-Webhook-Secret` |
| **GitHub** | `deployment_status` with `state=success` | `X-Hub-Signature-256` (HMAC-SHA256 of raw body) |
| **Forgejo** | custom Actions payload or native webhook | `X-Forgejo-Webhook-Secret` |
| **Azure DevOps** | release/pipeline completed successfully | custom header token |

ArgoCD labels: `dagster.io/location-name`, `dagster.io/grpc-host`, `dagster.io/grpc-port`,
`dagster.io/image-tag`.

GitHub repositories map to locations in config:

```yaml
backends:
  github:
    enabled: true
    webhook_secret: "a-long-random-secret"
    repositories:
      - repo: "acme/analytics"
        locations:
          - name: analytics
            grpc_host: analytics.dagster.svc.cluster.local
            grpc_port: 4000
```

Point your webhook at `POST /webhooks/<backend>`.

---

## 🖥️ CLI

```bash
dagster-codekit start  --config config.yaml
dagster-codekit deploy --location analytics --image registry/analytics:v2 --grpc-host analytics.svc
dagster-codekit delete --location analytics
dagster-codekit db migrate
```

## 🌐 API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/deploy` | Record a deployment and reload the location |
| `POST` | `/webhooks/{backend}` | Receive a CI/CD webhook |
| `GET` | `/health/live` | Liveness |
| `GET` | `/health/ready` | Readiness (database) |
| `GET` | `/health` | Database + Dagster webserver reachability |
| `GET` | `/metrics` | Prometheus metrics |
| `GET` | `/locations` | Registered locations |
| `GET` | `/locations/{name}/deployments` | Deployment history |
| `DELETE` | `/locations/{name}` | Remove a location and its history |

---

## ⚠️ Limitations (honest)

- **The location must already be registered** in the Dagster `workspace.yaml`. CodeKit
  reloads registered locations; it does not register new ones.
- **It reloads, it does not deploy.** Building/pushing the image and rolling the code server
  pods is your CI/CD's job (ArgoCD, GitHub Actions, …).
- **It does not serve metadata** without a code server. A "true serverless" Dagster that
  serves snapshots without loading user code would require owning Dagster internals — that is
  explicitly out of scope here.

---

## 🛠️ Development

```bash
uv venv && uv pip install -e '.[dev]'
uv run ruff check .
uv run pytest
```

## 📄 License

Apache 2.0 — see [LICENSE](LICENSE).
