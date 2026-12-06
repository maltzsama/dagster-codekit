# Operations Runbook

## Backup

### SQLite

SQLite uses WAL mode. Before copying the file, flush the WAL:

```bash
sqlite3 /opt/dagster/codekit_data/codekit.db "PRAGMA wal_checkpoint(TRUNCATE);"
cp /opt/dagster/codekit_data/codekit.db /backups/codekit-$(date +%Y%m%d).db
```

### Postgres

Standard `pg_dump`:

```bash
pg_dump -U codekit -h <host> codekit > /backups/codekit-$(date +%Y%m%d).sql
```

## Restore

### SQLite

```bash
# Stop CodeKit first
cp /backups/codekit-20250101.db /opt/dagster/codekit_data/codekit.db
# Start CodeKit
```

### Postgres

```bash
# Drop and recreate
psql -U codekit -h <host> -c "DROP DATABASE codekit;"
psql -U codekit -h <host> -c "CREATE DATABASE codekit;"

# Restore, then run migrations
psql -U codekit -h <host> codekit < /backups/codekit-20250101.sql
dagster-codekit db migrate --config config.yaml
```

**Important:** Pause CI/CD deploys during the restore window.

## A deploy did not reload the location

The `/deploy` and `/webhooks/*` endpoints return `502` when the reload fails, with
the reason. If a deploy went through but the location still serves old code:

1. Confirm the location is registered in the Dagster `workspace.yaml`:
   ```bash
   curl -s "$DAGSTER_URL/graphql" -H 'Content-Type: application/json' \
     -d '{"query":"{ locationStatusesOrError { __typename ... on WorkspaceLocationStatusEntries { entries { name loadStatus } } } }"}'
   ```
   CodeKit reloads **registered** locations; it does not register new ones.

2. Check the location's own status. `ERROR` means the code server failed to load
   the new code — check the code server logs, not CodeKit.

3. Trigger a manual reload to isolate the problem:
   ```bash
   curl -s "$DAGSTER_URL/graphql" -H 'Content-Type: application/json' \
     -d '{"query":"mutation { reloadRepositoryLocation(repositoryLocationName: \"analytics\") { __typename } }"}'
   ```
   If this fails too, the issue is in Dagster / the code server, not CodeKit.

## CodeKit cannot reach the Dagster webserver

`GET /health` reports `dagster_webserver.ok=false` when `webserver_url` is wrong or
the webserver is down.

1. Check connectivity from the CodeKit pod:
   ```bash
   curl -f http://dagster-webserver:3000/server_info
   ```
2. If Dagster sits behind `dagster-authkit`, make sure `dagster.webserver_auth` is set
   (e.g. `type: dagster_cloud` with the service token) and that the token's role can
   execute `reloadRepositoryLocation` (`DAGSTER_AUTH_SERVICE_TOKEN_ROLE=ADMIN`).

## Rolling out a schema migration

When upgrading CodeKit to a version that introduces a new database migration:

1. **Before rollout:** run migrations explicitly (avoids N replicas racing):
   ```bash
   dagster-codekit db migrate --config config.yaml
   ```

2. **If a migration fails partway:** peewee-migrate runs each migration in a
   transaction, so a failed migration rolls back to the last successful state.
   Check logs, fix the issue, and re-run.

## Database health check

The `/health/ready` endpoint verifies database connectivity. Use it as the pod's
readiness probe:

```yaml
readinessProbe:
  httpGet:
    path: /health/ready
    port: 8000
  initialDelaySeconds: 5
  periodSeconds: 10
```

If `/health/ready` returns 503, the database is unreachable and the pod is removed
from the Service until connectivity is restored.
