# The Ledger

Agentic event store and enterprise audit insfrastructure 
PostgreSQL-backed event store : the **`events` table is append-only** (insert-only; no update/delete of historical rows). `event_streams` updates version pointers only; projection tables are derived and may be upserted or truncated and replayed.

Optimistic concurrency, loan/agent/compliance aggregates, command handlers, async projection daemon with three read models.

## Setup

```bash
uv sync
```

### Database with Docker

```bash
cp .env.example .env   # optional; compose defaults work without it
docker compose up -d
docker compose exec -T postgres psql -U ledger -d ledger -f - < src/schema.sql
```

Or from the host with `psql` installed:

```bash
psql "postgresql://ledger:ledger@localhost:5432/ledger" -f src/schema.sql
```

- **Connection from your machine:** `DATABASE_URL=postgresql://ledger:ledger@localhost:5432/ledger` (or set `POSTGRES_PORT` in `.env` if 5432 is taken).
- **Connection from another container** on the same Compose network: host `postgres`, port `5432`, same user/password/db.

```bash
docker compose down          # stop
docker compose down -v       # stop and delete data volume
```

### Local Postgres (no Docker)

```bash
createdb ledger
psql "$DATABASE_URL" -f src/schema.sql
```

## Tests

```bash
uv run pytest tests/ -v
```

Concurrency and Gas Town tests use `InMemoryEventStore`. With **`DATABASE_URL`** set, `tests/test_event_store_integration.py` and `tests/test_projections.py` apply `src/schema.sql` and run against Postgres. Destructive **`rebuild_from_scratch`** test runs only if **`LEDGER_ALLOW_DESTRUCTIVE_REBUILD=1`**.

## Daemon

```python
import asyncio
import os
from src.db import create_pool
from src.event_store import EventStore
from src.projections import (
    ApplicationSummaryProjection,
    AgentPerformanceLedgerProjection,
    ComplianceAuditView,
    ProjectionDaemon,
)

async def main():
    dsn = os.environ["DATABASE_URL"]
    pool = await create_pool(dsn)
    store = EventStore(pool)
    daemon = ProjectionDaemon(
        store,
        [
            ApplicationSummaryProjection(),
            AgentPerformanceLedgerProjection(),
            ComplianceAuditView(),
        ],
    )
    await daemon.run_forever()

asyncio.run(main())
```

- `await daemon.get_lag()` — global-position lag per projection  
- `await daemon.get_lag_ms()` — wall-clock lag (ms) from latest event `recorded_at` vs checkpoint  
- `await daemon.rebuild_from_scratch()` — truncate read models (including `application_orchestrator`), reset checkpoints, replay `events`  
- `await ComplianceAuditView.get_compliance_at(pool, app_id, ts)` — regulatory time-travel using snapshot rows  
- `await ComplianceAuditView.get_projection_lag_ms(pool)` — compliance projection lag in ms  

## MCP Server

Start MCP HTTP endpoint (default `127.0.0.1:8765`, path `/mcp`). The same process runs **`ProjectionDaemon.run_forever()`** so application/compliance/agent projections catch up automatically.

```bash
set -a; source .env; set +a
uv run python scripts/run_mcp.py
```

Optional env overrides:

- `MCP_HOST` (default `127.0.0.1`)
- `MCP_PORT` (default `8765`)
- `PROJECTION_POLL_INTERVAL_MS` (default `5000`) — daemon poll interval

## Demo Dashboard (React)

This is a polished client-facing UI that calls a small FastAPI demo server to run the full pipeline and showcase TRP1 features (OCC, upcasting, Gas Town recovery, what-if, temporal compliance).

### Start the demo API

```bash
set -a; source .env; set +a
uv run python scripts/run_demo_api.py
```

### Start the React dashboard

```bash
cd frontend/ledger-dashboard
npm install
npm run dev
```

By default the UI expects the API at `http://127.0.0.1:8000` (override with `VITE_API_BASE_URL`).

