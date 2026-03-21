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

Concurrency test uses `InMemoryEventStore` (same OCC rules as `EventStore`). For integration tests against Postgres, set `DATABASE_URL` and use `EventStore(asyncpg.create_pool(os.environ["DATABASE_URL"]))`.

## Daemon

```python
import asyncio
import os
import asyncpg
from src.event_store import EventStore
from src.projections import (
    ApplicationSummaryProjection,
    AgentPerformanceLedgerProjection,
    ComplianceAuditView,
    ProjectionDaemon,
)

async def main():
    dsn = os.environ["DATABASE_URL"]
    pool = await asyncpg.create_pool(dsn)
    store = EventStore(pool)
    daemon = ProjectionDaemon(
        pool,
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

- `await daemon.get_lag()` — global position lag per projection  
- `await daemon.rebuild_from_scratch()` — truncate read models, reset checkpoints, replay `events`  
- `await ComplianceAuditView.get_compliance_at(pool, app_id, ts)` — regulatory time-travel using snapshot rows  

