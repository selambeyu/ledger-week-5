from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

import asyncpg
import pytest

from src.event_store import EventStore
from src.models.events import ApplicationSubmitted
from src.projections import (
    AgentPerformanceLedgerProjection,
    ApplicationSummaryProjection,
    ComplianceAuditView,
    ProjectionDaemon,
)

from tests.test_event_store_integration import _apply_schema


def _dsn() -> str | None:
    return os.environ.get("DATABASE_URL")


@pytest.fixture
async def pg_pool():
    dsn = _dsn()
    if not dsn:
        pytest.skip("DATABASE_URL not set")
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    try:
        async with pool.acquire() as conn:
            await _apply_schema(conn)
        yield pool
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_daemon_catches_up_and_lag_ms_small(pg_pool: asyncpg.Pool) -> None:
    store = EventStore(pg_pool)
    daemon = ProjectionDaemon(
        store,
        [
            ApplicationSummaryProjection(),
            AgentPerformanceLedgerProjection(),
            ComplianceAuditView(),
        ],
        poll_interval_ms=5000,
    )
    app_id = f"proj-{uuid4().hex[:12]}"
    stream = f"loan-{app_id}"
    await store.append(
        stream,
        [
            ApplicationSubmitted(
                application_id=app_id,
                applicant_id="p1",
                requested_amount_usd=Decimal("1000"),
                loan_purpose="test",
                submission_channel="api",
                submitted_at=datetime.now(timezone.utc),
            )
        ],
        expected_version=-1,
    )
    for _ in range(50):
        await daemon._process_batch()
        lag = await daemon.get_lag()
        if lag.get("application_summary", 1) == 0:
            break
        await asyncio.sleep(0.02)
    lag = await daemon.get_lag()
    assert lag.get("application_summary", -1) == 0
    lag_ms = await daemon.get_lag_ms()
    assert lag_ms["application_summary"] < 5000.0

    async with pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT state FROM application_summary WHERE application_id = $1", app_id
        )
    assert row is not None
    assert row["state"] == "SUBMITTED"


@pytest.mark.asyncio
async def test_rebuild_from_scratch_replays(pg_pool: asyncpg.Pool) -> None:
    if os.environ.get("LEDGER_ALLOW_DESTRUCTIVE_REBUILD") != "1":
        pytest.skip("set LEDGER_ALLOW_DESTRUCTIVE_REBUILD=1 to run destructive rebuild test")
    store = EventStore(pg_pool)
    projs = [
        ApplicationSummaryProjection(),
        AgentPerformanceLedgerProjection(),
        ComplianceAuditView(),
    ]
    daemon = ProjectionDaemon(store, projs, poll_interval_ms=5000)
    app_id = f"rb-{uuid4().hex[:12]}"
    stream = f"loan-{app_id}"
    await store.append(
        stream,
        [
            ApplicationSubmitted(
                application_id=app_id,
                applicant_id="p1",
                requested_amount_usd=Decimal("2000"),
                loan_purpose="test",
                submission_channel="api",
                submitted_at=datetime.now(timezone.utc),
            )
        ],
        expected_version=-1,
    )
    while await daemon._process_batch():
        pass
    await daemon.rebuild_from_scratch()
    async with pg_pool.acquire() as conn:
        n = await conn.fetchval(
            "SELECT COUNT(*) FROM application_summary WHERE application_id = $1", app_id
        )
    assert n == 0
    while await daemon._process_batch():
        pass
    async with pg_pool.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT state FROM application_summary WHERE application_id = $1", app_id
        )
    assert row is not None
    assert row["state"] == "SUBMITTED"
