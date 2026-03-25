from __future__ import annotations

import asyncio
import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest

from src.db import AsyncConnection, Pool, create_pool

from src.event_store import EventStore
from src.models.events import ApplicationSubmitted, CreditAnalysisCompleted, OptimisticConcurrencyError


def _dsn() -> str | None:
    return os.environ.get("DATABASE_URL")


async def _apply_schema(conn: AsyncConnection) -> None:
    sql = Path(__file__).resolve().parents[1] / "src" / "schema.sql"
    raw = sql.read_text()
    for stmt in raw.split(";"):
        s = stmt.strip()
        if not s or s.startswith("--"):
            continue
        await conn.execute(s)


@pytest.fixture
async def pg_pool():
    dsn = _dsn()
    if not dsn:
        pytest.skip("DATABASE_URL not set")
    pool = await create_pool(dsn, min_size=1, max_size=2)
    try:
        async with pool.acquire() as conn:
            await _apply_schema(conn)
        yield pool
    finally:
        await pool.close()


@pytest.mark.asyncio
async def test_postgres_append_and_load_stream(pg_pool: Pool) -> None:
    store = EventStore(pg_pool)
    app_id = f"int-{uuid4().hex[:12]}"
    stream = f"loan-{app_id}"
    ev = ApplicationSubmitted(
        application_id=app_id,
        applicant_id="p1",
        requested_amount_usd=Decimal("5000"),
        loan_purpose="equipment",
        submission_channel="web",
        submitted_at=datetime.now(timezone.utc),
    )
    v = await store.append(stream, [ev], expected_version=-1)
    assert v == 1
    loaded = await store.load_stream(stream)
    assert len(loaded) == 1
    assert loaded[0].event_type == "ApplicationSubmitted"
    assert loaded[0].payload["application_id"] == app_id


@pytest.mark.asyncio
async def test_postgres_concurrent_append_occ(pg_pool: Pool) -> None:
    store = EventStore(pg_pool)
    app_id = f"occ-{uuid4().hex[:12]}"
    stream = f"loan-{app_id}"

    for _ in range(3):
        v = await store.stream_version(stream)
        await store.append(
            stream,
            [
                CreditAnalysisCompleted(
                    application_id=app_id,
                    agent_id="a",
                    session_id="s",
                    model_version="m1",
                    confidence_score=0.9,
                    risk_tier="LOW",
                    recommended_limit_usd=Decimal("10000"),
                    analysis_duration_ms=10,
                    input_data_hash="h",
                )
            ],
            expected_version=v,
        )

    assert await store.stream_version(stream) == 3
    results: list[str] = []

    async def attempt() -> None:
        try:
            await store.append(
                stream,
                [
                    CreditAnalysisCompleted(
                        application_id=app_id,
                        agent_id="a2",
                        session_id="s2",
                        model_version="m1",
                        confidence_score=0.85,
                        risk_tier="MEDIUM",
                        recommended_limit_usd=Decimal("8000"),
                        analysis_duration_ms=12,
                        input_data_hash="h2",
                    )
                ],
                expected_version=3,
            )
            results.append("ok")
        except OptimisticConcurrencyError:
            results.append("occ")

    await asyncio.gather(attempt(), attempt())

    assert results.count("ok") == 1
    assert results.count("occ") == 1
    events = await store.load_stream(stream)
    assert len(events) == 4
    assert events[-1].stream_position == 4


@pytest.mark.asyncio
async def test_postgres_default_store_applies_upcaster_chain(pg_pool: Pool) -> None:
    store = EventStore(pg_pool)  # default registry should be active
    app_id = f"up-{uuid4().hex[:12]}"
    stream = f"loan-{app_id}"
    async with pg_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO event_streams (stream_id, aggregate_type, current_version)
            VALUES ($1, 'LoanApplication', 1)
            ON CONFLICT (stream_id) DO UPDATE SET current_version = EXCLUDED.current_version
            """,
            stream,
        )
        await conn.execute(
            """
            INSERT INTO events (
                event_id, stream_id, stream_position, event_type, event_version, payload, metadata
            ) VALUES (
                gen_random_uuid(), $1, 1, 'DecisionGenerated', 1, $2::jsonb, '{}'::jsonb
            )
            """,
            stream,
            '{"application_id":"x","orchestrator_agent_id":"o","recommendation":"REFER","confidence_score":0.5,"decision_basis_summary":"legacy"}',
        )
    loaded = await store.load_stream(stream)
    assert len(loaded) == 1
    assert loaded[0].event_type == "DecisionGenerated"
    assert loaded[0].event_version == 2
    assert loaded[0].payload.get("model_versions") == {}


@pytest.mark.asyncio
async def test_postgres_upcast_immutability_raw_row_unchanged(pg_pool: Pool) -> None:
    store = EventStore(pg_pool)
    app_id = f"im-{uuid4().hex[:12]}"
    stream = f"loan-{app_id}"
    v1_payload = {
        "application_id": app_id,
        "agent_id": "a",
        "session_id": "s",
        "risk_tier": "LOW",
        "recommended_limit_usd": "1000",
        "analysis_duration_ms": 10,
        "input_data_hash": "h",
    }
    async with pg_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO event_streams (stream_id, aggregate_type, current_version)
            VALUES ($1, 'LoanApplication', 1)
            ON CONFLICT (stream_id) DO UPDATE SET current_version = EXCLUDED.current_version
            """,
            stream,
        )
        await conn.execute(
            """
            INSERT INTO events (
                event_id, stream_id, stream_position, event_type, event_version, payload, metadata
            ) VALUES (
                gen_random_uuid(), $1, 1, 'CreditAnalysisCompleted', 1, $2::jsonb, '{}'::jsonb
            )
            """,
            stream,
            json.dumps(v1_payload),
        )
        row_before = await conn.fetchrow(
            "SELECT payload::text AS pt, event_version FROM events WHERE stream_id = $1 AND stream_position = 1",
            stream,
        )
    loaded = await store.load_stream(stream)
    assert loaded[0].event_type == "CreditAnalysisCompleted"
    assert loaded[0].event_version == 2
    assert loaded[0].payload.get("regulatory_basis")
    async with pg_pool.acquire() as conn:
        row_after = await conn.fetchrow(
            "SELECT payload::text AS pt, event_version FROM events WHERE stream_id = $1 AND stream_position = 1",
            stream,
        )
    assert row_before["pt"] == row_after["pt"]
    assert int(row_before["event_version"]) == int(row_after["event_version"]) == 1
