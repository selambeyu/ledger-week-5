from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest

from src.event_store import InMemoryEventStore
from src.models.events import CreditAnalysisCompleted, DomainError, OptimisticConcurrencyError


@pytest.mark.asyncio
async def test_double_decision_one_wins_on_version_three() -> None:
    """
    Two concurrent appends at expected_version=3 on the same loan stream;
    exactly one succeeds, stream grows from 3 to 4 events, winner writes position 4.
    """
    store = InMemoryEventStore()
    stream = "loan-test-app-001"

    for _ in range(3):
        v = await store.stream_version(stream)
        await store.append(
            stream,
            [
                CreditAnalysisCompleted(
                    application_id="test-app-001",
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
                        application_id="test-app-001",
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


def test_optimistic_concurrency_error_dict_shape() -> None:
    err = OptimisticConcurrencyError(
        "conflict",
        stream_id="loan-x",
        expected_version=1,
        actual_version=2,
    )
    d = err.to_error_dict()
    assert d["error_type"] == "OptimisticConcurrencyError"
    assert d["suggested_action"] == "reload_stream_and_retry"
    assert d["expected_version"] == 1
    assert d["actual_version"] == 2


def test_domain_error_dict_shape() -> None:
    err = DomainError("bad", code="X", field="f", details={"a": 1}, suggested_action="fix")
    d = err.to_error_dict()
    assert d["error_type"] == "DomainError"
    assert d["code"] == "X"
    assert d["details"] == {"a": 1}
