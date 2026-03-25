from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4

import pytest

from src.aggregates.audit_ledger import AuditLedgerAggregate
from src.event_store import InMemoryEventStore
from src.models.events import AuditIntegrityCheckRun, DomainError, StoredEvent


def _ev(
    *,
    stream: str,
    pos: int,
    gp: int,
    prev: str | None,
    ih: str,
) -> StoredEvent:
    return StoredEvent(
        event_id=uuid4(),
        stream_id=stream,
        stream_position=pos,
        global_position=gp,
        event_type="AuditIntegrityCheckRun",
        event_version=1,
        payload={
            "entity_type": "LoanApplication",
            "entity_id": "x",
            "check_timestamp": datetime.now(timezone.utc).isoformat(),
            "events_verified_count": 1,
            "integrity_hash": ih,
            "previous_hash": prev,
            "primary_stream_position_through": 1,
        },
        metadata={"correlation_id": "corr-1"},
        recorded_at=datetime.now(timezone.utc),
    )


@pytest.mark.asyncio
async def test_audit_ledger_verifies_chain() -> None:
    store = InMemoryEventStore()
    audit = "audit-LoanApplication-app-x"
    h1 = "hash-one"
    h2 = "hash-two"
    await store.append(
        audit,
        [
            AuditIntegrityCheckRun(
                entity_type="LoanApplication",
                entity_id="app-x",
                check_timestamp=datetime.now(timezone.utc),
                events_verified_count=1,
                integrity_hash=h1,
                previous_hash=None,
                primary_stream_position_through=1,
            )
        ],
        expected_version=-1,
    )
    await store.append(
        audit,
        [
            AuditIntegrityCheckRun(
                entity_type="LoanApplication",
                entity_id="app-x",
                check_timestamp=datetime.now(timezone.utc),
                events_verified_count=1,
                integrity_hash=h2,
                previous_hash=h1,
                primary_stream_position_through=1,
            )
        ],
        expected_version=1,
    )
    agg = await AuditLedgerAggregate.load(store, "LoanApplication", "app-x")
    ok, err = agg.verify_hash_chain()
    assert ok is True and err is None


@pytest.mark.asyncio
async def test_audit_ledger_detects_broken_chain() -> None:
    store = InMemoryEventStore()
    stream = "audit-LoanApplication-bad"
    e1 = _ev(stream=stream, pos=1, gp=1, prev=None, ih="a")
    e2 = _ev(stream=stream, pos=2, gp=2, prev="wrong", ih="b")
    store._streams[stream] = [e1, e2]
    store._global.extend([e1, e2])
    store._version[stream] = 2
    agg = await AuditLedgerAggregate.load(store, "LoanApplication", "bad")
    ok, err = agg.verify_hash_chain()
    assert ok is False and err is not None


def test_assert_next_checkpoint_previous_hash() -> None:
    agg = AuditLedgerAggregate("LoanApplication", "z")
    agg._checkpoints = []
    agg.assert_next_checkpoint_previous_hash(None)
    agg = AuditLedgerAggregate("LoanApplication", "z")
    ev = StoredEvent(
        event_id=uuid4(),
        stream_id="audit-LoanApplication-z",
        stream_position=1,
        global_position=1,
        event_type="AuditIntegrityCheckRun",
        event_version=1,
        payload={
            "entity_type": "LoanApplication",
            "entity_id": "z",
            "check_timestamp": datetime.now(timezone.utc).isoformat(),
            "events_verified_count": 0,
            "integrity_hash": "ih1",
            "previous_hash": None,
            "primary_stream_position_through": 0,
        },
        metadata={},
        recorded_at=datetime.now(timezone.utc),
    )
    agg._checkpoints = [ev]
    with pytest.raises(DomainError) as excinfo:
        agg.assert_next_checkpoint_previous_hash(None)
    assert excinfo.value.code == "AUDIT_CHAIN_BREAK"
