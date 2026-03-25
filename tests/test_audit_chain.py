from __future__ import annotations

from decimal import Decimal

import pytest

from src.commands.handlers import SubmitApplicationCommand, handle_submit_application
from src.event_store import InMemoryEventStore
from src.integrity.audit_chain import run_integrity_check, verify_integrity


@pytest.mark.asyncio
async def test_integrity_chain_is_deterministic_for_same_stream() -> None:
    store = InMemoryEventStore()
    app_id = "audit-001"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="COMP-001",
            requested_amount_usd=Decimal("10000"),
            loan_purpose="equipment",
            submission_channel="api",
        ),
        store,
    )
    r1 = await run_integrity_check(store, stream_id=f"loan-{app_id}")
    r2 = await run_integrity_check(store, stream_id=f"loan-{app_id}")
    assert r1["ok"] is True and r2["ok"] is True
    assert r1["events_verified_count"] == r2["events_verified_count"] == 1
    assert r1["final_hash"] == r2["final_hash"]
    assert r1["chain"] == r2["chain"]
    assert r1["checkpoint_appended"] is True and r2["checkpoint_appended"] is True
    assert r1["audit_chain_ok"] is True and r2["audit_chain_ok"] is True
    audit = f"audit-LoanApplication-{app_id}"
    assert await store.stream_version(audit) == 2


@pytest.mark.asyncio
async def test_integrity_detects_tamper_via_expected_hash_anchor() -> None:
    store = InMemoryEventStore()
    app_id = "audit-002"
    stream = f"loan-{app_id}"
    await handle_submit_application(
        SubmitApplicationCommand(
            application_id=app_id,
            applicant_id="COMP-001",
            requested_amount_usd=Decimal("25000"),
            loan_purpose="expansion",
            submission_channel="api",
        ),
        store,
    )

    baseline = await verify_integrity(store, stream_id=stream)
    assert baseline["ok"] is True
    anchor = baseline["final_hash"]

    # Test-only tamper simulation: mutate stored payload after append.
    store._streams[stream][0].payload["loan_purpose"] = "tampered-purpose"  # noqa: SLF001

    checked = await verify_integrity(store, stream_id=stream, expected_final_hash=anchor)
    assert checked["ok"] is False
    assert checked["mismatch_reason"] == "anchor_mismatch"
    assert checked["first_mismatch_index"] == 0
