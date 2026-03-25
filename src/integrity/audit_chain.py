from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from typing import Any

from src.aggregates.audit_ledger import AuditLedgerAggregate
from src.models.events import AuditIntegrityCheckRun, DomainError, StoredEvent

_ENTITY_PRIMARY_PREFIX: dict[str, str] = {
    "LoanApplication": "loan",
    "ComplianceRecord": "compliance",
    "DocumentPackage": "docpkg",
}

_STREAM_PRIMARY_RE = re.compile(r"^(loan|compliance|docpkg)-(.+)$")


def primary_stream_for_entity(entity_type: str, entity_id: str) -> str:
    prefix = _ENTITY_PRIMARY_PREFIX.get(entity_type)
    if not prefix:
        raise ValueError(f"Unknown entity_type for integrity: {entity_type!r}")
    return f"{prefix}-{entity_id}"


def parse_entity_from_primary_stream(stream_id: str) -> tuple[str, str] | None:
    m = _STREAM_PRIMARY_RE.match(stream_id)
    if not m:
        return None
    prefix, eid = m.group(1), m.group(2)
    for et, pfx in _ENTITY_PRIMARY_PREFIX.items():
        if pfx == prefix:
            return et, eid
    return None


def audit_stream_for_entity(entity_type: str, entity_id: str) -> str:
    return f"audit-{entity_type}-{entity_id}"


def _event_fingerprint(ev: StoredEvent) -> str:
    body = {
        "event_id": str(ev.event_id),
        "stream_id": ev.stream_id,
        "stream_position": ev.stream_position,
        "event_type": ev.event_type,
        "event_version": ev.event_version,
        "payload": ev.payload,
        "metadata": ev.metadata,
        "recorded_at": ev.recorded_at.isoformat(),
    }
    blob = json.dumps(body, sort_keys=True, default=str, separators=(",", ":")).encode()
    return hashlib.sha256(blob).hexdigest()


def primary_chain_hash(events: list[StoredEvent]) -> str:
    acc = "GENESIS"
    for ev in events:
        acc = hashlib.sha256(f"{acc}:{_event_fingerprint(ev)}".encode()).hexdigest()
    return acc


def _last_audit_checkpoint(audit_events: list[StoredEvent]) -> StoredEvent | None:
    runs = [e for e in audit_events if e.event_type == "AuditIntegrityCheckRun"]
    return runs[-1] if runs else None


async def run_integrity_check(
    store: Any,
    *,
    entity_type: str | None = None,
    entity_id: str | None = None,
    stream_id: str | None = None,
    append_checkpoint: bool = True,
) -> dict[str, Any]:
    """
    Rebuilds a tamper-evident hash over the primary stream (raw stored payloads).
    Optionally appends AuditIntegrityCheckRun to audit-{entity_type}-{entity_id}.
    """
    etype, eid = entity_type, entity_id
    if stream_id and (etype is None or eid is None):
        parsed = parse_entity_from_primary_stream(stream_id)
        if parsed:
            etype, eid = parsed
    if etype is None or eid is None:
        if stream_id:
            base = await verify_stream_hash_anchor(store, stream_id=stream_id)
            return {
                "ok": base["ok"],
                "chain_valid": base["ok"],
                "tamper_detected": False,
                "events_verified": base["events_verified_count"],
                "events_verified_count": base["events_verified_count"],
                "integrity_hash": base["final_hash"],
                "final_hash": base["final_hash"],
                "chain": base["chain"],
                "previous_integrity_hash": None,
                "primary_stream_id": stream_id,
                "audit_stream_id": "",
                "checkpoint_appended": False,
            }
        raise ValueError("run_integrity_check requires entity_type and entity_id, stream_id, or both")

    primary = primary_stream_for_entity(etype, eid)
    audit_stream = audit_stream_for_entity(etype, eid)
    raw_primary = await store.load_stream(primary, apply_upcast=False)
    audit_version = await store.stream_version(audit_stream)
    raw_audit: list[StoredEvent] = []
    if audit_version >= 0:
        raw_audit = await store.load_stream(audit_stream, apply_upcast=False)

    last = _last_audit_checkpoint(raw_audit)
    tamper_detected = False
    if last:
        pos_through = int(last.payload.get("primary_stream_position_through") or 0)
        prefix = [e for e in raw_primary if e.stream_position <= pos_through]
        if primary_chain_hash(prefix) != last.payload.get("integrity_hash"):
            tamper_detected = True

    audit_agg = await AuditLedgerAggregate.load(store, etype, eid)
    chain_ok, chain_err = audit_agg.verify_hash_chain()
    if not chain_ok:
        tamper_detected = True

    chain_valid = not tamper_detected
    full_hash = primary_chain_hash(raw_primary)
    previous_integrity = last.payload.get("integrity_hash") if last else None
    if previous_integrity is not None:
        previous_integrity = str(previous_integrity)

    checkpoint_appended = False
    if append_checkpoint and chain_valid:
        try:
            audit_agg.assert_next_checkpoint_previous_hash(previous_integrity)
        except DomainError:
            chain_valid = False
            tamper_detected = True
        else:
            correlation_id: str | None = None
            causation_id: str | None = None
            if raw_primary:
                tail = raw_primary[-1]
                c = tail.metadata.get("correlation_id")
                z = tail.metadata.get("causation_id")
                correlation_id = str(c) if c else None
                causation_id = str(z) if z else None
            ev = AuditIntegrityCheckRun(
                entity_type=etype,
                entity_id=eid,
                check_timestamp=datetime.now(timezone.utc),
                events_verified_count=len(raw_primary),
                integrity_hash=full_hash,
                previous_hash=previous_integrity,
                primary_stream_position_through=raw_primary[-1].stream_position if raw_primary else 0,
            )
            v = await store.stream_version(audit_stream)
            await store.append(
                audit_stream,
                [ev],
                expected_version=v,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
            checkpoint_appended = True

    chain: list[str] = []
    acc = "GENESIS"
    for ev in raw_primary:
        acc = hashlib.sha256(f"{acc}:{_event_fingerprint(ev)}".encode()).hexdigest()
        chain.append(acc)

    return {
        "ok": chain_valid and not tamper_detected,
        "chain_valid": chain_valid,
        "tamper_detected": tamper_detected,
        "audit_chain_ok": chain_ok,
        "audit_chain_error": chain_err,
        "events_verified": len(raw_primary),
        "events_verified_count": len(raw_primary),
        "integrity_hash": full_hash,
        "final_hash": full_hash,
        "chain": chain,
        "previous_integrity_hash": previous_integrity,
        "primary_stream_id": primary,
        "audit_stream_id": audit_stream,
        "checkpoint_appended": checkpoint_appended,
    }


async def verify_stream_hash_anchor(
    store: Any,
    *,
    stream_id: str,
    expected_final_hash: str | None = None,
    expected_chain: list[str] | None = None,
) -> dict[str, Any]:
    parsed = parse_entity_from_primary_stream(stream_id)
    events = await store.load_stream(stream_id, apply_upcast=False)
    chain: list[str] = []
    acc = "GENESIS"
    for ev in events:
        acc = hashlib.sha256(f"{acc}:{_event_fingerprint(ev)}".encode()).hexdigest()
        chain.append(acc)
    final_hash = chain[-1] if chain else hashlib.sha256(b"GENESIS").hexdigest()

    mismatch_reason: str | None = None
    mismatch_index: int | None = None
    if expected_chain is not None:
        upto = min(len(expected_chain), len(chain))
        for idx in range(upto):
            if expected_chain[idx] != chain[idx]:
                mismatch_index = idx
                mismatch_reason = "chain_mismatch"
                break
        if mismatch_index is None and len(expected_chain) != len(chain):
            mismatch_index = upto
            mismatch_reason = "chain_length_mismatch"
    if mismatch_reason is None and expected_final_hash is not None and final_hash != expected_final_hash:
        mismatch_reason = "anchor_mismatch"
        mismatch_index = len(chain) - 1 if chain else 0

    anchor_ok = mismatch_reason is None
    out: dict[str, Any] = {
        "ok": anchor_ok,
        "events_verified_count": len(events),
        "final_hash": final_hash,
        "chain": chain,
        "expected_final_hash": expected_final_hash,
        "expected_chain_length": len(expected_chain) if expected_chain is not None else None,
        "mismatch_reason": mismatch_reason,
        "first_mismatch_index": mismatch_index,
    }
    if parsed:
        et, eid = parsed
        out["entity_type"] = et
        out["entity_id"] = eid
    return out


async def verify_integrity(
    store: Any,
    *,
    stream_id: str | None = None,
    expected_final_hash: str | None = None,
    expected_chain: list[str] | None = None,
) -> dict[str, Any]:
    if stream_id is None:
        raise ValueError("verify_integrity requires stream_id")
    return await verify_stream_hash_anchor(
        store,
        stream_id=stream_id,
        expected_final_hash=expected_final_hash,
        expected_chain=expected_chain,
    )
