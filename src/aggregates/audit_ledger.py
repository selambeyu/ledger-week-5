from __future__ import annotations

from src.models.events import DomainError, StoredEvent


class AuditLedgerAggregate:
    """
    Audit stream replay: integrity checkpoint chain + optional correlation_id carry-forward.
    Cross-stream ordering: new AuditIntegrityCheckRun should cite previous_hash matching
    the last checkpoint on this audit stream; correlation_id should align with the primary
    stream tail when propagated by the writer.
    """

    def __init__(self, entity_type: str, entity_id: str) -> None:
        self.entity_type = entity_type
        self.entity_id = entity_id
        self.version: int = -1
        self._checkpoints: list[StoredEvent] = []

    @classmethod
    async def load(cls, store, entity_type: str, entity_id: str) -> AuditLedgerAggregate:
        stream_id = f"audit-{entity_type}-{entity_id}"
        events = await store.load_stream(stream_id, apply_upcast=False)
        agg = cls(entity_type, entity_id)
        for ev in events:
            agg._apply(ev)
        return agg

    def _apply(self, event: StoredEvent) -> None:
        if event.event_type == "AuditIntegrityCheckRun":
            self._checkpoints.append(event)
        self.version = event.stream_position

    def verify_hash_chain(self) -> tuple[bool, str | None]:
        expected_prev: str | None = None
        for ev in self._checkpoints:
            p = ev.payload
            prev = p.get("previous_hash")
            if prev != expected_prev:
                return (
                    False,
                    f"broken chain at stream_position={ev.stream_position}: "
                    f"expected previous_hash={expected_prev!r}, got {prev!r}",
                )
            expected_prev = p.get("integrity_hash")
        return True, None

    def expected_previous_integrity_hash(self) -> str | None:
        if not self._checkpoints:
            return None
        v = self._checkpoints[-1].payload.get("integrity_hash")
        return str(v) if v not in (None, "") else None

    def assert_next_checkpoint_previous_hash(self, declared_previous: str | None) -> None:
        exp = self.expected_previous_integrity_hash()
        dec = str(declared_previous) if declared_previous not in (None, "") else None
        if dec != exp:
            raise DomainError(
                "Audit checkpoint previous_hash does not extend current audit chain",
                code="AUDIT_CHAIN_BREAK",
                details={"expected_previous": exp, "declared_previous": dec},
                suggested_action="reload_audit_stream_and_recompute",
            )

    def last_correlation_id(self) -> str | None:
        if not self._checkpoints:
            return None
        cid = self._checkpoints[-1].metadata.get("correlation_id")
        return str(cid) if cid else None
