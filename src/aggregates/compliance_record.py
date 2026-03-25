from __future__ import annotations

from src.models.events import DomainError, StoredEvent


class ComplianceRecordAggregate:
    def __init__(self, application_id: str) -> None:
        self.application_id = application_id
        self.version: int = -1
        self.regulation_set_version: str | None = None
        self.checks_required: frozenset[str] = frozenset()
        self.passed: set[str] = set()
        self.failed: set[str] = set()

    @classmethod
    async def load(cls, store, application_id: str) -> ComplianceRecordAggregate:
        stream_id = f"compliance-{application_id}"
        events = await store.load_stream(stream_id)
        agg = cls(application_id)
        for ev in events:
            agg._apply(ev)
        return agg

    def _apply(self, event: StoredEvent) -> None:
        fn = getattr(self, f"_on_{event.event_type}", None)
        if fn:
            fn(event)
        self.version = event.stream_position

    def _on_ComplianceCheckRequested(self, event: StoredEvent) -> None:
        req = frozenset(event.payload.get("checks_required") or [])
        rsv = event.payload.get("regulation_set_version")
        if self.checks_required and req != self.checks_required:
            raise DomainError(
                "Regulation set / checks changed mid-flight",
                code="COMPLIANCE_SET_CHANGED",
            )
        if self.regulation_set_version and rsv != self.regulation_set_version:
            raise DomainError(
                "Regulation set version changed mid-flight",
                code="COMPLIANCE_SET_VERSION_CHANGED",
                details={
                    "existing": self.regulation_set_version,
                    "requested": rsv,
                },
            )
        # If the stream was previously initialized, keep the original regulation version.
        # This prevents silent switching between regulation versions mid-flight.
        if self.regulation_set_version is None:
            self.regulation_set_version = rsv
        self.checks_required = req

    def _on_ComplianceRulePassed(self, event: StoredEvent) -> None:
        rid = event.payload["rule_id"]
        if rid in self.failed:
            raise DomainError("Rule previously failed")
        self.passed.add(rid)

    def _on_ComplianceRuleFailed(self, event: StoredEvent) -> None:
        rid = event.payload["rule_id"]
        self.failed.add(rid)

    def all_required_passed(self) -> bool:
        if not self.checks_required:
            return False
        return self.checks_required <= self.passed and not self.failed

    def assert_can_clear(self) -> None:
        if not self.checks_required:
            raise DomainError("No compliance request recorded")
        if self.failed:
            raise DomainError("Compliance failures present")
        if self.passed != self.checks_required:
            raise DomainError("Mandatory checks incomplete")
